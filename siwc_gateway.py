#!/usr/bin/env python3
"""SIWC Gateway — SIWC and Codex OAuth accounts -> OpenAI-compatible API.

HTTP/SSE uses the Python stdlib. Optional WebSocket transport: see requirements-ws.txt.
Binds to loopback by default. Codex-first account selection (prompt cache),
session affinity + failover + auto token refresh.

HTTP endpoints (all require "Authorization: Bearer <api_key>" or ?key=<api_key>,
except /health and the / admin page HTML itself):
  GET  /                      web admin UI (single page, key entered in browser)
  GET  /admin/status          rich status for admin UI (accounts/quota/token usage/models)
  POST /accounts/switch       {"id": "acct1"} or {"id": null} for auto (manual pin)
  POST /accounts/toggle       {"id": "acct1", "enabled": true|false}
  POST /admin/quota           {"id": "acct1"} best-effort upstream quota probe
  GET  /v1/models             aggregated per-account model catalog
  GET  /v1/capabilities       cached per-route model metadata (not entitlements)
  POST /v1/responses/compact  upstream JSON compaction
  POST /v1/chat/completions   OpenAI chat -> upstream Responses SSE
  POST /v1/responses          passthrough (forces store:false, stream:true upstream)
  GET  /login/new[?type=...]  start headless login (siwc default, or codex)
  POST /login/submit          {"callback_url": "..."} -> exchange code using stored state/type
  POST /accounts/import       import existing token JSON with optional type (siwc default)
  POST /accounts/refresh      {"id": "acct1"} force token refresh
  POST /accounts/remove       {"id": "acct1"}
  GET  /status                account health / cooldowns (no secrets)
  GET  /health                liveness probe (no auth)

CLI (on the server):
  python3 siwc_gateway.py serve            run gateway (default)
  python3 siwc_gateway.py key              print API key
  python3 siwc_gateway.py status           account status
  python3 siwc_gateway.py login-new [--type siwc|codex]  print authorize URL
  python3 siwc_gateway.py login-submit URL             finish pasted callback
  python3 siwc_gateway.py import FILE [--id ID] [--type siwc|codex]
  python3 siwc_gateway.py refresh ID       force refresh
  python3 siwc_gateway.py remove ID        remove account
"""

import argparse
import base64
import hashlib
import ipaddress
import json
import logging
import os
import queue
import re
import secrets
import shutil
import shlex
import subprocess
import sys
import threading
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, OrderedDict, defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import RotatingFileHandler

BASE_DIR = os.path.expanduser(os.getenv("SIWC_DATA_DIR") or "~/.siwc-gateway")
CRED_PATH = os.path.join(BASE_DIR, "credentials.json")
LOG_PATH = os.path.join(BASE_DIR, "gateway.log")
USAGE_PATH = os.path.join(BASE_DIR, "token_usage.json")
BIND_HOST = os.getenv("SIWC_HOST") or "127.0.0.1"
PORT = int(os.getenv("SIWC_PORT") or "8318")
MAX_REQUEST_MIB = int(os.getenv("SIWC_MAX_REQUEST_MIB") or 128)  # 0: no local inference cap
PROXY_HOST = os.getenv("SIWC_PROXY_HOST") or "127.0.0.1"
PROXY_PORT = int(os.getenv("SIWC_PROXY_PORT") or "8319")
AUTH_BASE = "https://auth.openai.com"
API_BASE = "https://api.openai.com/v1"
TOKEN_URL = AUTH_BASE + "/api/accounts/oauth/token"
AUTHORIZE_URL = AUTH_BASE + "/api/accounts/authorize"
REDIRECT_URI = "http://127.0.0.1:1455/auth/callback"
RESOURCE = "https://api.openai.com/v1"
SCOPE = "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct"
CODEX_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
CODEX_TOKEN_URL = AUTH_BASE + "/oauth/token"
CODEX_AUTHORIZE_URL = AUTH_BASE + "/oauth/authorize"
CODEX_REDIRECT_URI = "http://localhost:1455/auth/callback"
CODEX_VERSION = "0.50.0"  # Inference user agent, independent of catalog negotiation.
CODEX_CATALOG_VERSION = os.getenv("SIWC_CODEX_CATALOG_VERSION") or "0.177.4"
if not re.fullmatch(r"(?:0|[1-9][0-9]{0,8})(?:[.](?:0|[1-9][0-9]{0,8})){2}", CODEX_CATALOG_VERSION):
    sys.exit("SIWC_CODEX_CATALOG_VERSION must be a numeric version (major.minor.patch)")
CHATGPT_API = "https://chatgpt.com/backend-api"
CODEX_API = CHATGPT_API + "/codex"
CODEX_FALLBACK_MODELS = ({"slug": "gpt-6.2-sol"},)
ACCOUNT_TYPES = ("siwc", "codex")
TOKEN_FIELDS = ("access_token", "refresh_token", "id_token", "scope", "expires_in",
                "token_type", "earliest_refresh_at")
REFRESH_MARGIN = 300              # refresh access_token 5 min before expiry
REFRESH_CHECK_EVERY = 60          # background sweep interval (s)
MODEL_CACHE_TTL = 600             # re-fetch model catalog after 10 min
# SIWC account models are restricted to this allowlist (opencode/* free models are separate).
SIWC_MODEL_ALLOWLIST = {s.strip() for s in
                        (os.getenv("SIWC_MODEL_ALLOWLIST") or "gpt-6.3-astra").split(",")
                        if s.strip()}
# upstream catalog entries carry huge blobs (model_messages/base_instructions);
# keep only what the gateway needs to serve /v1/models and reports
MODEL_FLAGS = ("supports_reasoning_summaries", "supports_verbosity", "supports_parallel_tool_calls",
               "supports_image_detail_original", "supports_search_tool", "supports_web_search",
               "supports_tool_search", "supports_audio_input", "supports_input_audio",
               "supports_remote_compaction", "supports_compaction", "supports_service_tier",
               "supports_reasoning_effort", "supports_structured_outputs", "prefer_websockets",
               "support_verbosity", "supports_reasoning_effort_updates", "supports_reasoning_summary_parameter",
               "supports_experimental_context", "use_responses_lite", "supported_in_api")
MODEL_LABELS = ("display_name", "default_reasoning_level", "multi_agent_reasoning_effort",
                "minimal_client_version", "default_verbosity", "verbosity", "web_search_tool_type",
                "default_reasoning_summary", "default_speed_tier", "default_service_tier", "tool_mode",
                "apply_patch_tool_type", "multi_agent_version")
MODEL_LISTS = ("input_modalities", "output_modalities", "available_in_plans", "supported_speed_tiers",
               "additional_speed_tiers", "speed_tiers", "service_tiers", "supported_reasoning_levels",
               "supported_verbosity_levels", "experimental_supported_tools")
LOGIN_TTL = 900                   # pending PKCE login lifetime (s)
RELOGIN_PHRASES = ("session has ended", "please log in again")
RELOGIN_IMAGE = os.getenv("SIWC_RELOGIN_IMAGE") or "mcr.microsoft.com/playwright/python:v1.66.0-jammy"
RELOGIN_FILES = os.getenv("SIWC_RELOGIN_FILES") or "~/siwc-automation/accounts.txt:~/siwc-automation/codex_accounts.txt"
RELOGIN_WORKDIR = os.getenv("SIWC_RELOGIN_WORKDIR") or "~/siwc-automation"
QUOTA_EVERY = int(os.getenv("SIWC_QUOTA_INTERVAL") or 600)
RELOGIN_QUEUE = queue.Queue()
UPSTREAM_TIMEOUT = 300            # per-socket-read timeout for inference

# --- OpenCode CLI free-model bridge (via official CLI, bypasses zen 429 gate) ---
OPENCODE_MODEL_PREFIX = "opencode/"          # model names with this prefix route to local opencode CLI
OPENCODE_BIN = os.getenv("SIWC_OPENCODE_BIN") or shutil.which("opencode") or "opencode"
OPENCODE_TIMEOUT = int(os.getenv("SIWC_OPENCODE_TIMEOUT") or 180)
OPENCODE_CATALOG_TTL = 300  # refresh dynamic free-model list every 5 min
_OPENCODE_CATALOG = {"at": 0, "models": []}
OPENCODE_DIR = os.getenv("SIWC_OPENCODE_DIR") or "/root"
# Passive model health + periodic probes for opencode free models.
MODEL_HEALTH_PATH = os.path.join(BASE_DIR, "model_health.json")
MONITOR_INTERVAL = max(60, int(os.getenv("SIWC_MONITOR_INTERVAL") or "1800"))
MONITOR_PROBE_TIMEOUT = max(5, int(os.getenv("SIWC_MONITOR_PROBE_TIMEOUT") or "25"))
MONITOR_PROBE_ENABLED = os.getenv("SIWC_MONITOR_PROBE", "1").lower() not in ("0", "false", "no", "off")
MODEL_HEALTH = {}
MONITOR_PROBING = set()
OPENCODE_FREE_MODELS = (
    "big-pickle", "deepseek-v4.1-flash-free", "glm-5.3-flash-free",
    "mimo-v2.6-flash-free", "nemotron-3.5-lightning-free", "nemotron-3.5-super-vl-free",
    "beam-free", "flint-40b-free", "hy4-flash-free", "iceman-free",
    "inkling-2-small-free", "longcat-2.5-free",
)

# Keep existing HTTP-only installations dependency-free and fail closed on explicit opt-in.
WS = None
if os.getenv("SIWC_WEBSOCKET", "0") == "1":
    try:
        import siwc_ws as WS
    except ImportError:
        sys.exit("SIWC_WEBSOCKET=1 requires siwc_ws.py and requirements-ws.txt")

log = logging.getLogger("siwc")
LOCK = threading.RLock()
REFRESH_LOCKS = {}
STATE = None


def now():
    return time.time()


def b64url(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


# ---------------------------------------------------------------- state

def load_state():
    if os.path.exists(CRED_PATH):
        with open(CRED_PATH) as f:
            st = json.load(f)
    else:
        st = {}
    st.setdefault("api_key", "sk-siwc-" + secrets.token_urlsafe(32))
    st.setdefault("rr_index", 0)  # Legacy key; now the preferred starting account.
    st.setdefault("preferred_account", None)  # Manual "switch to this account" pin.
    st.setdefault("accounts", [])
    st.setdefault("pending_logins", {})
    st.setdefault("events", [])
    for a in st["accounts"]:
        a.setdefault("type", "siwc")
        a.setdefault("successes", max(0, a.get("requests", 0) - a.get("failures", 0)))
        refresh_identity(a)
    return st


def write_json(path, data, *, indent=None):
    """Atomic write; caller holds LOCK."""
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=indent)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def save_state():
    write_json(CRED_PATH, STATE, indent=1)


def _quota_error_text(text):
    t = str(text or "")
    return bool(quota_cooldown(t) or re.search(
        r"(?:\b429\b|rate.?limit|too many requests|usage.?limit|quota|insufficient|credits|额度|限流)",
        t, re.I))


def note_model_result(model, ok, error="", *, duration=None, source="request"):
    """Record the latest model-level outcome for the monitor panel."""
    if not isinstance(model, str) or not 0 < len(model) <= 256:
        return
    ts = now()
    with LOCK:
        h = MODEL_HEALTH.setdefault(model, {})
        h["last_checked_at"] = ts
        h["last_source"] = source
        if isinstance(duration, (int, float)) and duration >= 0:
            h["last_duration"] = round(float(duration), 2)
        if ok:
            h["last_ok_at"] = ts
            h["last_error"] = ""
            h["last_failure_kind"] = ""
            h["consecutive_failures"] = 0
            h["ok_count"] = int(h.get("ok_count") or 0) + 1
        else:
            msg = str(error or "unknown error")[:300]
            h["last_fail_at"] = ts
            h["last_error"] = msg
            h["last_failure_kind"] = "timeout" if re.search(r"timeout|timed out", msg, re.I) else (
                "quota" if _quota_error_text(msg) else "error")
            h["consecutive_failures"] = int(h.get("consecutive_failures") or 0) + 1
            h["fail_count"] = int(h.get("fail_count") or 0) + 1
        if len(MODEL_HEALTH) > 256:
            for k in sorted(MODEL_HEALTH, key=lambda x: MODEL_HEALTH[x].get("last_checked_at", 0))[:len(MODEL_HEALTH) - 256]:
                MODEL_HEALTH.pop(k, None)
        try:
            write_json(MODEL_HEALTH_PATH, MODEL_HEALTH, indent=1)
        except Exception as e:
            log.warning("cannot save model health: %s", e)


def load_model_health():
    """Load last known model outcomes; a bad file is ignored, never fatal."""
    try:
        with open(MODEL_HEALTH_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            with LOCK:
                MODEL_HEALTH.clear()
                for k, v in data.items():
                    if isinstance(k, str) and 0 < len(k) <= 256 and isinstance(v, dict):
                        MODEL_HEALTH[k] = v
    except FileNotFoundError:
        pass
    except Exception as e:
        log.warning("cannot load model health: %s", e)


def setup_logging():
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=3)
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(fh)
    log.addHandler(sh)


# ---------------------------------------------------------------- http helpers

class NoRedirect(urllib.request.HTTPRedirectHandler):
    # A provider redirect must never forward a bearer token or replay a request.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def upstream_open(req, timeout):
    return urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout)


def http_req(method, url, headers=None, form=None, json_body=None, timeout=60):
    """Return (status, headers, body_bytes). HTTP errors returned, network errors raised."""
    hdrs = dict(headers or {})
    data = None
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
    elif json_body is not None:
        data = json.dumps(json_body).encode()
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with upstream_open(req, timeout=timeout) as r:
            return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        with e:
            return e.code, e.headers, e.read()


def err_message(text):
    try:
        d = json.loads(text)
    except (ValueError, TypeError):
        return None
    if not isinstance(d, dict):
        return None
    e = d.get("error", d)
    if isinstance(e, dict):
        return str(e.get("message") or e.get("code") or json.dumps(e)[:300])
    if isinstance(e, str):
        return e
    msg = d.get("message")
    return msg if isinstance(msg, str) else None


def extract_err(ev):
    if not ev:
        return "upstream error"
    e = ev.get("error") or (ev.get("response") or {}).get("error") or ev
    if isinstance(e, dict):
        return str(e.get("message") or json.dumps(e)[:300])
    return str(e)[:300]


def jwt_claims(tok):
    # Only used for account metadata and expiry, not to authenticate callers.
    try:
        p = tok.split(".")[1]
        p += "=" * (-len(p) % 4)
        claims = json.loads(base64.urlsafe_b64decode(p))
        return claims if isinstance(claims, dict) else {}
    except (AttributeError, IndexError, ValueError):
        return {}


def refresh_identity(a):
    c = jwt_claims(a["tokens"].get("id_token", ""))
    auth = c.get("https://api.openai.com/auth")
    if not isinstance(auth, dict):
        auth = {}
    for k, val in (("email", c.get("email") or auth.get("email")),
                   ("account_id", auth.get("chatgpt_account_id")),
                   ("plan", auth.get("chatgpt_plan_type") or c.get("chatgpt_plan_type"))):
        if isinstance(val, str) and val:
            a[k] = val


def token_expiry(t):
    exp = jwt_claims(t["access_token"]).get("exp")
    if isinstance(exp, (int, float)) and 0 < exp < 10**12:
        return exp
    try:
        return now() + int(t.get("expires_in") or 3600)
    except (ValueError, TypeError, OverflowError):
        return now() + 3600


class ApiError(Exception):
    def __init__(self, code, message, etype="invalid_request_error"):
        super().__init__(message)
        self.code = code
        self.message = message
        self.etype = etype


# ---------------------------------------------------------------- accounts / tokens

def validate_type(account_type):
    if account_type not in ACCOUNT_TYPES:
        raise ApiError(400, "type must be siwc or codex")
    return account_type


@dataclass
class SessionRoute:
    # A new reservation for each request; only the latest may change the binding.
    key: bytes | None
    account_id: str | None = None
    last_used: float = 0
    upstream: str | None = None
    single_attempt: bool = False

    @property
    def digest(self):
        # Strip the auto/explicit routing prefix when counting physical account load.
        return self.key[-32:] if self.key else None


def session_route(body, headers=None):
    headers = headers or {}
    choices = [v.strip().lower() for k, v in headers.items() if k.lower() == "x-siwc-upstream"]
    if len(choices) > 1 or (choices and choices[0] not in ACCOUNT_TYPES):
        raise ApiError(400, "X-SIWC-Upstream must be codex or siwc")
    upstream = choices[0] if choices else None
    single = [v.strip() for k, v in headers.items() if k.lower() == "x-siwc-single-attempt"]
    if single:
        if not upstream or single != ["1"]:
            raise ApiError(400, "X-SIWC-Single-Attempt requires value 1 and an explicit upstream")
        # Probe requests never reserve or disturb a conversation's account affinity.
        return SessionRoute(None, upstream=upstream, single_attempt=True)
    key = body.get("prompt_cache_key")
    for header in ("session-id", "session_id", "x-session-id"):
        value = headers.get(header)
        if isinstance(value, str) and value.strip():
            # Pi truncates prompt_cache_key at 64 characters, but not the session header.
            if not isinstance(key, str) or not key.strip() or (len(key) == 64 and value.startswith(key)):
                key = value
            break
    if isinstance(key, str) and key.strip():
        digest = hashlib.sha256(key.strip().encode("utf-8", "surrogatepass")).digest()
        return SessionRoute((upstream or "").encode() + digest, upstream=upstream)
    # A strict request without a session must neither pin nor move the legacy cursor.
    return SessionRoute(None, upstream=upstream) if upstream else None


def reset_time(value):
    """Usage windows use Unix seconds; model availability uses ISO 8601."""
    if isinstance(value, str):
        try:
            when = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return when.timestamp() if when.tzinfo else 0
        except (ValueError, OverflowError, OSError):
            return 0
    return value if type(value) in (int, float) and 0 < value < 10**11 else 0


def window_limit_until(summary, fallback=0):
    # Do not wait for the weekly reset when only the five-hour window is full.
    if summary.get("allowed") is True and summary.get("limit_reached") is not True:
        return 0
    resets = []
    for name in ("primary", "secondary"):
        window = summary.get(name) or {}
        used = window.get("used_percent") if isinstance(window, dict) else None
        if type(used) in (int, float) and used >= 100:
            resets.append(reset_time(window.get("reset_at") or window.get("resets_at")) or fallback)
    if resets:
        return max(resets)
    return fallback if summary.get("limit_reached") is True or summary.get("allowed") is False else 0


def quota_until(a, model=None):
    """Read cached upstream evidence only. Never infer usage from local counters."""
    quota = a.get("quota")
    if a.get("type") != "codex" or not isinstance(quota, dict):
        return 0
    summary = quota.get("summary")
    if not isinstance(summary, dict):
        return 0
    # Missing reset times may block for one probe interval, never indefinitely.
    checked = reset_time(quota.get("checked_at"))
    fallback = checked + QUOTA_EVERY if checked else 0
    until = window_limit_until(summary, fallback)
    if model and isinstance(summary.get("models"), list):
        for item in summary["models"]:
            if isinstance(item, dict) and item.get("id") == model and item.get("available") is False:
                until = max(until, reset_time(item.get("available_at")) or until or fallback)
    return until


def available(a, stamp, model=None):
    return (a.get("status") not in ("disabled", "relogin") and a.get("cooldown_until", 0) <= stamp
            and quota_until(a, model) <= stamp)


def quota_pressure(a, stamp):
    """Prefer headroom in the tighter window, then in the short window. Unknown isn't zero."""
    quota = a.get("quota") if a["type"] == "codex" else None
    summary = quota.get("summary") if isinstance(quota, dict) else None
    unknown = (100, 100, 100)
    if not isinstance(summary, dict):
        return unknown
    checked = reset_time(quota.get("checked_at"))
    if checked and checked + 2 * QUOTA_EVERY < stamp:
        return unknown
    used = {}
    for name in ("primary", "secondary"):
        window = summary.get(name)
        if not isinstance(window, dict):
            continue
        reset = reset_time(window.get("reset_at") or window.get("resets_at"))
        pct = window.get("used_percent")
        if (not reset or reset > stamp) and type(pct) in (int, float) and 0 <= pct <= 100:
            used[name] = pct
    peak = max(used.values(), default=100)
    return (peak, used.get("primary", peak), used.get("secondary", peak))


@dataclass
class AccountLoad:
    bound: set = field(default_factory=set)
    active: set = field(default_factory=set)
    in_flight: int = 0
    last_used: float = -1


def usage_counts(usage):
    """Count one terminal response. Missing usage is not evidence of zero tokens."""
    counts = Counter(responses=1)
    if not isinstance(usage, dict):
        return counts

    def valid(n):
        return type(n) is int and 0 <= n < 2**53

    for field, detail in (("input_tokens", "cached_tokens"), ("output_tokens", "reasoning_tokens")):
        n = usage.get(field)
        if not valid(n):
            continue
        counts[field] = n
        details = usage.get(field + "_details")
        part = details.get(detail) if isinstance(details, dict) else None
        if valid(part) and part <= n:
            counts[detail] = part
            if detail == "cached_tokens":
                counts["cache_reports"] = 1
                counts["cache_hits"] = int(part > 0)
                counts["measured_input_tokens"] = n

    # Cache reads and reasoning are subsets. Prefer a complete breakdown; if a
    # side is missing, keep a usable reported total or just the known portion.
    reported = usage.get("total_tokens")
    known = counts["input_tokens"] + counts["output_tokens"]
    if "input_tokens" in counts and "output_tokens" in counts:
        counts["total_tokens"] = known
    elif valid(reported) or "input_tokens" in counts or "output_tokens" in counts:
        counts["total_tokens"] = reported if valid(reported) and reported >= known else known
        counts["partial_reports"] = 1
    if "total_tokens" in counts:
        counts["usage_reports"] = 1
    return counts


class UsageWindow:
    """300 recent minute buckets + durable aggregates, updated under LOCK."""

    GROUPS = ("overall", "accounts", "providers", "models", "cache", "channels", "tiers")

    def __init__(self, capacity):
        self.capacity = capacity
        self.previous = OrderedDict()
        self.minutes = deque()
        self.totals = defaultdict(Counter)
        self.since = self.path = None
        self.storage_error = False

    def load_totals(self, path):
        """Attach the aggregate store at startup, never during import or CLI commands."""
        try:
            with open(path) as f:
                data = json.load(f)
            since = data["since"]
            if type(since) not in (float, int) or not 0 <= since < 10**12:
                raise ValueError
            totals = defaultdict(Counter)
            for kind, key, counts in data["rows"]:
                if (kind not in self.GROUPS or not isinstance(key, str) or not isinstance(counts, dict)
                        or not counts.get("responses") or any(type(n) is not int or n < 0 for n in counts.values())):
                    raise ValueError
                totals[kind, key] = Counter(counts)
            if ("overall", "total") not in totals:
                raise ValueError
            self.totals, self.since = totals, since
        except FileNotFoundError:
            pass
        except (OSError, ValueError, TypeError, KeyError, RecursionError):
            # Never replace unreadable history with a fresh set of counters.
            self.storage_error = True
            log.warning("cannot read %s; token statistics are in memory only", path)
            return
        self.path = path

    def save_totals(self):
        if self.path is None:
            return
        try:
            # Only bounded group labels and counters, never a session key or response.
            rows = [(kind, key, counts) for (kind, key), counts in self.totals.items()]
            write_json(self.path, {"since": self.since, "rows": rows})
            self.storage_error = False
        except OSError:
            if not self.storage_error:
                log.warning("cannot save %s; will retry on the next response", self.path)
            self.storage_error = True

    def prune(self):
        minute = int(time.monotonic() // 60)
        while self.minutes and self.minutes[0][0] <= minute - 300:
            self.minutes.popleft()
        while self.previous and next(iter(self.previous.values()))[0] <= minute - 300:
            self.previous.popitem(last=False)
        return minute

    def record(self, account, session, model, path, response, requested_tier=None, *, removed=False):
        minute = self.prune()
        if not self.minutes or self.minutes[-1][0] != minute:
            self.minutes.append((minute, defaultdict(Counter)))
        bucket = self.minutes[-1][1]
        # Compare completed turns, not reservations: a 429 may already have re-bound
        # the route, and a WS connection reuses its reservation for many turns.
        group = "other"
        if (not removed and session and session.digest and path != "compact" and isinstance(model, str)
                and 0 < len(model) <= 256):
            key = (session.digest, model)
            previous = self.previous.pop(key, None)
            if previous:
                group = "same" if previous[1] == account["id"] else "switched"
            self.previous[key] = (minute, account["id"])
            if len(self.previous) > self.capacity:
                self.previous.popitem(last=False)

        response = response if isinstance(response, dict) else {}
        counts = usage_counts(response.get("usage"))
        cache = "unknown"
        if counts["cache_reports"]:
            cache = "hit" if counts["cache_hits"] else "miss"
        # A client can send arbitrary model strings. Bound both the vocabulary and its size.
        if not isinstance(model, str) or not re.fullmatch(r"(?:gpt-|chatgpt-|codex-|o[1-9])[a-zA-Z0-9._-]{0,64}", model):
            model = "other"
        if ("models", model) not in self.totals and sum(k == "models" for k, _ in self.totals) >= 64:
            model = "other"

        # Both labels are untrusted. Never retain arbitrary strings or infer a
        # missing reported tier from the requested tier (or vice versa).
        def tier(value):
            if value is None:
                return "none"
            known = ("default", "priority", "fast", "ultrafast", "standard", "auto", "scale", "flex")
            return value if value in known else "other"

        if self.since is None:
            self.since = now()
        provider = account["type"]
        attribution = ("overall", "removed") if removed else ("accounts", account["id"])
        tiers = ":".join((provider, tier(requested_tier), tier(response.get("service_tier"))))
        for dimension in (("overall", "total"), ("overall", group), ("tiers", tiers),
                          ("channels", provider + ":" + path), attribution,
                          ("providers", provider), ("models", model), ("cache", cache)):
            bucket[dimension].update(counts)
            self.totals[dimension].update(counts)
        self.save_totals()

    def forget_account(self, acct_id):
        # Local IDs can be reused. Preserve the sum without retaining the old ID.
        def detach(bucket):
            counts = bucket.pop(("accounts", acct_id), None)
            if counts:
                bucket["overall", "removed"].update(counts)
            return counts

        for _, bucket in self.minutes:
            detach(bucket)
        if detach(self.totals):
            self.save_totals()
        for key in [k for k, (_, account) in self.previous.items() if account == acct_id]:
            del self.previous[key]

    def snapshot(self, *, cumulative=False):
        self.prune()
        out = {k: defaultdict(Counter) for k in self.GROUPS}
        buckets = (self.totals,) if cumulative else (bucket for _, bucket in self.minutes)
        for bucket in buckets:
            for (kind, key), counts in bucket.items():
                out[kind][key].update(counts)
        # Derive rates after aggregation. Unknown cache detail must not count as a miss.
        for rows in out.values():
            for counts in rows.values():
                measured = counts["measured_input_tokens"]
                if "input_tokens" in counts:
                    counts["unreported_input_tokens"] = counts["input_tokens"] - measured
                if counts["cache_reports"]:
                    counts["uncached_tokens"] = measured - counts["cached_tokens"]
                if measured:
                    counts["cache_hit_percent"] = round(100 * counts["cached_tokens"] / measured, 2)
        if cumulative:
            out.update(since=self.since, storage_error=self.storage_error)
        return out


class SessionRoutes:
    """Process-local, bounded affinity. Call under LOCK; never keep account objects or prompts."""

    def __init__(self, capacity=4096, ttl=24 * 3600, active_window=300):
        self.capacity = capacity
        self.ttl = ttl
        self.active_window = active_window
        self.bindings = OrderedDict()
        self.in_flight = Counter()
        self.usage = UsageWindow(capacity)

    def owns(self, route):
        return self.bindings.get(route.key) is route

    def forget_account(self, acct_id):
        self.usage.forget_account(acct_id)
        for key in [k for k, r in self.bindings.items() if r.account_id == acct_id]:
            del self.bindings[key]

    def bind(self, route, acct_id):
        route.account_id = acct_id
        route.last_used = time.monotonic()
        self.bindings[route.key] = route
        self.bindings.move_to_end(route.key)
        if len(self.bindings) > self.capacity:
            self.bindings.popitem(last=False)

    def track(self, route, acct_id, delta):
        # Each request owns its count even if another request replaces its reservation.
        key = (acct_id, route.digest if route else None)
        self.in_flight[key] += delta
        if not self.in_flight[key]:
            del self.in_flight[key]
        if route and self.owns(route) and route.account_id == acct_id:
            self.bind(route, acct_id)

    def loads(self):
        tick = time.monotonic()
        while self.bindings and next(iter(self.bindings.values())).last_used <= tick - self.ttl:
            self.bindings.popitem(last=False)
        loads = defaultdict(AccountLoad)
        # Pins are per route, but all routes consume the same physical account's quota.
        for r in self.bindings.values():
            load = loads[r.account_id]
            digest = r.digest
            load.bound.add(digest)
            load.last_used = max(load.last_used, r.last_used)
            if r.last_used > tick - self.active_window:
                load.active.add(digest)
        for (acct_id, digest), count in self.in_flight.items():
            load = loads[acct_id]
            load.in_flight += count
            if digest is not None:
                load.active.add(digest)
        return loads

    def order(self, route, accounts, model=None):
        stamp = now()
        pool = [a for a in accounts if (not route.upstream or a["type"] == route.upstream)
                and available(a, stamp, model)]
        if not pool or route.key is None:
            return pool
        loads = self.loads()
        previous = self.bindings.get(route.key)
        pinned = previous.account_id if previous else None
        # A first explicit selection may reuse a healthy auto binding of that type.
        # Keep distinct reservations so a forced route cannot hijack the auto session.
        if previous is None:
            digest = route.digest
            candidate = self.bindings.get(digest if route.upstream else b"codex" + digest)
            if candidate and any(a["id"] == candidate.account_id for a in pool):
                pinned = candidate.account_id

        def rank(a):
            # Manual preferred account first, then a healthy session pin.
            load = loads[a["id"]]
            pref = STATE.get("preferred_account")
            return (a["id"] != pref if pref else a["id"] != pinned,
                    a["id"] != pinned, a["type"] != "codex", load.in_flight, len(load.active),
                    quota_pressure(a, stamp), load.last_used)

        pool.sort(key=rank)
        # Reserve before I/O so simultaneous first turns agree, even for different models.
        self.bind(route, pool[0]["id"])
        return pool


ROUTES = SessionRoutes()


def upstream_headers(a):
    with LOCK:
        headers = {"Authorization": "Bearer " + a["tokens"]["access_token"]}
        if a["type"] == "codex":
            headers.update({"chatgpt-account-id": a["account_id"], "originator": "codex_cli_rs",
                            "User-Agent": "codex_cli_rs/" + CODEX_VERSION,
                            # Keep this stable independently of the caller's cache key.
                            # In a 4k-prefix trial, cached_tokens rose from 0 to 4096.
                            "session_id": str(uuid.uuid5(uuid.NAMESPACE_URL,
                                                         "siwc-gateway:" + a["id"]))})
        return headers


def find_account(acct_id):
    with LOCK:
        for a in STATE["accounts"]:
            if a["id"] == acct_id:
                return a
    raise ApiError(404, f"account not found: {acct_id}")


def remove_account(acct_id):
    with LOCK:
        accts = STATE["accounts"]
        for i, a in enumerate(accts):
            if a["id"] == acct_id:
                preferred = STATE.get("rr_index", 0) % len(accts)
                accts.pop(i)
                ROUTES.forget_account(acct_id)
                if i < preferred:
                    preferred -= 1
                STATE["rr_index"] = preferred % len(accts) if accts else 0
                save_state()
                break


def acct_summary(a, loads=None):
    with LOCK:
        load = (ROUTES.loads() if loads is None else loads)[a["id"]]
        models, source = account_catalog(a, STATE["accounts"])
        return {
            "id": a["id"],
            "type": a["type"],
            "email": a.get("email"),
            "plan": a.get("plan"),
            "account_id": a.get("account_id"),
            "status": a.get("status", "ok"),
            "cooldown_until": max(a.get("cooldown_until", 0), quota_until(a)),
            "expires_at": a.get("expires_at", 0),
            "expires_in_sec": int(a.get("expires_at", 0) - now()),
            "last_refresh": a.get("last_refresh"),
            "last_error": a.get("last_error", ""),
            "models_count": len(models),
            "models_source": source,
            "models": [m.get("slug") or m.get("id") for m in models],
            "active_sessions": len(load.active),
            "bound_sessions": len(load.bound),
            "in_flight": load.in_flight,
            "requests": a.get("requests", 0),
            "successes": a.get("successes", 0),
            "failures": a.get("failures", 0),
            "quota_summary": (a.get("quota") or {}).get("summary"),
        }


def set_cooldown(a, secs, err):
    with LOCK:
        a["cooldown_until"] = max(a.get("cooldown_until", 0), now() + secs)
        a["last_error"] = err[:500]
        a["failures"] = a.get("failures", 0) + 1
        save_state()
    log.warning("account %s cooldown %ss: %s", a["id"], secs, err[:200])


def record_event(kind, acct=None, email=None, msg=""):
    """Persisted audit ring (last 200) + log line; shown in the admin UI."""
    with LOCK:
        ev = STATE.setdefault("events", [])
        ev.append({"ts": now(), "kind": kind, "acct": acct, "email": email, "msg": msg[:300]})
        del ev[:-200]
        save_state()
    log.info("event %s %s %s", kind, acct or "", msg[:200])


def enqueue_relogin(a, reason, force=False):
    with LOCK:
        already = a.get("status") == "relogin"
        if already and not force:
            return
        a["status"] = "relogin"
        a["relogin_next_at"] = 0
        if not already:
            a["relogin_attempts"] = 0
        save_state()
    if not already or force:
        record_event("relogin_queued", a["id"], a.get("email"), reason)
        RELOGIN_QUEUE.put(a["id"])


def note_success(a, session, model, path, response, requested_tier=None):
    with LOCK:
        # An in-flight result still counts for the gateway, never for a replacement account.
        removed = not any(current is a for current in STATE["accounts"])
        ROUTES.usage.record(a, session, model, path, response, requested_tier, removed=removed)
        a["successes"] = a.get("successes", 0) + 1
        save_state()
        note_model_result(model, True)


def note_failure(a, cooldown_secs=0, err="", session=None):
    """Late failures affect the next request, never replay a partially sent response."""
    with LOCK:
        a["failures"] = a.get("failures", 0) + 1
        if cooldown_secs:
            a["cooldown_until"] = max(a.get("cooldown_until", 0), now() + cooldown_secs)
            a["last_error"] = err[:500]
        accts = STATE["accounts"]
        if session is not None:
            # A malformed request, context limit or interrupted stream doesn't
            # implicate the account. Keep its warm prefix for the next turn.
            if cooldown_secs and ROUTES.owns(session) and session.account_id == a["id"]:
                ROUTES.order(session, [x for x in accts if x is not a])
        elif accts:
            i = STATE.get("rr_index", 0) % len(accts)
            # A late failure must not undo another request's failover.
            if accts[i] is a:
                STATE["rr_index"] = (i + 1) % len(accts)
        save_state()
    if cooldown_secs:
        log.warning("account %s cooldown %ss: %s", a["id"], cooldown_secs, err[:200])


def quota_cooldown(message):
    # Invalid fields such as billing_details and credit_card are not quota signals.
    text = message.lower().replace("_", " ")
    return 600 if re.search(r"\b(?:usage limit (?:reached|exceeded)|quota (?:exceeded|exhausted)|"
                            r"insufficient (?:quota|credits?)|billing hard limit reached|"
                            r"exceeded (?:your |the )?(?:current )?quota|out of credits)\b", text) else 0


def limit_delay(retry_after=None, error=None):
    """Shared HTTP/WS cooldown. Keep only the delay, never the upstream error or headers."""
    error = error if isinstance(error, dict) else {}
    stamp = now()
    delay = reset_time(error.get("resets_at") or error.get("reset_at")) - stamp
    seconds = error.get("resets_in_seconds")
    if type(seconds) in (int, float) and 0 < seconds < 10**9:
        delay = max(delay, seconds)
    if isinstance(retry_after, str):
        value = retry_after.strip()
        if re.fullmatch(r"[0-9]{1,9}", value):
            delay = max(delay, int(value))
        else:
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo:
                    delay = max(delay, date.timestamp() - stamp)
            except (TypeError, ValueError, OverflowError, OSError):
                pass
    if delay > 0:
        return delay
    kind = f"{error.get('type', '')} {error.get('code', '')}"
    return quota_cooldown(kind) or (600 if error.get("type") == "usage_limit" else 60)


def note_stream_failure(a, session, event):
    """A terminal SSE error can carry a rate-limit code but an unrelated human message."""
    msg = extract_err(event) if event else "upstream ended without response.completed"
    event = event or {}
    error = event.get("error") or (event.get("response") or {}).get("error") or event
    error = error if isinstance(error, dict) else {}
    limits = ("rate_limit_exceeded", "rate_limit_error", "usage_limit_reached", "usage_limit_exceeded", "usage_limit")
    if event.get("status_code") == 429 or error.get("code") in limits or error.get("type") in limits:
        cooldown = limit_delay(error=error)
    else:
        cooldown = quota_cooldown(str(error.get("code") or "")) or quota_cooldown(msg)
    note_failure(a, cooldown, msg, session)
    return msg


LIMIT_PREFIXES = ("x-ratelimit", "x-quota", "x-credits", "x-usage", "x-oai-quota")


def capture_limits(a, headers):
    """Passively record any real rate-limit/quota headers upstream sends."""
    try:
        h = {k.lower(): v for k, v in headers.items()
             if k.lower().startswith(LIMIT_PREFIXES) or k.lower() == "retry-after"}
    except Exception:
        return
    if h:
        with LOCK:
            a["rate_limits"] = {"headers": h, "at": now()}
            save_state()


def refresh_account(a, force=False, stale_token=None):
    """Serialize refreshes per account; don't reuse a rotated refresh_token."""
    with LOCK:
        refresh_lock = REFRESH_LOCKS.setdefault(a["id"], threading.Lock())
        last_refresh = a.get("last_refresh")
    with refresh_lock:
        with LOCK:
            if a.get("status") in ("disabled", "relogin"):
                return False
            ttl = a.get("expires_at", 0) - now()
            if ttl > 0 and (last_refresh != a.get("last_refresh") or
                            (stale_token is not None and stale_token != a["tokens"]["access_token"]) or
                            (not force and ttl > REFRESH_MARGIN)):
                return True
        return exchange_refresh(a)


def exchange_refresh(a):
    with LOCK:
        rt = a["tokens"].get("refresh_token")
        codex = a["type"] == "codex"
        cid = CODEX_CLIENT_ID if codex else a.get("client_id")
        if not rt or not cid:
            a["status"] = "disabled"
            a["last_error"] = "missing refresh_token/client_id"
            save_state()
            return False
    form = {"grant_type": "refresh_token", "client_id": cid, "refresh_token": rt}
    if codex:
        url = CODEX_TOKEN_URL
        form["scope"] = "openid profile email"
    else:
        url = TOKEN_URL
        form["resource"] = RESOURCE
    try:
        status, _, body = http_req("POST", url, form=form)
    except Exception as e:
        with LOCK:
            a["last_error"] = f"refresh network: {e}"
            save_state()
        log.warning("refresh %s network error: %s", a["id"], e)
        return False
    text = body.decode("utf-8", "replace")
    if status == 200:
        try:
            t = json.loads(text)
        except ValueError:
            t = {}
        if not isinstance(t, dict) or not isinstance(t.get("access_token"), str) or not t["access_token"]:
            with LOCK:
                a["last_error"] = "refresh 200 but no access_token"
                save_state()
            return False
        expires_at = token_expiry(t)
        with LOCK:
            a["tokens"].update({k: t[k] for k in TOKEN_FIELDS if t.get(k)})
            a["expires_at"] = expires_at
            a["last_refresh"] = now()
            a["last_error"] = ""
            refresh_identity(a)
            save_state()
        rotated = bool(t.get("refresh_token")) and t.get("refresh_token") != rt
        log.info("refreshed %s (%s, expires_in=%ss, refresh_token=%s)",
                 a["id"], a["type"], t.get("expires_in"), "rotated" if rotated else "kept")
        return True
    msg = err_message(text) or text[:200]
    with LOCK:
        a["last_error"] = f"refresh {status}: {msg}"[:500]
        if "invalid_grant" in text:
            a["status"] = "disabled"
        save_state()
    log.warning("refresh %s failed: %s %s", a["id"], status, msg[:200])
    if status == 401 and any(p in text.lower() for p in RELOGIN_PHRASES):
        enqueue_relogin(a, f"refresh {status}: {msg[:120]}")
    return False


def ensure_fresh(a):
    """True if account currently has a usable access_token (refreshing if near expiry)."""
    if a.get("status") in ("disabled", "relogin"):
        return False
    if a.get("expires_at", 0) - now() > REFRESH_MARGIN:
        return True
    refresh_account(a)
    return a.get("status") != "disabled" and a.get("expires_at", 0) > now()


def model_metadata(model):
    """Use the same bounded projection on upstream and legacy cached entries."""
    out = {k: model[k] for k in MODEL_FLAGS if isinstance(model.get(k), bool)}
    for key in (*MODEL_LABELS, "description"):
        value = model.get(key)
        if isinstance(value, str) and len(value) <= (1024 if key == "description" else 128):
            out[key] = value
    for key in ("context_window", "max_context_window", "auto_compact_token_limit",
                "effective_context_window_percent", "max_output_tokens"):
        value = model.get(key)
        if type(value) is int and 0 <= value <= 2**53 - 1:
            out[key] = value
    version = model.get("minimal_client_version")
    if isinstance(version, list) and len(version) == 3 and all(type(n) is int and 0 <= n < 10**9 for n in version):
        out["minimal_client_version"] = version
    for key in MODEL_LISTS:
        values = model.get(key)
        if not isinstance(values, list):
            continue
        items = []
        for item in values[:64]:
            if isinstance(item, str) and len(item) <= 128:
                items.append(item)
            elif isinstance(item, dict):
                if key == "supported_reasoning_levels":
                    fields = ("effort", "description")
                elif key in ("supported_speed_tiers", "additional_speed_tiers", "speed_tiers", "service_tiers"):
                    fields = ("id", "name", "tier", "display_name", "description")
                else:
                    continue
                clean = {k: item[k] for k in fields if isinstance(item.get(k), str) and len(item[k]) <= 512}
                if clean:
                    items.append(clean)
        out[key] = items
    messages = model.get("model_messages")
    budget = (messages if isinstance(messages, dict) else model).get("persistent_turn_budget")
    if isinstance(budget, dict):
        clean = {k: budget[k] for k in ("budget_seconds", "seconds", "refresh_interval_seconds")
                 if type(budget.get(k)) in (int, float) and 0 <= budget[k] <= 2**53 - 1}
        if clean:
            out["persistent_turn_budget"] = clean
    return out


def model_slug(model):
    if isinstance(model, dict):
        slug = model.get("slug") or model.get("id")
        if isinstance(slug, str) and 0 < len(slug) <= 256 and slug.isprintable():
            return slug
    return None


def fetch_models(a, force=False):
    """Fetch + cache a nonempty upstream catalog. Throttle Codex fallback retries."""
    if a["type"] == "codex":
        url = CODEX_API + "/models?client_version=" + CODEX_CATALOG_VERSION
        with LOCK:
            if not force and now() - a.get("models_checked_at", 0) < MODEL_CACHE_TTL:
                return a.get("models")
            a["models_checked_at"] = now()
            save_state()
    else:
        url = API_BASE + "/models"
    for attempt in (1, 2):
        if not ensure_fresh(a):
            return a.get("models")
        headers = upstream_headers(a)
        try:
            status, hdrs, body = http_req("GET", url, headers=headers, timeout=15)
        except Exception as e:
            log.warning("models fetch %s error: %s", a["id"], e)
            return a.get("models")
        if status == 200:
            try:
                d = json.loads(body)
            except ValueError:
                return a.get("models")
            raw = (d.get("models") or d.get("data") or []) if isinstance(d, dict) else []
            models = []
            if isinstance(raw, list):
                for m in raw[:1024]:
                    if slug := model_slug(m):
                        key = "slug" if m.get("slug") else "id"
                        models.append({key: slug, **model_metadata(m)})
            capture_limits(a, hdrs)
            if models:
                with LOCK:
                    a["models"] = models
                    a["models_fetched_at"] = now()
                    save_state()
                log.info("models %s: %d entries", a["id"], len(models))
                return models
            log.info("models %s: empty upstream catalog; retaining cache/fallback", a["id"])
            return a.get("models")
        if status == 401 and attempt == 1:
            if refresh_account(a, force=True, stale_token=headers["Authorization"][7:]):
                continue
        with LOCK:
            a["last_error"] = f"models {status}: {err_message(body.decode('utf-8', 'replace')) or ''}"[:500]
            save_state()
        log.warning("models fetch %s: %s", a["id"], status)
        return a.get("models")
    return a.get("models")


QUOTA_PROBES = (API_BASE + "/me", CHATGPT_API + "/accounts")


def probe_quota(a):
    """Best-effort usage probe; never infer a quota from local counters."""
    if not ensure_fresh(a):
        raise ApiError(503, f"{a['id']}: token unusable ({a.get('last_error', '')})")
    codex = a["type"] == "codex"
    urls = (CHATGPT_API + "/wham/usage", CHATGPT_API + "/me") if codex else QUOTA_PROBES
    out = {"checked_at": now(), "available": False, "sources": {}}
    for u in urls:
        try:
            st, _, body = http_req("GET", u, timeout=15, headers=upstream_headers(a))
        except Exception as e:
            out["sources"][u] = {"error": str(e)[:150]}
            continue
        if st == 200:
            try:
                data = json.loads(body)
            except ValueError:
                data = None
            out["sources"][u] = {"status": st, "data": data}
            out["available"] |= bool(data)
        else:
            text = body[:2000].decode("utf-8", "replace")
            out["sources"][u] = {"status": st, "error": err_message(text) or text[:150]}
    if codex:
        out["summary"] = codex_quota_summary(out["sources"])
        # A successful /me alone is profile data, not quota evidence.
        out["available"] = out["summary"] is not None
    with LOCK:
        a["quota"] = out
        save_state()
    log.info("quota probe %s: available=%s", a["id"], out["available"])
    return out


def codex_quota_summary(sources):
    """Compact display fields from wham/usage (rate limits, credits, models) + /me."""
    rl = full = prof = None
    for s in sources.values():
        d = s.get("data")
        if s.get("status") != 200 or not isinstance(d, dict):
            continue
        if isinstance(d.get("rate_limit"), dict):
            full, rl = d, d["rate_limit"]
        elif d.get("object") == "user":
            prof = d
    if not rl:
        return None

    def win(w):
        w = w or {}
        return {"used_percent": w.get("used_percent"), "reset_at": w.get("reset_at"),
                "window_seconds": w.get("limit_window_seconds")}

    out = {"plan": full.get("plan_type"), "limit_reached": rl.get("limit_reached"),
           "allowed": rl.get("allowed"),
           "primary": win(rl.get("primary_window")), "secondary": win(rl.get("secondary_window")),
           "credits_balance": (full.get("credits") or {}).get("balance"),
           "models_unavailable": sorted(m for m, v in (full.get("model_usage") or {}).items()
                                        if isinstance(v, dict) and v.get("available") is False),
           "models": [{"id": m, "available": v["available"], "available_at": v.get("available_at")}
                      for m, v in sorted((full.get("model_usage") or {}).items())
                      if isinstance(v, dict) and isinstance(v.get("available"), bool)],
           "spend_reached": bool((full.get("spend_control") or {}).get("reached")),
           "reset_credits": (full.get("rate_limit_reset_credits") or {}).get("available_count") or 0}
    if prof:
        phone = prof.get("phone_number") or ""
        out["profile"] = {"name": prof.get("name"), "country": prof.get("country"),
                          "region": prof.get("region"), "created": prof.get("created"),
                          "email_domain_type": prof.get("email_domain_type"),
                          "phone": phone[:3] + "****" + phone[-4:] if len(phone) > 7 else phone}
    return out


def new_account(t, client_id, device=None, acct_id=None, *, account_type="siwc"):
    if not isinstance(t, dict) or any(not isinstance(t.get(k), str) or not t[k]
                                      for k in ("access_token", "refresh_token")):
        raise ApiError(400, "tokens.access_token and tokens.refresh_token required")
    if not isinstance(client_id, str) or not client_id:
        raise ApiError(400, "client_id (oaiapp_...) required for SIWC")
    if acct_id is not None and (not isinstance(acct_id, str) or not acct_id.strip()):
        raise ApiError(400, "id must be a non-empty string")
    a = {
        "type": account_type,
        "client_id": client_id,
        "tokens": {k: t[k] for k in TOKEN_FIELDS if k in t},
        "expires_at": token_expiry(t),
        "status": "ok",
        "cooldown_until": 0,
        "last_error": "",
        "last_refresh": now(),
        "models": [],
        "models_fetched_at": 0,
        "requests": 0,
        "successes": 0,
        "failures": 0,
    }
    refresh_identity(a)
    if account_type == "codex":
        if not a.get("account_id"):
            raise ApiError(400, "Codex id_token missing chatgpt_account_id")
        unique_key = "account_id"  # Codex accounts share the same OAuth client ID.
    else:
        a["device"] = device or str(uuid.uuid4())
        unique_key = "client_id"
    with LOCK:
        ids = {x["id"] for x in STATE["accounts"]}
        if acct_id in ids:
            raise ApiError(409, f"account ID already exists: {acct_id}")
        for x in STATE["accounts"]:
            if x["type"] == account_type and x.get(unique_key) == a[unique_key]:
                raise ApiError(409, f"account already added: {x['id']}")
        if acct_id is None:
            n = 1
            while f"acct{n}" in ids:
                n += 1
            acct_id = f"acct{n}"
        a["id"] = acct_id
        STATE["accounts"].append(a)
        save_state()
    log.info("account added: %s (%s)", acct_id, account_type)
    return a


def import_account(body):
    t = body.get("tokens") if isinstance(body.get("tokens"), dict) else body
    account_type = validate_type(body.get("type", t.get("type", "siwc")))
    cid = CODEX_CLIENT_ID if account_type == "codex" else body.get("client_id") or t.get("client_id")
    a = new_account(t, cid, body.get("device"), body.get("id"), account_type=account_type)
    fetch_models(a)
    return {"ok": True, "account": acct_summary(a)}


# ---------------------------------------------------------------- headless login

def login_new(account_type="siwc"):
    validate_type(account_type)
    verifier = b64url(secrets.token_bytes(32))
    challenge = b64url(hashlib.sha256(verifier.encode()).digest())
    state = b64url(secrets.token_bytes(16))
    params = {"response_type": "code", "state": state, "code_challenge": challenge,
              "code_challenge_method": "S256"}
    device = None
    if account_type == "codex":
        authorize, redirect = CODEX_AUTHORIZE_URL, CODEX_REDIRECT_URI
        params.update(client_id=CODEX_CLIENT_ID, scope="openid email profile offline_access",
                      prompt="login", id_token_add_organizations="true", codex_cli_simplified_flow="true")
    else:
        authorize, redirect = AUTHORIZE_URL, REDIRECT_URI
        device = str(uuid.uuid4())
        params.update(client_id="dynamic_agent_client", agent_name_hint="pi",
                      ext_agent_host_id="urn:uuid:" + device, resource=RESOURCE,
                      scope=SCOPE, nonce=b64url(secrets.token_bytes(16)))
    params["redirect_uri"] = redirect
    url = authorize + "?" + urllib.parse.urlencode(params)
    with LOCK:
        pend = STATE["pending_logins"]
        for s in [s for s, v in pend.items() if now() - v.get("created_at", 0) > LOGIN_TTL]:
            pend.pop(s, None)
        pend[state] = {"type": account_type, "verifier": verifier, "device": device, "created_at": now()}
        save_state()
    return {
        "authorize_url": url, "type": account_type, "redirect_uri": redirect,
        "state": state, "device": device,
        "instructions": (f"Open authorize_url in a browser on your machine. After consent the browser "
                         f"jumps to {redirect}?... — it need not load. Copy the full address-bar URL "
                         'and POST it as {"callback_url": "..."} to /login/submit (within 15 min).'),
    }


def login_submit(callback_url, replace_id=None):
    if not isinstance(callback_url, str) or not callback_url.strip():
        raise ApiError(400, "callback_url required")
    try:
        q = urllib.parse.parse_qs(urllib.parse.urlparse(callback_url.strip()).query)
    except ValueError:
        raise ApiError(400, "invalid callback_url") from None
    code = (q.get("code") or [None])[0]
    state = (q.get("state") or [None])[0]
    if not code or not state:
        raise ApiError(400, "callback_url must contain code and state query params")
    with LOCK:
        pend = STATE["pending_logins"]
        pending = pend.get(state)
        if not pending or now() - pending.get("created_at", 0) > LOGIN_TTL:
            raise ApiError(400, "unknown or expired state; start again with /login/new")
        # The stored PKCE state binds the callback to its flow, not a caller-supplied type.
        account_type = pending.get("type", "siwc")
        codex = account_type == "codex"
        cid = CODEX_CLIENT_ID if codex else (q.get("client_id") or [None])[0]
        if not cid:
            raise ApiError(400, "callback_url missing issued client_id (oaiapp_...)")
        pend.pop(state)
        save_state()
    form = {"grant_type": "authorization_code", "client_id": cid, "code": code,
            "code_verifier": pending["verifier"], "redirect_uri": CODEX_REDIRECT_URI if codex else REDIRECT_URI}
    if not codex:
        form["resource"] = RESOURCE
    try:
        status, _, body = http_req("POST", CODEX_TOKEN_URL if codex else TOKEN_URL, form=form)
    except (OSError, urllib.error.URLError) as e:
        raise ApiError(502, f"token endpoint unreachable: {e}") from None
    if status != 200:
        raise ApiError(502, f"token exchange failed ({status}); start again with /login/new")
    try:
        t = json.loads(body)
    except ValueError:
        raise ApiError(502, "invalid token endpoint response") from None
    a = (replace_account_tokens(replace_id, t, cid, pending.get("device"), account_type)
         if replace_id else new_account(t, cid, pending.get("device"), account_type=account_type))
    fetch_models(a)
    return {"ok": True, "account": acct_summary(a)}


def replace_account_tokens(acct_id, t, client_id, device, account_type):
    """In-place token swap for automated relogin; keeps id, counters and quota."""
    tmp = {"tokens": {k: t[k] for k in TOKEN_FIELDS if k in t}}
    refresh_identity(tmp)
    with LOCK:
        a = next((x for x in STATE["accounts"] if x["id"] == acct_id), None)
        if a is None:
            raise ApiError(404, f"account not found: {acct_id}")
        if a["type"] != account_type:
            raise ApiError(409, "relogin type mismatch")
        same = (tmp.get("account_id") and tmp.get("account_id") == a.get("account_id")) or \
               (tmp.get("email") and tmp.get("email") == a.get("email"))
        if not same:
            raise ApiError(409, "relogin identity does not match account")
        a["tokens"] = tmp["tokens"]
        a["client_id"] = client_id
        if account_type != "codex":
            a["device"] = device or a.get("device") or str(uuid.uuid4())
        a["expires_at"] = token_expiry(t)
        a["status"] = "ok"
        a["cooldown_until"] = 0
        a["last_error"] = ""
        a["last_refresh"] = now()
        a.pop("relogin_next_at", None)
        a.pop("relogin_attempts", None)
        refresh_identity(a)
        save_state()
    log.info("account relogin: %s (%s)", acct_id, account_type)
    return a


# ---------------------------------------------------------------- upstream inference

def sse_events(resp, forward=None):
    done = False
    lines = iter(resp)
    while True:
        # Catch read errors only. A downstream disconnect isn't an upstream failure.
        try:
            raw = next(lines, None)
        except (OSError, IncompleteRead) as e:
            log.warning("upstream stream read error: %s", e)
            # Internal signal only; never add synthetic events to the Responses wire stream.
            yield {"type": "error", "error": {"message": "upstream stream interrupted"}}
            return
        if raw is None:
            return
        if raw.startswith(b"data:"):
            data = raw[5:].strip()
            if data == b"[DONE]":
                if forward is None:
                    return
                done = True
            else:
                try:
                    event = json.loads(data)
                except ValueError:
                    event = None
                if isinstance(event, dict):
                    # Account for a terminal error before the client can retry it.
                    yield event
        if forward is not None:
            forward.write(raw)  # Preserve comments, event names, payloads and line endings.
            if raw in (b"\n", b"\r\n"):
                forward.flush()
                if done:
                    return


def account_order(session, model=None):
    with LOCK:
        full = STATE["accounts"]
        if not full:
            raise ApiError(503, "no accounts configured; use /login/new or /accounts/import",
                           "no_accounts")
        if session is not None:
            return ROUTES.order(session, full, model)
        # Manual pin wins as the starting account when available.
        pref = STATE.get("preferred_account")
        if pref:
            anchor = next((a for a in full if a["id"] == pref),
                          full[STATE.get("rr_index", 0) % len(full)])
        else:
            anchor = full[STATE.get("rr_index", 0) % len(full)]
        order = []
        for kind in ("codex", "siwc"):
            group = [a for a in full if a["type"] == kind]
            j = next((k for k, a in enumerate(group) if a is anchor), 0)
            order.extend(group[j:] + group[:j])
        return order


class TrackedResponse:
    """Transfer the HTTP request's load to the reader until SSE/JSON consumption ends."""

    def __init__(self, resp, routes, session, acct_id):
        self.resp = resp
        self.routes = routes
        self.session = session
        self.acct_id = acct_id

    def __iter__(self):
        return iter(self.resp)

    def __getattr__(self, name):
        return getattr(self.resp, name)

    def close(self):
        with LOCK:
            routes, self.routes = self.routes, None
        if routes is not None:
            try:
                self.resp.close()
            finally:
                with LOCK:
                    routes.track(self.session, self.acct_id, -1)


def open_upstream(payload, session=None, *, compact=False):
    if session is None:
        session = session_route(payload)
    order = account_order(session, payload.get("model"))
    single = session is not None and session.single_attempt
    if not compact and "reasoning_effort" in payload:
        payload = dict(payload)
        effort = payload.pop("reasoning_effort")
        if effort:
            reasoning = payload.get("reasoning")
            payload["reasoning"] = dict(reasoning if isinstance(reasoning, dict) else {}, effort=effort)
    # Keep large multimodal bodies compact and reuse the same bytes for retries.
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    last_err = "no usable accounts (all disabled or cooling down)"
    tried = 0
    while order:
        with LOCK:
            # A failed attempt can outlast a concurrent reservation. Re-rank only untried accounts.
            if session and ROUTES.owns(session) and session.account_id != order[0]["id"]:
                current_ids = {id(a) for a in STATE["accounts"]}
                remaining = [a for a in order if id(a) in current_ids]
                order = ROUTES.order(session, remaining, payload.get("model"))
                if not order:
                    break
            a = order.pop(0)
            if not available(a, now(), payload.get("model")) or not any(x is a for x in STATE["accounts"]):
                continue
        if not (a.get("tokens") or {}).get("access_token") and not (a.get("tokens") or {}).get("refresh_token"):
            continue
        if single and (not a["tokens"].get("access_token") or a.get("expires_at", 0) <= now() + REFRESH_MARGIN):
            continue
        for attempt in (1, 2):
            if not ensure_fresh(a) or not a["tokens"].get("access_token"):
                if not compact and not (session and session.upstream):
                    last_err = f"{a['id']}: token unusable"
                break
            tried += 1
            headers = upstream_headers(a)
            # Astra on SIWC needs a matching session header, not just the body key.
            # Only promote canonical Pi UUIDs from JSON into HTTP headers.
            if not compact and a["type"] == "siwc" and payload.get("model") == "gpt-6.3-astra":
                key = payload.get("prompt_cache_key")
                if isinstance(key, str) and key.strip() and not re.search(r"[\x00-\x1f\x7f]", key):
                    # Pi sends a canonical UUID; keep it as-is for compatibility.
                    # Other clients (e.g. WorkBuddy) send arbitrary printable strings.
                    # Derive a deterministic UUID so a stable key can drive upstream
                    # caching, without leaking the raw string. Control chars are
                    # rejected outright to preserve header-injection defence.
                    if re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", key):
                        headers["session_id"] = key
                    else:
                        headers["session_id"] = str(uuid.uuid5(
                            uuid.NAMESPACE_URL, "siwc-gateway:pck:" + key))
            headers.update({"Content-Type": "application/json",
                            "Accept": "application/json" if compact else "text/event-stream"})
            base = CODEX_API if a["type"] == "codex" else API_BASE
            resp = None
            with LOCK:
                routes = ROUTES
                routes.track(session, a["id"], 1)
            try:
                req = urllib.request.Request(base + ("/responses/compact" if compact else "/responses"), data=data,
                                             headers=headers, method="POST")
                resp = upstream_open(req, timeout=UPSTREAM_TIMEOUT)
            except urllib.error.HTTPError as e:
                with e:
                    if 300 <= e.code < 400:
                        raise ApiError(502, "upstream redirect refused", "upstream_error") from None
                    if single:
                        raise ApiError(e.code if 400 <= e.code <= 599 else 502,
                                       "single upstream attempt rejected", "upstream_error") from None
                    try:
                        body = e.read().decode("utf-8", "replace")
                    except (OSError, IncompleteRead):
                        body = "upstream error body truncated"
                code = e.code
                # Compact errors can echo opaque inputs. Never log or return their bodies.
                msg = f"upstream compact HTTP {code}" if compact else err_message(body) or body[:300]
                if compact and code not in (401, 403, 429):
                    if code >= 500:
                        note_failure(a, session=session)
                    raise ApiError(code if 400 <= code <= 599 else 502, msg, "upstream_error")
                log.warning("upstream %s on %s (model=%s): %s",
                            code, a["id"], payload.get("model"), msg[:300])
                if code == 413:
                    # Request size is not an account failure. Don't resend or break affinity.
                    raise ApiError(413, msg or "upstream body too large", "upstream_error")
                if code == 401 and attempt == 1:
                    if refresh_account(a, force=True, stale_token=headers["Authorization"][7:]):
                        continue
                    last_err = f"{a['id']}: 401, refresh failed"
                    break
                if code == 429:
                    try:
                        info = json.loads(body)
                    except (ValueError, RecursionError):
                        info = {}
                    secs = limit_delay(e.headers.get("Retry-After"), info.get("error") if isinstance(info, dict) else None)
                    set_cooldown(a, secs, f"429: {msg}")
                elif code == 403:
                    set_cooldown(a, 120, f"403: {msg}")
                elif code == 400 and (secs := quota_cooldown(body)):
                    set_cooldown(a, secs, f"400 quota: {msg}")
                elif code == 401:
                    set_cooldown(a, 60, f"401: {msg}")
                else:
                    # Other 4xx are not evidence that switching identities helps.
                    # A 5xx may arrive after the provider started an expensive POST.
                    with LOCK:
                        a["last_error"] = f"{code}: {msg}"[:500]
                        a["failures"] = a.get("failures", 0) + 1
                        save_state()
                    if code >= 500:
                        msg = f"upstream HTTP {code}; not replayed"
                    raise ApiError(code if 400 <= code <= 599 else 502, msg, "upstream_error")
                last_err = f"{a['id']}: {code} {msg}"
                break
            except (urllib.error.URLError, OSError, TimeoutError) as e:
                # urllib cannot prove whether the upstream already accepted this POST.
                if not single:
                    note_failure(a, session=session)
                raise ApiError(502, "upstream connection failed; not replayed", "upstream_error") from e
            finally:
                if resp is None:
                    with LOCK:
                        routes.track(session, a["id"], -1)
            resp = TrackedResponse(resp, routes, session, a["id"])
            # After a response opens, local bookkeeping errors must never replay the POST.
            try:
                with LOCK:
                    a["requests"] = a.get("requests", 0) + 1
                    for i, current in enumerate(STATE["accounts"]):
                        if current is a:
                            if session is None:
                                STATE["rr_index"] = i
                            elif ROUTES.owns(session):
                                ROUTES.bind(session, a["id"])
                            break
                    save_state()
                capture_limits(a, resp.headers)
            except Exception:
                resp.close()
                raise
            return a, resp
    if tried and (compact or (session and session.upstream)):
        last_err = "upstream request failed"
    raise ApiError(502 if tried else 503, last_err, "upstream_error")


def open_upstream_monitored(payload, session=None, *, compact=False):
    model = payload.get("model")
    t0 = now()
    try:
        return open_upstream(payload, session, compact=compact)
    except ApiError as e:
        note_model_result(model, False, f"HTTP {e.code}: {e.message}", duration=now() - t0)
        raise


def map_usage(u):
    counts = usage_counts(u)
    if not counts["usage_reports"]:
        return None
    out = {"prompt_tokens": counts["input_tokens"],
           "completion_tokens": counts["output_tokens"],
           "total_tokens": counts["total_tokens"]}
    if "reasoning_tokens" in counts:
        out["completion_tokens_details"] = {"reasoning_tokens": counts["reasoning_tokens"]}
    if "cached_tokens" in counts:
        out["prompt_tokens_details"] = {"cached_tokens": counts["cached_tokens"]}
    return out


# ---------------------------------------------------------------- chat translation

def messages_to_items(messages):
    items = []
    for m in messages:
        if not isinstance(m, dict):
            raise ApiError(400, "each message must be an object")
        role = m.get("role")
        content = m.get("content")
        if role in ("tool", "function"):
            out = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
            items.append({"type": "function_call_output",
                          "call_id": m.get("tool_call_id") or m.get("name"),
                          "output": out})
            continue
        if role == "assistant" and m.get("tool_calls"):
            if content:
                items.append({"role": "assistant",
                              "content": content if isinstance(content, str) else "".join(
                                  p.get("text", "") for p in content if isinstance(p, dict))})
            for tc in m["tool_calls"]:
                fn = tc.get("function", {})
                items.append({"type": "function_call",
                              "call_id": tc.get("id"),
                              "name": fn.get("name"),
                              "arguments": fn.get("arguments", "")})
            continue
        if isinstance(content, list):
            parts = []
            for p in content:
                if not isinstance(p, dict):
                    continue
                t = p.get("type")
                if t == "text":
                    parts.append({"type": "input_text", "text": p.get("text", "")})
                elif t == "image_url":
                    image = p.get("image_url")
                    if isinstance(image, str):
                        image = {"url": image}
                    if not isinstance(image, dict) or not isinstance(image.get("url"), str) or not image["url"]:
                        raise ApiError(400, "image_url.url is required")
                    part = {"type": "input_image", "image_url": image["url"]}
                    if "detail" in image:
                        if image["detail"] not in ("auto", "low", "high", "original"):
                            raise ApiError(400, "invalid image_url.detail")
                        part["detail"] = image["detail"]
                    parts.append(part)
                elif t == "input_audio":
                    audio = p.get("input_audio")
                    if role != "user" or not isinstance(audio, dict) or audio.get("format") not in ("wav", "mp3"):
                        raise ApiError(400, "user input_audio requires format wav or mp3")
                    data = audio.get("data")
                    if not isinstance(data, str) or not data:
                        raise ApiError(400, "input_audio.data is required")
                    try:
                        base64.b64decode(data, validate=True)
                    except ValueError:
                        raise ApiError(400, "input_audio.data must be base64") from None
                    mime = "audio/wav" if audio["format"] == "wav" else "audio/mpeg"
                    parts.append({"type": "input_audio", "audio_url": f"data:{mime};base64,{data}"})
            items.append({"role": role, "content": parts})
        else:
            items.append({"role": role, "content": content or ""})
    return items


def chat_text_options(body):
    text = {}
    verbosity = body.get("verbosity")
    if verbosity is not None:
        if verbosity not in ("low", "medium", "high"):
            raise ApiError(400, "invalid verbosity")
        text["verbosity"] = verbosity
    fmt = body.get("response_format")
    if fmt is not None:
        if not isinstance(fmt, dict) or fmt.get("type") not in ("text", "json_object", "json_schema"):
            raise ApiError(400, "invalid response_format")
        target = {"type": fmt["type"]}
        if fmt["type"] == "json_schema":
            spec = fmt.get("json_schema")
            if (not isinstance(spec, dict) or not isinstance(spec.get("name"), str)
                    or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", spec["name"])
                    or not isinstance(spec.get("schema"), dict)
                    or (spec.get("strict") is not None and not isinstance(spec["strict"], bool))
                    or ("description" in spec and not isinstance(spec["description"], str))):
                raise ApiError(400, "invalid response_format.json_schema")
            target.update({k: spec[k] for k in ("name", "schema", "strict", "description") if k in spec})
        text["format"] = target
    return text


def convert_tools(tools):
    out = []
    for t in tools:
        if isinstance(t, dict) and t.get("type") == "function" and "function" in t:
            f = t["function"]
            item = {"type": "function", "name": f.get("name"),
                    "description": f.get("description", ""),
                    "parameters": f.get("parameters") or {"type": "object", "properties": {}}}
            if "strict" in f:
                item["strict"] = f["strict"]
            out.append(item)
        else:
            out.append(t)
    return out


def convert_tool_choice(tc):
    if isinstance(tc, dict) and tc.get("type") == "function" and "function" in tc:
        return {"type": "function", "name": tc["function"].get("name")}
    return tc


def finalize_from_response(model, ro):
    text, tool_calls, reasoning = [], [], []
    for item in ro.get("output", []):
        t = item.get("type")
        if t == "message":
            for c in item.get("content", []):
                if c.get("type") == "output_text" and c.get("text"):
                    text.append(c["text"])
        elif t == "function_call":
            tool_calls.append({"id": item.get("call_id") or item.get("id"),
                               "type": "function",
                               "function": {"name": item.get("name", ""),
                                            "arguments": item.get("arguments", "")}})
        elif t == "reasoning":
            for s in item.get("summary", []) or []:
                if s.get("text"):
                    reasoning.append(s["text"])
    msg = {"role": "assistant", "content": "".join(text) if text else None}
    if tool_calls:
        msg["tool_calls"] = tool_calls
    if reasoning:
        msg["reasoning_content"] = "\n\n".join(reasoning)
    finish = "tool_calls" if tool_calls else "stop"
    if ro.get("status") == "incomplete":
        finish = "length"
    out = {"id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
           "created": int(ro.get("created_at") or now()), "model": model,
           "choices": [{"index": 0, "message": msg, "finish_reason": finish}]}
    u = map_usage(ro.get("usage"))
    if u:
        out["usage"] = u
    return out


def aggregate_chat(model, resp, *, require_terminal=False, acct=None, session=None, tier=None):
    """Non-stream client: consume upstream SSE, build one OpenAI chat.completion."""
    text, reasoning, fc = [], [], {}
    completed = failed = None
    try:
        for ev in sse_events(resp):
            t = ev.get("type", "")
            if t == "response.output_text.delta":
                text.append(ev.get("delta", ""))
            elif t == "response.reasoning_summary_text.delta":
                reasoning.append(ev.get("delta", ""))
            elif t == "response.output_item.done":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    fc[it.get("id")] = it
            elif t in ("response.completed", "response.incomplete"):
                completed = ev.get("response", {})
            elif t in ("response.failed", "error"):
                failed = ev
    finally:
        try:
            resp.close()
        except Exception:
            pass
    if completed is not None:
        result = finalize_from_response(model, completed)
        if acct is not None:
            note_success(acct, session, model, "chat", completed, tier)
        return result
    if failed is not None:
        msg = note_stream_failure(acct, session, failed) if acct is not None else extract_err(failed)
        raise ApiError(502, msg, "upstream_error")
    if (text or fc) and not require_terminal:
        msg = {"role": "assistant", "content": "".join(text) or None}
        if fc:
            msg["tool_calls"] = [{"id": it.get("call_id") or i, "type": "function",
                                  "function": {"name": it.get("name", ""),
                                               "arguments": it.get("arguments", "")}}
                                 for i, it in fc.items()]
        if reasoning:
            msg["reasoning_content"] = "".join(reasoning)
        if acct is not None:
            note_success(acct, session, model, "chat", None, tier)
        return {"id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
                "created": int(now()), "model": model,
                "choices": [{"index": 0, "message": msg,
                             "finish_reason": "tool_calls" if fc else "stop"}]}
    if acct is not None:
        note_failure(acct, session=session)
    raise ApiError(502, "upstream stream ended without response.completed", "upstream_error")


def stream_chat(handler, model, resp, include_usage, acct=None, session=None, tier=None):
    """Stream client: translate upstream SSE into OpenAI chat.completion.chunk SSE."""
    cid = "chatcmpl-" + uuid.uuid4().hex
    created = int(now())
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.close_connection = True

    def chunk(delta, finish=None, usage=None):
        c = {"id": cid, "object": "chat.completion.chunk", "created": created,
             "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        if usage is not None:
            c["usage"] = usage
        handler.sse_write(c)

    chunk({"role": "assistant", "content": ""})
    tc_index, tc_args_seen = {}, {}
    completed = failed = None
    try:
        for ev in sse_events(resp):
            t = ev.get("type", "")
            if t == "response.output_text.delta":
                if ev.get("delta"):
                    chunk({"content": ev["delta"]})
            elif t == "response.reasoning_summary_text.delta":
                if ev.get("delta"):
                    chunk({"reasoning_content": ev["delta"]})
            elif t == "response.output_item.added":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    iid = it.get("id")
                    idx = len(tc_index)
                    tc_index[iid] = idx
                    tc_args_seen[iid] = False
                    chunk({"tool_calls": [{"index": idx, "id": it.get("call_id") or iid,
                                           "type": "function",
                                           "function": {"name": it.get("name", ""),
                                                        "arguments": ""}}]})
            elif t == "response.function_call_arguments.delta":
                iid = ev.get("item_id")
                if iid in tc_index and ev.get("delta"):
                    tc_args_seen[iid] = True
                    chunk({"tool_calls": [{"index": tc_index[iid],
                                           "function": {"arguments": ev["delta"]}}]})
            elif t == "response.output_item.done":
                it = ev.get("item", {})
                if it.get("type") == "function_call":
                    iid = it.get("id")
                    if iid not in tc_index:
                        idx = len(tc_index)
                        tc_index[iid] = idx
                        chunk({"tool_calls": [{"index": idx, "id": it.get("call_id") or iid,
                                               "type": "function",
                                               "function": {"name": it.get("name", ""),
                                                            "arguments": it.get("arguments", "")}}]})
                    elif not tc_args_seen.get(iid) and it.get("arguments"):
                        chunk({"tool_calls": [{"index": tc_index[iid],
                                               "function": {"arguments": it["arguments"]}}]})
            elif t in ("response.completed", "response.incomplete"):
                completed = ev.get("response", {})
            elif t in ("response.failed", "error"):
                failed = ev
    finally:
        try:
            resp.close()
        except Exception:
            pass
    if completed is None:
        err_msg = extract_err(failed) if failed is not None else ""
        if failed is not None:
            log.error("upstream failed mid-stream: %s", err_msg)
        else:
            log.error("upstream stream ended without response.completed")
        if acct is not None:
            note_stream_failure(acct, session, failed)
    elif acct is not None:
        note_success(acct, session, model, "chat", completed, tier)
    usage = map_usage((completed or {}).get("usage"))
    # Mirror finalize_from_response: truncation is "length"; a failed or cut-off
    # stream must not look like a normal completion (Pi maps unknown reasons to error).
    if completed is not None and completed.get("status") == "incomplete":
        finish = "length"
    elif completed is None:
        finish = "error"
    else:
        finish = "tool_calls" if tc_index else "stop"
    chunk({}, finish=finish)
    if include_usage and usage:
        handler.sse_write({"id": cid, "object": "chat.completion.chunk", "created": created,
                           "model": model, "choices": [], "usage": usage})
    handler.wfile.write(b"data: [DONE]\n\n")
    handler.wfile.flush()


# ---------------------------------------------------------------- opencode CLI bridge

def is_opencode_model(model):
    return isinstance(model, str) and model.startswith(OPENCODE_MODEL_PREFIX)


def model_allowed(model):
    """True when the model is a free opencode model or an allowlisted SIWC model."""
    if is_opencode_model(model):
        return True
    return isinstance(model, str) and model in SIWC_MODEL_ALLOWLIST


def opencode_prompt(messages):
    """Flatten OpenAI messages into one text prompt piped to `opencode run`."""
    lines = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = m.get("role") or "user"
        content = m.get("content")
        if isinstance(content, list):
            parts = []
            for p in content:
                if isinstance(p, dict):
                    t = p.get("type")
                    if t == "text":
                        parts.append(p.get("text", ""))
                    elif t == "image_url":
                        parts.append("[image]")
            text = "".join(parts)
        elif isinstance(content, str):
            text = content
        else:
            text = json.dumps(content, ensure_ascii=False) if content is not None else ""
        label = {"system": "系统", "user": "用户", "assistant": "助手",
                 "tool": "工具结果", "function": "工具结果"}.get(role, role)
        lines.append(f"[{label}]\n{text}")
    return "\n\n".join(lines)


def opencode_usage(tokens):
    """Map opencode step_finish tokens -> OpenAI usage dict (cache read -> cached_tokens)."""
    if not isinstance(tokens, dict):
        return None
    inp = int(tokens.get("input") or 0)
    out = int(tokens.get("output") or 0)
    total = int(tokens.get("total") or (inp + out))
    cache = tokens.get("cache") or {}
    cached = int(cache.get("read") or 0)
    u = {"prompt_tokens": inp, "completion_tokens": out, "total_tokens": total}
    if cached:
        u["prompt_tokens_details"] = {"cached_tokens": cached}
    return u


def opencode_events(model, prompt, timeout=None):
    """Yield parsed JSON events from `opencode run --format json` with a hard timeout."""
    timeout = timeout or OPENCODE_TIMEOUT
    cmd = [OPENCODE_BIN, "run", "-m", model, "--format", "json"]
    # The gateway service carries HTTPS_PROXY for SIWC/OpenAI. The opencode CLI
    # free-model bridge uses its own provider and must not inherit that proxy,
    # or requests hang until the watchdog kills them.
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, text=True, cwd=OPENCODE_DIR,
                            bufsize=1, env=env)
    def watchdog():
        time.sleep(timeout)
        if proc.poll() is None:
            log.warning("opencode bridge timeout, killing pid=%s", proc.pid)
            proc.kill()
    threading.Thread(target=watchdog, daemon=True).start()
    try:
        proc.stdin.write(prompt)
        proc.stdin.close()
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue
    finally:
        if proc.poll() is None:
            proc.kill()
        try:
            proc.stdout.close()
        except Exception:
            pass


def aggregate_opencode_chat(model, messages, timeout=None, source="request"):
    """Non-stream: collect all text events into one chat.completion."""
    timeout = timeout or OPENCODE_TIMEOUT
    t0 = now()
    text_parts, usage, failed = [], None, False
    try:
        for ev in opencode_events(model, opencode_prompt(messages), timeout=timeout):
            t = ev.get("type")
            if t == "text":
                d = (ev.get("part") or {}).get("text") or ""
                if d:
                    text_parts.append(d)
            elif t == "step_finish":
                part = ev.get("part") or {}
                usage = opencode_usage(part.get("tokens"))
                if part.get("reason") not in (None, "stop", "tool-use"):
                    failed = True
            elif t in ("error", "response.failed"):
                failed = True
        dur = now() - t0
        if not text_parts or failed:
            err = f"timeout after {timeout}s" if dur >= timeout - 1.5 else "opencode returned no text"
            note_model_result(model, False, err, duration=dur, source=source)
            raise ApiError(502, "opencode free model returned no text", "upstream_error")
        out = {"id": "chatcmpl-" + uuid.uuid4().hex, "object": "chat.completion",
               "created": int(now()), "model": model,
               "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(text_parts)},
                            "finish_reason": "stop"}]}
        if usage:
            out["usage"] = usage
        note_model_result(model, True, duration=dur, source=source)
        return out
    except ApiError:
        raise
    except Exception as e:
        note_model_result(model, False, f"{type(e).__name__}: {e}", duration=now() - t0, source=source)
        raise


def stream_opencode_chat(handler, model, messages, include_usage):
    """Stream: translate opencode text events into OpenAI chat.completion.chunk SSE."""
    cid = "chatcmpl-" + uuid.uuid4().hex
    created = int(now())
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.close_connection = True

    def chunk(delta, finish=None, usage=None):
        c = {"id": cid, "object": "chat.completion.chunk", "created": created,
             "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        if usage is not None:
            c["usage"] = usage
        handler.sse_write(c)

    chunk({"role": "assistant", "content": ""})
    t0 = now()
    text_parts, usage, failed = [], None, False
    try:
        for ev in opencode_events(model, opencode_prompt(messages)):
            t = ev.get("type")
            if t == "text":
                d = (ev.get("part") or {}).get("text") or ""
                if d:
                    text_parts.append(d)
                    chunk({"content": d})
            elif t == "step_finish":
                part = ev.get("part") or {}
                usage = opencode_usage(part.get("tokens"))
                if part.get("reason") not in (None, "stop", "tool-use"):
                    failed = True
            elif t in ("error", "response.failed"):
                failed = True
    except Exception as e:
        log.error("opencode bridge error: %s", e)
        failed = True
    dur = now() - t0
    finish = "error" if (failed or not text_parts) else "stop"
    if finish == "error":
        err = f"timeout after {OPENCODE_TIMEOUT}s" if dur >= OPENCODE_TIMEOUT - 1.5 else "opencode returned no text"
        note_model_result(model, False, err, duration=dur)
    else:
        note_model_result(model, True, duration=dur)
    chunk({}, finish=finish)
    if include_usage and usage:
        handler.sse_write({"id": cid, "object": "chat.completion.chunk", "created": created,
                           "model": model, "choices": [], "usage": usage})
    handler.wfile.write(b"data: [DONE]\n\n")
    handler.wfile.flush()



# ---------------------------------------------------------------- admin UI

ADMIN_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>SIWC账号管理器</title>
<style>
:root{color-scheme:dark;--bg:#0f1115;--surface:#171a21;--surface2:#1d212b;--line:#2a2f3b;--ink:#e8ebf2;--muted:#8b93a5;--blue:#5b8def;--blue2:#7aa2ff;--green:#4fd18b;--amber:#f0b64b;--red:#ef6b73;--row:#1b202b}
*{box-sizing:border-box}
body{font:13px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI","Microsoft YaHei",sans-serif;background:var(--bg);color:var(--ink);margin:0;padding:clamp(12px,2.4vw,28px);max-width:1500px;margin:0 auto}
h1{font-size:clamp(22px,3vw,30px);letter-spacing:-.02em;margin:0}h2{font-size:15px;margin:0}
.top{display:flex;flex-wrap:wrap;gap:12px;align-items:flex-start;justify-content:space-between;margin-bottom:18px}
.title-sub{color:var(--muted);font-size:12px;margin-top:4px}
.top-right{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
.pill{padding:5px 12px;border-radius:999px;font-size:12px;border:1px solid var(--line);background:var(--surface);white-space:nowrap}
.pill.on{color:var(--green);border-color:#2c5a43;background:#16281f}
.pill.cur{color:var(--ink);background:var(--surface2)}
.tabs{display:flex;gap:6px;border-bottom:1px solid var(--line);margin:0 0 14px}
.tab{padding:9px 16px;cursor:pointer;color:var(--muted);border:none;background:none;font:inherit;font-weight:600;border-bottom:2px solid transparent;margin-bottom:-1px}
.tab.active{color:var(--ink);border-bottom-color:var(--blue)}
.tab:hover{color:var(--ink)}
.toolbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:14px}
button,.btn{background:var(--blue);color:#fff;border:1px solid transparent;border-radius:7px;padding:7px 13px;cursor:pointer;font:inherit;font-weight:600}
button:hover,.btn:hover{background:#6c9bf5}
button.ghost{background:var(--surface2);color:var(--ink);border-color:var(--line)}
button.ghost:hover{background:#262c38}
button.danger{background:#3a2228;color:var(--red);border-color:#5a2f38}
button.danger:hover{background:#4d2a32}
button:disabled{opacity:.5;cursor:wait}
input,select,textarea{background:#0d1016;color:var(--ink);border:1px solid var(--line);border-radius:7px;padding:7px 9px;font:inherit;max-width:100%}
textarea{display:block;width:100%;resize:vertical}
#key{flex:1;min-width:220px}
input[type=checkbox]{accent-color:var(--blue)}
.keybar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:10px 12px;margin-bottom:14px}
.kv{color:var(--muted);font-size:12px}
.msg{font-size:12px}.msg.good{color:var(--green)}.msg.bad{color:var(--red)}
#msg:not(:empty){margin:6px 0 12px}
.mono{font-family:ui-monospace,Consolas,"Courier New",monospace}
.card{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:14px}
.panel{display:none}.panel.show{display:block}
.table-wrap{overflow:auto;background:var(--surface);border:1px solid var(--line);border-radius:10px}
table{border-collapse:collapse;width:100%;font-size:12.5px;font-variant-numeric:tabular-nums}
th,td{padding:9px 12px;text-align:left;white-space:nowrap;border-bottom:1px solid var(--line)}
th{color:var(--muted);font-weight:600;background:#12151c;position:sticky;top:0;z-index:2;cursor:default}
tbody tr:hover{background:#1c212c}
tbody tr.cur{background:#1a2740;box-shadow:inset 3px 0 var(--blue)}
tbody tr:last-child td{border-bottom:none}
td.email,th.email{max-width:250px;overflow:hidden;text-overflow:ellipsis}
.badge{display:inline-block;padding:2px 9px;border-radius:999px;font-size:11.5px;font-weight:600;white-space:nowrap}
.badge.ok{color:var(--green);background:#163024}
.badge.cool{color:var(--amber);background:#3a2f16}
.badge.off{color:var(--muted);background:#262b35}
.badge.err{color:var(--red);background:#3a2026}
.badge.rel{color:var(--amber);background:#3a2f16}
.badge.siwc{color:var(--blue2);background:#1b2c48}
.badge.codex{color:#c3a6ff;background:#2e2547}
.rate{color:var(--green);font-weight:600}
.rate.mid{color:var(--amber)}.rate.low{color:var(--red)}
.errcell{color:var(--red);max-width:230px;overflow:hidden;text-overflow:ellipsis}
.bar{height:4px;border-radius:999px;background:#262c38;margin-top:4px;overflow:hidden;min-width:70px}
.bar i{display:block;height:100%;background:var(--green);border-radius:999px}
.bar i.warn{background:var(--amber)}.bar i.hot{background:var(--red)}
.mini{font-size:11px;color:var(--muted)}
.rowbtns{display:flex;gap:5px}
.rowbtns button{font-size:11.5px;padding:3px 9px}
.section-title{display:flex;justify-content:space-between;align-items:baseline;gap:8px;margin:20px 0 10px}
.overview{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:14px}
.tile b{display:block;font-size:20px;margin-bottom:2px}
.addcard{max-width:760px}
.addcard .row{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:8px}
.events{font-size:12px;max-height:300px;overflow:auto}
.events div{padding:5px 0;border-bottom:1px solid var(--line)}
.events div:last-child{border-bottom:none}
.usage-controls{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:12px}
.usage-controls label{display:flex;gap:6px;align-items:center;color:var(--muted);font-size:12px}
.note{color:var(--muted);font-size:11.5px;margin-top:8px;line-height:1.6}
.link{color:var(--blue2);text-decoration:none;cursor:pointer}
.link:hover{text-decoration:underline}
@media(max-width:760px){
  .top{flex-direction:column}
  th,td{padding:7px 9px}
  #key{min-width:140px}
}
</style>
</head>
<body>
<div class="top">
  <div>
    <h1>SIWC账号管理器</h1>
    <div class="title-sub" id="meta">http://127.0.0.1:8318 · Codex 经由该网关调用网页版模型</div>
  </div>
  <div class="top-right">
    <span class="pill on" id="servicePill">服务：在线</span>
    <span class="pill cur" id="curPill">当前账号：—</span>
    <span class="pill" id="authPill" style="display:none">未鉴权</span>
    <button class="ghost" id="keyToggle" onclick="toggleKeybar()" style="font-size:11px;padding:3px 8px;opacity:.55">密钥</button>
  </div>
</div>

<div class="keybar" id="keybar" style="display:none">
  <label class="kv" for="key">API Key</label>
  <input id="key" type="password" autocomplete="off" placeholder="服务器上用 key 命令查询">
  <button onclick="saveKey()">保存</button>
  <button class="ghost" onclick="load()">刷新列表</button>
  <label class="kv"><input type="checkbox" id="auto" checked> 自动刷新 · 10s</label>
  <span class="kv" id="keystat"></span>
</div>
<div id="msg" class="msg" role="status"></div>

<div class="tabs">
  <button class="tab active" data-tab="accounts" onclick="switchTab('accounts')">账号管理</button>
  <button class="tab" data-tab="usage" onclick="switchTab('usage')">Token 用量与提示缓存</button>
  <button class="tab" data-tab="models" onclick="switchTab('models')">可用模型</button>
  <button class="tab" data-tab="monitor" onclick="switchTab('monitor')">模型监控</button>
</div>

<!-- ============ 账号管理面板 ============ -->
<div class="panel show" id="panel-accounts">
  <div class="toolbar">
    <button class="ghost" onclick="load()">刷新列表</button>
    <button onclick="openAdd()">新增账号…</button>
    <button class="ghost" id="btnSwitch" onclick="batchAction('switch')">切换到此账号</button>
    <button class="ghost" id="btnAuto" onclick="switchAuto()">恢复自动</button>
    <button class="ghost" id="btnTest" onclick="batchAction('test')">测试选中</button>
    <button class="ghost" id="btnTestAll" onclick="batchAction('testall')">全部测试</button>
    <button class="danger" id="btnRemove" onclick="batchAction('remove')">删除账号</button>
    <span class="kv" id="selHint">勾选行后可执行批量操作 · 单击行选中</span>
  </div>
  <div class="overview" id="overview"></div>
  <div class="table-wrap">
    <table aria-label="账号列表">
      <thead><tr>
        <th style="width:34px">当前</th>
        <th style="width:56px">ID</th>
        <th class="email">邮箱</th>
        <th>状态</th>
        <th style="text-align:right">请求</th>
        <th style="text-align:right">成功率</th>
        <th style="text-align:right">5h 缓存率<br><span class="mini">未缓存输入</span></th>
        <th style="text-align:right">Token 剩余</th>
        <th>最后错误</th>
      </tr></thead>
      <tbody id="acctRows"><tr><td colspan="9" class="kv">鉴权后查看账号。</td></tr></tbody>
    </table>
  </div>

  <div class="section-title"><h2>账号详情与操作</h2><span class="kv" id="detailHint">选中账号后可续期/启停/重登</span></div>
  <div id="accountDetail" class="card kv">鉴权后查看账号详情。</div>

  <div class="section-title"><h2>事件</h2><span class="kv">自动重登 / 审计留存 · 最近 20 条</span></div>
  <div id="events" class="card events kv">鉴权后查看事件。</div>

</div>

<!-- ============ Token 用量面板 ============ -->
<div class="panel" id="panel-usage">
  <div class="usage-controls">
    <label>统计范围 <select id="usage-window"><option value="usage_total">累计</option><option value="usage_5h">近 5 小时</option></select></label>
    <label>分组 <select id="usage-group">
      <option value="accounts">账号</option><option value="providers">账号类型</option>
      <option value="models">请求模型</option><option value="cache">缓存命中情况</option>
      <option value="channels">传输通道</option><option value="tiers">服务档位</option><option value="overall">会话续轮</option>
    </select></label>
    <label>按 <select id="usage-sort">
      <option value="total_tokens">总 Token</option><option value="input_tokens">输入</option><option value="output_tokens">输出</option>
      <option value="cached_tokens">缓存命中</option><option value="uncached_tokens">未缓存输入</option>
      <option value="cache_hit_percent">缓存命中率</option><option value="responses">响应次数</option>
    </select> 降序</label>
    <span class="kv" id="usage-since"></span>
  </div>
  <div class="overview" id="usage-summary"></div>
  <div class="table-wrap"><table aria-label="Token 用量">
    <thead><tr><th id="usage-label">账号</th><th style="text-align:right">总 Token</th><th style="text-align:right">输入</th>
      <th style="text-align:right">输出</th><th style="text-align:right">其中推理</th><th style="text-align:right">缓存命中率</th>
      <th style="text-align:right">命中输入</th><th style="text-align:right">未缓存输入</th><th style="text-align:right">无明细输入</th>
      <th style="text-align:right">命中/明细<br>有用量/响应</th></tr></thead>
    <tbody id="usage-rows"></tbody>
  </table></div>
  <p class="note">命中率 = 命中输入 ÷ 有缓存明细的输入。一次响应读取至少 1 个缓存 token 即算命中。未报告缓存明细的输入单列，不算未命中。缓存已计入输入，推理已计入输出。用量不能直接折算为订阅剩余额度。</p>

  <div class="section-title"><h2>额度使用情况</h2>
    <label class="kv">排序 <select id="pool-sort">
      <option value="short">5 小时已用最少</option><option value="week">7 天已用最少</option>
      <option value="reset">最早重置</option><option value="uncached">近 5h 未缓存输入最多</option>
    </select></label>
  </div>
  <div class="overview" id="quota-summary"></div>
  <div class="table-wrap"><table aria-label="额度">
    <thead><tr><th>账号</th><th>5 小时已用 / 额度</th><th>7 天已用 / 额度</th><th>状态</th>
      <th>Credits</th><th style="text-align:right">近 5h 缓存率<br>未缓存输入</th><th>额度快照</th></tr></thead>
    <tbody id="pool-rows"></tbody>
  </table></div>
  <p class="kv note" id="quota-note"></p>
</div>

<!-- ============ 可用模型面板 ============ -->
<div class="panel" id="panel-models">
  <div class="toolbar">
    <button class="ghost" onclick="load()">刷新列表</button>
    <input id="model-search" type="text" placeholder="搜索模型 ID / 名称…" oninput="renderModels()" style="min-width:220px">
    <label class="kv"><input type="checkbox" id="model-free-only" onchange="renderModels()"> 只看免费</label>
    <span class="kv" id="model-count"></span>
  </div>
  <div class="table-wrap"><table aria-label="可用模型">
    <thead><tr><th>模型 ID</th><th>来源</th><th>名称</th><th>上下文</th><th>推理档位</th><th style="width:64px">操作</th></tr></thead>
    <tbody id="modelrows"><tr><td colspan="6" class="kv">鉴权后查看模型。</td></tr></tbody>
  </table></div>
  <p class="kv note">来源为「免费」的模型由本地 opencode CLI 提供，不占用账号 token；调用时模型名填完整 ID（含 opencode/ 前缀）。可用列表每 5 分钟自动刷新。</p>
</div>

<!-- ============ 模型监控面板 ============ -->
<div class="panel" id="panel-monitor">
  <div class="toolbar">
    <button class="ghost" onclick="load()">刷新状态</button>
    <button class="ghost" onclick="probeFreeModels()">检测全部免费模型</button>
    <label class="kv">筛选 <select id="monitor-filter" onchange="renderMonitor()">
      <option value="">全部状态</option><option value="usable">可用 / 额度紧张</option>
      <option value="ok">可用</option><option value="quota_low">额度紧张</option>
      <option value="quota_exhausted">额度不足</option><option value="failed">不可用 / 超时 / 失败</option>
      <option value="untested">未检测 / 检测中</option>
    </select></label>
    <label class="kv"><input type="checkbox" id="monitor-free-only" onchange="renderMonitor()"> 只看免费</label>
    <input id="monitor-search" type="text" placeholder="搜索模型 ID / 名称…" oninput="renderMonitor()" style="min-width:200px">
    <span class="kv" id="monitor-meta"></span>
  </div>
  <div class="overview" id="monitor-summary"></div>
  <div class="table-wrap"><table aria-label="模型监控">
    <thead><tr><th>模型 ID</th><th>来源</th><th>状态</th><th>可用账号</th><th>额度 / 剩余</th>
      <th>最近成功</th><th>最近失败</th><th>说明</th><th style="width:72px">操作</th></tr></thead>
    <tbody id="monitor-rows"><tr><td colspan="9" class="kv">鉴权后查看模型监控。</td></tr></tbody>
  </table></div>
  <p class="note">状态来自实时账号额度/冷却信息与最近调用结果：<b>可用</b>表示至少一个账号可路由；<b>额度不足</b>表示提供该模型的账号正在额度/限流冷却或额度已用满；<b>额度紧张</b>表示最紧窗口已用 ≥90% 但尚未耗尽。免费 opencode 模型由后台定时探测（默认每 30 分钟，单次 25 秒超时），也可点「检测」手动测试；免费模型不占用账号额度。</p>
</div>

<!-- ============ 新增账号弹层 ============ -->
<div id="addModal" class="card addcard" style="display:none;margin-top:18px">
  <div class="section-title"><h2>添加账号</h2><span class="kv">浏览器授权 · 15 分钟有效</span></div>
  <div class="row">
    <label for="acct-type">账号类型</label>
    <select id="acct-type" onchange="setLoginType()"><option value="siwc">SIWC</option><option value="codex">Codex OAuth</option></select>
    <button id="login-new" onclick="loginNew()">① 生成授权链接</button>
    <button class="ghost" onclick="closeAdd()">关闭</button>
  </div>
  <p class="kv" id="loginhint"></p>
  <div id="authurl" style="display:none;margin:8px 0">
    <textarea id="aurl" rows="2" readonly aria-label="授权链接"></textarea>
    <div class="row" style="margin-top:6px">
      <a id="open-auth" class="btn ghost" target="_blank" rel="noopener noreferrer">打开授权页</a>
      <button class="ghost" onclick="copyUrl()">复制授权链接</button>
    </div>
  </div>
  <textarea id="cburl" rows="2" placeholder="粘贴完整回调 URL" autocomplete="off" spellcheck="false"></textarea>
  <div class="row" style="margin-top:8px"><button id="login-submit" onclick="loginSubmit()">③ 提交回调入库</button><span id="loginmsg" class="msg"></span></div>
</div>

<script>
const $=id=>document.getElementById(id);
const params=new URLSearchParams(location.search);
let KEY=params.get("key")||localStorage.getItem("siwc_key")||"";
let DATA=null,OFF=0,REV=0,SELECTED=null;
const BUSY=new Set();
if(KEY){$("key").value=KEY;localStorage.setItem("siwc_key",KEY);}else{$("keybar").style.display="flex";}
function toggleKeybar(){const el=$("keybar");el.style.display=(el.style.display==="none"?"flex":"none");if(el.style.display==="flex")setTimeout(()=>$("key").focus(),0);}
if(params.has("key")){params.delete("key");history.replaceState(null,"",location.pathname+(params.size?"?"+params:"")+location.hash);}
$("key").addEventListener("keydown",e=>{if(e.key==="Enter")saveKey();});
function saveKey(){const k=$("key").value.trim();if(KEY!==k){KEY=k;localStorage.setItem("siwc_key",KEY);clearData();setLoginType();msg("");}load();}
function esc(s){return String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
async function api(path,method="GET",body){
  if(!KEY)throw new Error("请先输入 API Key");
  const opt={method,cache:"no-store",headers:{Authorization:"Bearer "+KEY}};
  if(body!==undefined){opt.headers["Content-Type"]="application/json";opt.body=JSON.stringify(body);}
  const r=await fetch(path,opt),d=await r.json().catch(()=>({}));
  if(!r.ok)throw Object.assign(new Error(d.error?.message||("HTTP "+r.status)),{status:r.status});
  return d;
}
function msg(t,good,id="msg"){$(id).textContent=t;$(id).className="msg "+(good?"good":"bad");}
function fmtDur(s){s=Math.max(0,Math.ceil(s));const d=Math.floor(s/86400),h=Math.floor(s/3600)%24,m=Math.floor(s/60)%60;return d?`${d}天${h}小时`:(h?`${h}小时`:"")+(m?m+"分":`${s%60}秒`);}
function fmtReset(s){const x=Math.max(0,Math.ceil(s)),d=Math.floor(x/86400),c=[Math.floor(x/3600)%24,Math.floor(x/60)%60,x%60].map(n=>String(n).padStart(2,"0"));return(d?d+"天 "+c.slice(0,2).join(":"):c.join(":"))+" 后重置";}
function fmtTime(t){return t?new Date(t*1000).toLocaleString():"—";}
function fmtNum(n){return Number.isFinite(n)?Number(n).toLocaleString():"—";}
function pct(n){return Number.isFinite(n)?Number(n.toFixed(2))+"%":"—";}
function cachePct(u){return pct(u?.cache_hit_percent);}
function clearData(){
  DATA=null;SELECTED=null;$("meta").textContent="http://127.0.0.1:8318 · Codex 经由该网关调用网页版模型";$("overview").innerHTML="";
  $("acctRows").innerHTML='<tr><td colspan="9" class="kv">鉴权后查看账号。</td></tr>';
  $("accountDetail").innerHTML='鉴权后查看账号详情。';$("events").innerHTML="鉴权后查看事件。";
  $("modelrows").innerHTML='<tr><td colspan="6" class="kv">鉴权后查看模型。</td></tr>';
  $("monitor-rows").innerHTML='<tr><td colspan="9" class="kv">鉴权后查看模型监控。</td></tr>';
  for(const id of ["quota-summary","pool-rows","usage-rows","usage-summary","usage-since","monitor-summary","monitor-meta"])$(id).innerHTML="";
  $("curPill").textContent="当前账号：—";
  $("authPill").textContent="未鉴权";$("authPill").className="pill";
}
async function load(){
  const rev=++REV;
  if(!KEY){$("keystat").textContent="请先输入 API Key";$("authPill").textContent="未鉴权";$("authPill").className="pill";return;}
  try{const d=await api("/admin/status");if(rev!==REV)return;OFF=d.time-Date.now()/1000;
    $("keystat").textContent="✓ 已鉴权";$("authPill").textContent="✓ 已鉴权";$("authPill").className="pill on";render(d);
  }catch(e){if(rev!==REV)return;if(e.status===401)clearData();$("keystat").textContent="连接失败："+e.message;$("authPill").textContent="连接失败";$("authPill").className="pill";}
}
function switchTab(name){
  document.querySelectorAll(".tab").forEach(t=>t.classList.toggle("active",t.dataset.tab===name));
  $("panel-accounts").classList.toggle("show",name==="accounts");
  $("panel-usage").classList.toggle("show",name==="usage");
  $("panel-models").classList.toggle("show",name==="models");
  $("panel-monitor").classList.toggle("show",name==="monitor");
  if(name==="models")renderModels();
  if(name==="monitor")renderMonitor();
}
function statusOf(a,t){
  if(a.status==="disabled")return["off","已停用"];
  if(a.status==="relogin")return["rel","待重登"];
  const cool=a.cooldown_until-t;if(cool>0)return["cool","冷却 "+fmtDur(cool)];
  if(a.expires_at-t<=0)return["err","Token 已过期"];
  return["ok","可用"];
}
function renderAccountTable(){
  if(!DATA)return;
  const t=Date.now()/1000+OFF;
  $("acctRows").innerHTML=DATA.accounts.map((a,i)=>{
    const [cls,label]=statusOf(a,t);
    const rate=a.requests?a.successes/a.requests*100:null;
    const rateCls=rate===null?"":rate>=90?"rate":rate>=70?"rate mid":"rate low";
    const u5=DATA.usage_5h.accounts?.[a.id],uc=DATA.usage_total.accounts?.[a.id];
    const live5=Number.isFinite(u5?.cache_hit_percent);
    const u=live5?u5:uc;
    const cache=u?.cache_hit_percent;
    const cacheCls=Number.isFinite(cache)?(cache>=20?"rate":cache>=5?"rate mid":"rate low"):"kv";
    const cacheTitle=Number.isFinite(cache)?(live5?"近 5 小时缓存命中率":"累计缓存命中率（近 5h 无请求）"):"暂无缓存数据";
    const credits=a.quota_summary?.credits_balance??"—";
    const err=a.last_error?`<span class="errcell" title="${esc(a.last_error)}">${esc(a.last_error)}</span>`:'<span class="kv">—</span>';
    const cur=SELECTED===a.id?"cur":"";
    return `<tr class="${cur}" data-id="${esc(a.id)}" onclick="selectAccount('${esc(a.id)}')">
      <td>${DATA.preferred_account===a.id?'<span style="color:var(--green)">★ 首选</span>':(SELECTED===a.id?'<span style="color:var(--blue)">● 选中</span>':'<span class="kv">—</span>')}</td>
      <td class="mono">${esc(a.id)}</td>
      <td class="email" title="${esc(a.email||"")}">${esc(a.email||"邮箱未提供")}</td>
      <td><span class="badge ${cls}">${label}</span> <span class="badge ${a.type==="codex"?"codex":"siwc"}">${a.type==="codex"?"Codex":"SIWC"}</span></td>
      <td style="text-align:right">${fmtNum(a.requests)}</td>
      <td style="text-align:right" class="${rateCls}">${rate===null?"—":rate.toFixed(0)+"%"}</td>
      <td style="text-align:right" title="${cacheTitle}"><span class="${cacheCls}">${cachePct(u)}</span><div class="mini">${fmtNum(u?.uncached_tokens)}</div></td>
      <td style="text-align:right">${esc(credits)}</td>
      <td>${err}</td></tr>`;
  }).join("")||'<tr><td colspan="9" class="kv">暂无账号，请点「新增账号」。</td></tr>';
}
function renderDetail(){
  if(!DATA){$("accountDetail").innerHTML="鉴权后查看账号详情。";return;}
  const a=DATA.accounts.find(x=>x.id===SELECTED);
  if(!a){$("accountDetail").innerHTML='<span class="kv">选中一行账号后可查看详细操作。</span>';$("detailHint").textContent="选中账号后可续期/启停/重登";return;}
  const t=Date.now()/1000+OFF;const busy=BUSY.has(a.id)?" disabled":"";
  const [cls,label]=statusOf(a,t);
  $("detailHint").textContent=a.id+" · "+label;
  $("accountDetail").innerHTML=`<div style="display:flex;flex-wrap:wrap;gap:14px;align-items:center;margin-bottom:10px">
      <b>${esc(a.email||a.id)}</b><span class="badge ${cls}">${label}</span>
      <span class="kv mono">${esc(a.id)}</span><span class="kv">${esc(a.plan||"套餐未提供")}</span></div>
    <div style="display:flex;flex-wrap:wrap;gap:18px;margin-bottom:10px">
      <span class="kv">Account ID <b class="mono">${esc(a.account_id||"—")}</b></span>
      <span class="kv">Token 到期 <b>${a.expires_at-t>0?fmtDur(a.expires_at-t):"已过期"}</b></span>
      <span class="kv">最近续期 <b>${fmtTime(a.last_refresh)}</b></span>
      <span class="kv">模型目录 <b>${fmtNum(a.models_count)}</b></span></div>
    <div style="display:flex;flex-wrap:wrap;gap:18px;margin-bottom:10px">
      <span class="kv">请求 <b>${fmtNum(a.requests)}</b></span>
      <span class="kv">成功 <b>${fmtNum(a.successes)}</b></span>
      <span class="kv">失败 <b>${fmtNum(a.failures)}</b></span>
      <span class="kv">活跃会话 <b>${fmtNum(a.active_sessions)}</b></span>
      <span class="kv">绑定合计 <b>${fmtNum(a.bound_sessions)}</b></span>
      <span class="kv">推理中 <b>${fmtNum(a.in_flight)}</b></span></div>
    ${a.last_error?`<p class="msg bad" style="margin-bottom:10px">最近错误：${esc(a.last_error)}</p>`:""}
    <div class="rowbtns">
      <button data-act="refresh" data-id="${esc(a.id)}"${busy}>强制续期</button>
      <button class="ghost" data-act="toggle" data-id="${esc(a.id)}"${busy}>${a.status==="disabled"?"启用":"禁用"}</button>
      <button class="ghost" data-act="quota" data-id="${esc(a.id)}"${busy}>刷新额度</button>
      <button class="ghost" data-act="relogin" data-id="${esc(a.id)}"${busy}>重新登录</button>
      <button class="danger" data-act="remove" data-id="${esc(a.id)}"${busy}>删除</button>
    </div>`;
}
function selectAccount(id){SELECTED=id;renderAccountTable();renderDetail();}
async function detailAction(e){
  const btn=e.target.closest("button[data-act]");if(!btn)return;
  const id=btn.dataset.id,kind=btn.dataset.act;
  const a=DATA?.accounts.find(x=>x.id===id);if(!a||BUSY.has(id))return;
  if(kind==="remove"&&!confirm("确认删除账号 "+id+"？凭证将从网关删除。"))return;
  if(kind==="relogin"&&!confirm("确认重新登录 "+id+"？将自动跑浏览器授权并原地替换 token。"))return;
  BUSY.add(id);btn.disabled=true;
  try{
    const enabled=a.status==="disabled",path=kind==="quota"?"/admin/quota":"/accounts/"+kind;
    const r=await api(path,"POST",kind==="toggle"?{id,enabled}:{id});
    if(kind==="refresh")msg(id+(r.ok?" 续期成功":" 续期失败："+(r.account?.last_error||"请查看状态")),r.ok);
    if(kind==="toggle")msg(id+(enabled?" 已启用":" 已禁用"),true);
    if(kind==="quota")msg(id+" · "+(r.quota?.available?"已获取上游数据":"未获取到额度，请查看探测状态"),r.quota?.available);
    if(kind==="remove"){msg(id+" 已删除",true);SELECTED=null;}
    if(kind==="relogin")msg(id+" 已加入重登队列（后台自动执行，见事件面板）",true);
  }catch(e){msg(e.message,false);}finally{BUSY.delete(id);load();}
}
$("accountDetail").addEventListener("click",detailAction);
async function switchAuto(){
  try{await api("/accounts/switch","POST",{id:null});msg("已恢复自动轮转",true);}catch(e){msg(e.message,false);}load();
}
async function batchAction(kind){
  if(!SELECTED&&kind!=="testall"){msg("请先勾选一个账号",false);return;}
  if(kind==="switch"){
    try{const r=await api("/accounts/switch","POST",{id:SELECTED});
      msg("已切换到 "+SELECTED+(r.preferred_account?"（优先使用，不可用时自动回退）":""),true);
    }catch(e){msg(e.message,false);}load();return;
  }
  const targets=kind==="testall"?DATA.accounts.map(a=>a.id):[SELECTED];
  if(kind==="remove"&&!confirm("确认删除账号 "+SELECTED+"？凭证将从网关删除。"))return;
  for(const id of targets){
    if(BUSY.has(id))continue;BUSY.add(id);
    try{
      if(kind==="test"||kind==="testall"){
        const r=await api("/accounts/refresh","POST",{id});
        const q=await api("/admin/quota","POST",{id});
        msg(id+" 测试完成 · 续期"+(r.ok?"成功":"失败")+" · 额度"+(q.quota?.available?"已获取":"未提供"),true);
      }else if(kind==="remove"){
        await api("/accounts/remove","POST",{id});msg(id+" 已删除",true);SELECTED=null;
      }
    }catch(e){msg(id+"："+e.message,false);}finally{BUSY.delete(id);}
  }
  load();
}
function openAdd(){$("addModal").style.display="block";$("addModal").scrollIntoView({behavior:"smooth"});}
function closeAdd(){$("addModal").style.display="none";}
function renderUsage(){
  if(!DATA)return;
  const wk=$("usage-window").value,usage=DATA[wk],all=usage.overall.total||{};
  const group=$("usage-group").value,sort=$("usage-sort").value,since=$("usage-since");
  since.className=usage.storage_error?"msg bad kv":"kv";
  since.textContent=wk==="usage_5h"?"仅当前进程":usage.storage_error?"统计文件读写失败，累计可能不完整":usage.since?"自 "+fmtTime(usage.since)+" 起":"等待首个响应";
  const tile=(l,v,d)=>`<div class="card tile"><span class="kv">${l}</span><b>${v}</b><span class="kv">${d}</span></div>`;
  const reports=`${fmtNum(all.usage_reports||0)} / ${fmtNum(all.responses||0)} 次响应有用量`;
  $("usage-summary").innerHTML=tile("网关总 Token",fmtNum(all.total_tokens),reports)+
    tile("输入 Token",fmtNum(all.input_tokens),"未缓存 "+fmtNum(all.uncached_tokens))+
    tile("输出 Token",fmtNum(all.output_tokens),"推理 "+fmtNum(all.reasoning_tokens))+
    tile("缓存命中率",cachePct(all),"命中输入 "+fmtNum(all.cached_tokens));
  const names={same:"同号续轮",switched:"换号后首轮",other:"无对照",hit:"有命中",miss:"零命中",unknown:"无缓存明细",
    responses:"Responses HTTP",chat:"Chat HTTP",compact:"压缩",ws_full:"WS 全量",ws_delta:"WS 增量",codex:"Codex",siwc:"SIWC"};
  const hints={accounts:"点击账号查看管理详情",overall:"同一会话、同一模型的相邻完成响应",tiers:"请求 → 上游回报 · priority 为 Fast",cache:"按每次响应是否读取缓存分组"};
  $("usage-hint")&&($("usage-hint").textContent=hints[group]||"");
  $("usage-label").textContent=$("usage-group").selectedOptions[0].text;
  const rows=[];
  if(group==="accounts"){
    DATA.accounts.forEach((a,i)=>rows.push([`<span class="link" onclick="switchTab('accounts');selectAccount('${esc(a.id)}')">${esc(a.email||a.id)}</span><div class="mini">${esc(a.id)} · ${names[a.type]}</div>`,usage.accounts[a.id]||{responses:0}]));
    if(usage.overall.removed)rows.push(["已删除账号合计",usage.overall.removed]);
  }else{
    for(const [key,u] of Object.entries(usage[group])){
      if(group==="overall"&&["total","removed"].includes(key))continue;
      const [provider,req,actual]=key.split(":");
      let label=names[key]||key;
      if(group==="models")label=key==="other"?"其他模型":key;
      if(group==="channels")label=(names[provider]||provider)+" · "+(names[req]||req);
      if(group==="tiers")label=(names[provider]||provider)+" · "+(req==="none"?"未指定":req)+" → "+(actual==="none"?"未回报":actual);
      rows.push([esc(label),u]);
    }
  }
  rows.sort((a,b)=>(b[1][sort]??-1)-(a[1][sort]??-1));
  const row=(label,u)=>{
    const bar=Number.isFinite(u.cache_hit_percent)?`<div class="bar"><i style="width:${u.cache_hit_percent}%"></i></div>`:"";
    return `<tr><td>${label}</td><td style="text-align:right"><b>${fmtNum(u.total_tokens)}</b></td><td style="text-align:right">${fmtNum(u.input_tokens)}</td>
      <td style="text-align:right">${fmtNum(u.output_tokens)}</td><td style="text-align:right">${fmtNum(u.reasoning_tokens)}</td>
      <td style="text-align:right">${cachePct(u)}${bar}</td><td style="text-align:right">${fmtNum(u.cached_tokens)}</td>
      <td style="text-align:right">${fmtNum(u.uncached_tokens)}</td><td style="text-align:right">${fmtNum(u.unreported_input_tokens)}</td>
      <td style="text-align:right">${fmtNum(u.cache_hits||0)} / ${fmtNum(u.cache_reports||0)}<div class="mini">${fmtNum(u.usage_reports||0)} / ${fmtNum(u.responses||0)}</div></td></tr>`;
  };
  $("usage-rows").innerHTML=row("网关合计",all)+rows.map(([l,u])=>row(l,u)).join("");
}
for(const id of ["usage-window","usage-group","usage-sort"])$(id).addEventListener("change",renderUsage);
function renderPool(){
  if(!DATA)return;
  const t=Date.now()/1000+OFF,interval=DATA.quota_interval;
  const rows=DATA.accounts.map((a,i)=>{
    const q=a.quota,s=q?.summary,checked=q?.checked_at,expires=checked+2*interval;
    const source=Object.entries(q?.sources||{}).find(([url])=>url.endsWith("/wham/usage"))?.[1];
    const failed=source&&source.status!==200;
    const stale=!(Number.isFinite(checked)&&checked>0&&expires>t);
    const row={a,i,usage:DATA.usage_5h.accounts[a.id],checked,failed,note:failed?"探测失败"+(source.status?" "+source.status:""):!s?(a.type==="codex"&&!checked?"未探测":"未提供"):stale?"快照过期":""};
    if(row.note)return row;
    for(const [w,seconds] of [[s.primary,18000],[s.secondary,604800]]){
      if(!w)continue;const dur=w.window_seconds??seconds,key=dur===18000?"short":dur===604800?"week":null;
      if(!key||!Number.isFinite(w.used_percent)||w.used_percent<0||w.used_percent>100)continue;
      const reset=Number.isFinite(w.reset_at)&&w.reset_at>0?w.reset_at:0;
      if(reset&&reset<=t){row[key]={expired:true};continue;}
      row[key]={used:w.used_percent,reset};
    }
    return row;
  });
  const tile=(label,key)=>{
    const v=rows.map(r=>r[key]?.used).filter(Number.isFinite),n=v.length,avg=n?v.reduce((s,x)=>s+x,0)/n:null;
    return `<div class="card tile"><span class="kv">${label} · 平均已用 / 额度</span><b>${n?pct(avg)+" / 100%":"—"}</b><span class="kv">${n} 个有数据 · ${v.filter(x=>x===100).length} 个已满</span></div>`;
  };
  const known=rows.filter(r=>Number.isFinite(r.short?.used)||Number.isFinite(r.week?.used)).length;
  $("quota-summary").innerHTML=tile("5 小时","short")+tile("7 天","week")+
    `<div class="card tile"><span class="kv">有效额度快照 / 全部账号</span><b>${known} / ${rows.length}</b><span class="kv">${rows.filter(r=>r.failed).length} 个探测失败</span></div>`;
  $("quota-note").textContent=`上游只报告百分比，每个窗口按 100% 展示。均值按有数据的账号等权计算（含冷却和停用），不是共享额度。Codex 每 ${fmtDur(interval)} 探测；SIWC 未提供时显示 —。`;
  const sort=$("pool-sort").value;
  const score=r=>sort==="reset"?(r.reset??Infinity):sort==="uncached"?-(r.usage?.uncached_tokens??-1):(r[sort]?.used??Infinity);
  rows.sort((x,y)=>score(x)-score(y));
  const cell=w=>{
    if(!w)return '<span class="kv">—</span>';
    if(w.expired)return '<span class="kv">已重置 · 待更新</span>';
    const cls=w.used>=90?"hot":w.used>=60?"warn":"";
    return `<div><b>${pct(w.used)} <span class="kv">/ 100%</span></b></div><div class="bar"><i class="${cls}" style="width:${w.used}%"></i></div><div class="mini">${w.reset?fmtReset(w.reset-t):"重置未知"}</div>`;
  };
  $("pool-rows").innerHTML=rows.map(({a,i,usage,short,week,note})=>{
    const s=a.quota?.summary,credits=s?.credits_balance??"—";
    return `<tr data-id="${esc(a.id)}"><td>${esc(a.email||a.id)}<div class="mini">${esc(a.id)} · ${a.type==="codex"?"Codex":"SIWC"}</div></td>
      <td>${cell(short)}</td><td>${cell(week)}</td><td><span class="badge ${statusOf(a,t)[0]}">${statusOf(a,t)[1]}</span></td>
      <td>${esc(note?"—":credits)}</td><td style="text-align:right">${cachePct(usage)}<div class="mini">${fmtNum(usage?.uncached_tokens)}</div></td>
      <td><span class="${note?"msg bad":"kv"}">${esc(note||fmtTime(a.quota?.checked_at))}</span></td></tr>`;
  }).join("")||'<tr><td colspan="7" class="kv">暂无账号</td></tr>';
}
$("pool-sort").addEventListener("change",renderPool);
function render(d){
  DATA=d;
  const t=Date.now()/1000+OFF;
  const codex=d.accounts.filter(a=>a.type==="codex").length;
  const ready=d.accounts.filter(a=>statusOf(a,t)[0]==="ok").length;
  $("meta").textContent="http://127.0.0.1:8318 · Codex 经由该网关调用网页版模型";
  $("servicePill").title=`更新于 ${fmtTime(d.time)} · 待完成授权 ${d.pending_logins}`;
  if(SELECTED&&!d.accounts.some(a=>a.id===SELECTED))SELECTED=null;
  if(!SELECTED){const first=d.accounts.find(a=>statusOf(a,t)[0]==="ok")||d.accounts[0];if(first)SELECTED=first.id;}
  const cur=d.accounts.find(a=>a.id===SELECTED);
  $("curPill").textContent="当前账号："+(cur?(cur.email||cur.id):"自动轮换");
  const online=$("servicePill");online.textContent="服务：在线";online.className="pill on";
  $("overview").innerHTML=`<div class="card tile"><span class="kv">可用账号 / 总数</span><b>${ready} / ${d.accounts.length}</b></div>
    <div class="card tile"><span class="kv">Codex OAuth / SIWC</span><b>${codex} / ${d.accounts.length-codex}</b></div>`;
  renderAccountTable();renderDetail();renderPool();renderUsage();
  $("events").innerHTML=(d.events||[]).map(e=>`<div>${fmtTime(e.ts)} · <b>${esc(e.kind)}</b> · ${esc(e.acct||"")} ${esc(e.email||"")} · ${esc(e.msg||"")}</div>`).join("")||"暂无事件。";
  renderModels();
  renderMonitor();
  tick();
}
function renderModels(){
  if(!DATA)return;
  const q=($("model-search")?.value||"").trim().toLowerCase();
  const freeOnly=$("model-free-only")?.checked;
  let list=(DATA.models||[]).filter(m=>{
    if(freeOnly&&!m.is_free)return false;
    if(q&&!((m.id||"").toLowerCase().includes(q)||(m.display_name||"").toLowerCase().includes(q)))return false;
    return true;
  });
  $("model-count").textContent=`共 ${(DATA.models||[]).length} 个 · 显示 ${list.length} 个`;
  $("modelrows").innerHTML=list.map(m=>{
    const src=m.is_free?'<span class="pill on" style="background:#12331f;color:#4ade80;border-color:#1f5c39">免费</span>':'<span class="pill">SIWC</span>';
    return `<tr><td class="mono">${esc(m.id)}</td><td>${src}</td><td>${esc(m.display_name||m.description||"—")}</td>
    <td>${fmtNum(m.context_window)}</td>
    <td>${esc((m.supported_reasoning_levels||[]).map(x=>x.effort).join(" / ")||"—")}</td>
    <td><button class="ghost" onclick="copyModel('${esc(m.id)}')">复制</button></td></tr>`;
  }).join("")||'<tr><td colspan="6" class="kv">没有匹配的模型。</td></tr>';
}
function copyModel(id){
  const done=()=>msg("已复制模型 ID："+id,true);
  if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(id).then(done).catch(()=>fallbackCopy(id,done));}
  else fallbackCopy(id,done);
}
function fallbackCopy(id,done){const t=document.createElement("textarea");t.value=id;document.body.appendChild(t);t.select();try{document.execCommand("copy");done();}catch(e){msg("复制失败，请手动复制",false);}document.body.removeChild(t);}
const MON_CLS={ok:"ok",quota_low:"cool",quota_exhausted:"err",unavailable:"err",timeout:"err",error:"err",untested:"off",probing:"siwc"};
function monQuotaCell(m){
  if(m.is_free)return '<span class="kv">免费 · 不占账号额度</span>';
  const q=m.quota_used_percent;
  if(Number.isFinite(q)){
    const cls=q>=90?"rate low":q>=60?"rate mid":"rate";
    return `<span class="${cls}">已用 ${pct(q)}</span>`+(m.quota_reset_at?`<div class="mini">${fmtReset(m.quota_reset_at-(Date.now()/1000+OFF))}</div>`:"");
  }
  return '<span class="kv">— 未提供额度</span>';
}
function renderMonitor(){
  if(!DATA)return;
  const mon=DATA.monitor;if(!mon)return;
  const s=mon.summary||{};
  $("monitor-meta").textContent=`更新于 ${fmtTime(mon.time)} · 每 ${fmtDur(mon.probe_interval)} 自动探测免费模型`+(mon.probing?.length?` · 检测中 ${mon.probing.length}`:"");
  $("monitor-summary").innerHTML=
    `<div class="card tile"><span class="kv">可用模型 / 总数</span><b>${fmtNum(s.usable)} / ${fmtNum(s.total)}</b><span class="kv">可用 ${fmtNum(s.ok)} · 额度紧张 ${fmtNum(s.quota_low)}</span></div>`+
    `<div class="card tile"><span class="kv">额度不足</span><b>${fmtNum(s.quota_exhausted)}</b><span class="kv">额度/限流冷却或已用满</span></div>`+
    `<div class="card tile"><span class="kv">不可用 / 超时 / 失败</span><b>${fmtNum(s.failed)}</b><span class="kv">账号不可用或最近调用失败</span></div>`+
    `<div class="card tile"><span class="kv">未检测 / 检测中</span><b>${fmtNum((s.untested||0)+(s.probing||0))}</b><span class="kv">免费模型尚无结果</span></div>`;
  const f=$("monitor-filter").value,q=($("monitor-search").value||"").trim().toLowerCase(),freeOnly=$("monitor-free-only").checked;
  const list=(mon.models||[]).filter(m=>{
    if(freeOnly&&!m.is_free)return false;
    if(q&&!((m.id||"").toLowerCase().includes(q)||(m.display_name||"").toLowerCase().includes(q)))return false;
    if(f==="usable")return m.status==="ok"||m.status==="quota_low";
    if(f==="failed")return m.status==="unavailable"||m.status==="timeout"||m.status==="error";
    if(f==="untested")return m.status==="untested"||m.status==="probing";
    if(f)return m.status===f;
    return true;
  });
  const pri={quota_exhausted:0,error:1,timeout:2,unavailable:3,quota_low:4,probing:5,untested:6,ok:7};
  list.sort((a,b)=>((pri[a.status]??9)-(pri[b.status]??9))||String(a.id).localeCompare(String(b.id)));
  $("monitor-rows").innerHTML=list.map(m=>{
    const cls=MON_CLS[m.status]||"off",label=m.status_label||m.status||"—";
    const src=m.is_free?'<span class="pill on" style="background:#12331f;color:#4ade80;border-color:#1f5c39">免费</span>':'<span class="pill">'+esc(m.owned_by==="codex"?"Codex":"SIWC")+'</span>';
    const acct=m.is_free?'<span class="kv">—</span>':`<b>${fmtNum(m.accounts_usable)}</b><span class="kv"> / ${fmtNum(m.accounts_total)}</span>`;
    const lastOk=m.last_ok_at?fmtTime(m.last_ok_at)+(Number.isFinite(m.last_duration)?`<div class="mini">${m.last_duration}s</div>`:""):'<span class="kv">—</span>';
    const lastFail=m.last_fail_at?fmtTime(m.last_fail_at):'<span class="kv">—</span>';
    const err=m.last_error?`<div class="mini errcell" title="${esc(m.last_error)}">${esc(m.last_error)}</div>`:"";
    const act=m.is_free?`<button class="ghost" onclick="probeFreeModels('${esc(m.id)}')">检测</button>`:'<span class="kv">—</span>';
    return `<tr><td class="mono">${esc(m.id)}</td><td>${src}</td>
      <td><span class="badge ${cls}">${esc(label)}</span></td>
      <td>${acct}</td><td>${monQuotaCell(m)}</td><td>${lastOk}</td>
      <td>${lastFail}${err}</td><td style="max-width:360px;white-space:normal"><span class="kv">${esc(m.status_detail||"—")}</span></td>
      <td>${act}</td></tr>`;
  }).join("")||'<tr><td colspan="9" class="kv">没有匹配的模型。</td></tr>';
}
async function probeFreeModels(model){
  try{
    const r=await api("/admin/monitor/probe","POST",model?{model}:{});
    msg(r.started?.length?("已开始检测："+r.started.join("、")):"没有可检测的模型（可能正在检测中）",!!r.started?.length);
    load();
  }catch(e){msg(e.message,false);}
}
function tick(){
  if(!DATA)return;
  const t=Date.now()/1000+OFF;
  renderAccountTable();
}
function setLoginType(){
  const codex=$("acct-type").value==="codex",host=codex?"localhost":"127.0.0.1";
  $("loginhint").textContent=`在本机浏览器完成授权后，复制跳到 ${host}:1455 的完整地址；回调页打不开也可以复制。`;
  $("cburl").placeholder=`粘贴完整回调 URL：http://${host}:1455/auth/callback?code=…&state=…`+(codex?"":"&client_id=oaiapp_…");
  $("cburl").value="";$("aurl").value="";$("open-auth").removeAttribute("href");$("authurl").style.display="none";
  msg("",true,"loginmsg");
}
async function loginNew(){
  const type=$("acct-type").value,key=KEY,btn=$("login-new");btn.disabled=true;
  try{const r=await api("/login/new?type="+type);if($("acct-type").value!==type||KEY!==key)return;
    $("aurl").value=r.authorize_url;$("open-auth").href=r.authorize_url;$("authurl").style.display="block";
    msg("授权链接已生成（15 分钟内有效）",true,"loginmsg");load();
  }catch(e){msg(e.message,false,"loginmsg");}finally{btn.disabled=false;}
}
async function copyUrl(){
  const t=$("aurl");t.select();
  try{if(navigator.clipboard){await navigator.clipboard.writeText(t.value);msg("已复制",true,"loginmsg");return;}}catch{}
  const ok=document.execCommand("copy");msg(ok?"已复制":"请手动复制已选中的链接",ok,"loginmsg");
}
async function loginSubmit(){
  const u=$("cburl").value.trim(),btn=$("login-submit");
  if(!u){msg("请粘贴回调 URL",false,"loginmsg");return;}
  btn.disabled=true;
  try{const r=await api("/login/submit","POST",{callback_url:u});setLoginType();
    msg("✓ 入库成功："+r.account.id+"（"+(r.account.email||"邮箱未提供")+"）",true,"loginmsg");load();
  }catch(e){msg(e.message,false,"loginmsg");}finally{btn.disabled=false;}
}
setInterval(()=>{if(DATA)renderAccountTable();},1000);
setInterval(()=>{if($("auto").checked&&KEY)load();},10000);
setLoginType();load();
</script>
</body>
</html>

"""


# ---------------------------------------------------------------- HTTP handler

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 600

    def log_message(self, fmt, *args):
        log.debug("%s %s", self.address_string(), fmt % args)

    def _send(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _send_err(self, e):
        self._send(e.code, {"error": {"message": e.message, "type": e.etype, "code": e.code}})

    def sse_write(self, obj):
        self.wfile.write(("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode())
        self.wfile.flush()

    def _auth(self):
        key = STATE["api_key"].encode()
        h = (self.headers.get("Authorization") or "").encode()
        ok = secrets.compare_digest(h, b"Bearer " + key)
        if not ok:
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            k = (q.get("key") or [""])[0].encode()
            ok = bool(k) and secrets.compare_digest(k, key)
        if ok:
            return True
        self._send(401, {"error": {"message": "invalid or missing API key",
                                   "type": "invalid_request_error"}})
        return False

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        path = url.path
        if path == "/v1/responses" and self.headers.get("Upgrade", "").lower() == "websocket":
            self.close_connection = True
            if WS is None:
                return self._send(404, {"error": {"message": "WebSocket not enabled"}})
            return WS.handle_upgrade(self, sys.modules[__name__])
        if path == "/health":
            return self._send(200, {"ok": True, "service": "siwc-gateway"})
        if path == "/":
            data = ADMIN_HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if not self._auth():
            return
        try:
            if path == "/v1/models":
                self.handle_models()
            elif path == "/v1/capabilities":
                q = urllib.parse.parse_qs(url.query, keep_blank_values=True)
                self._send(200, capabilities(q.get("model", ["gpt-6.3-astra"])[0]))
            elif path == "/login/new":
                q = urllib.parse.parse_qs(url.query, keep_blank_values=True)
                self._send(200, login_new(q.get("type", ["siwc"])[0]))
            elif path == "/status":
                self._send(200, status_obj())
            elif path == "/admin/status":
                self._send(200, admin_status())
            else:
                self._send(404, {"error": {"message": "not found", "type": "invalid_request_error"}})
        except ApiError as e:
            self._send_err(e)
        except Exception as e:
            log.exception("internal error on GET %s", path)
            self._send(500, {"error": {"message": f"internal error: {e}", "type": "server_error"}})

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if not self._auth():
            return
        try:
            ln = int(self.headers.get("Content-Length") or 0)
            if ln < 0:
                raise ApiError(400, "invalid Content-Length")
            inference = path in ("/v1/responses", "/v1/chat/completions", "/v1/responses/compact")
            limit = MAX_REQUEST_MIB if inference else 20
            if limit and ln > limit * 1024 * 1024:
                log.warning("POST %s -> local 413: %d bytes (limit %d MiB)", path, ln, limit)
                raise ApiError(413, f"gateway body too large: {ln} bytes exceeds {limit} MiB")
            # Don't retain the raw upload alongside the parsed body for the entire stream.
            body = json.loads(self.rfile.read(ln)) if ln else {}
            if not isinstance(body, dict):
                raise ApiError(400, "JSON object expected")
        except ApiError as e:
            self.close_connection = True  # A rejected body may still be unread.
            return self._send_err(e)
        except ValueError:
            self.close_connection = True
            return self._send(400, {"error": {"message": "invalid JSON",
                                              "type": "invalid_request_error"}})
        t0 = now()
        try:
            if self.headers.get("X-SIWC-Single-Attempt") is not None and (path != "/v1/responses" or body.get("stream")):
                raise ApiError(400, "single-attempt probes require non-streaming Responses")
            if path == "/v1/chat/completions":
                self.handle_chat(body)
            elif path == "/v1/responses":
                self.handle_responses(body)
            elif path == "/v1/responses/compact":
                self.handle_compact(body)
            elif path == "/login/submit":
                self._send(200, login_submit(body.get("callback_url", ""), body.get("replace_id")))
            elif path == "/accounts/import":
                self._send(200, import_account(body))
            elif path == "/accounts/refresh":
                a = find_account(body.get("id"))
                ok = refresh_account(a, force=True)
                self._send(200, {"ok": ok, "account": acct_summary(a)})
            elif path == "/accounts/remove":
                remove_account(body.get("id"))
                self._send(200, {"ok": True})
            elif path == "/accounts/toggle":
                a = find_account(body.get("id"))
                enabled = bool(body.get("enabled"))
                with LOCK:
                    a["status"] = "ok" if enabled else "disabled"
                    if enabled:
                        a["cooldown_until"] = 0
                    save_state()
                log.info("account %s %s via API", a["id"],
                         "enabled" if enabled else "disabled")
                self._send(200, {"ok": True, "account": acct_summary(a)})
            elif path == "/accounts/switch":
                aid = body.get("id")
                if aid is not None:
                    find_account(aid)  # validate existence
                with LOCK:
                    STATE["preferred_account"] = aid
                    if aid:
                        # Drop session bindings so the pin takes effect on next turn.
                        ROUTES.bindings.clear()
                    save_state()
                log.info("preferred account set to %s", aid or "auto")
                self._send(200, {"ok": True, "preferred_account": aid})
            elif path == "/accounts/relogin":
                a = find_account(body.get("id"))
                enqueue_relogin(a, "manual", force=True)
                self._send(200, {"ok": True, "status": a["status"]})
            elif path == "/admin/quota":
                a = find_account(body.get("id"))
                q = probe_quota(a)
                fetch_models(a, force=True)  # also captures any rate-limit headers
                self._send(200, {"ok": True, "quota": q,
                                 "rate_limits": a.get("rate_limits")})
            elif path == "/admin/monitor/probe":
                model = body.get("model")
                if model is not None and (not isinstance(model, str) or not is_opencode_model(model)):
                    raise ApiError(400, "only opencode/* free models can be probed")
                if model:
                    targets = [model]
                else:
                    with LOCK:
                        accts = list(STATE["accounts"])
                    targets = [m.get("id") for m in all_model_catalog(accts)
                               if is_opencode_model(m.get("id"))]
                started = start_monitor_probes(targets)
                self._send(200, {"ok": True, "started": started,
                                 "probing": sorted(MONITOR_PROBING)})
            else:
                self._send(404, {"error": {"message": "not found", "type": "invalid_request_error"}})
        except ApiError as e:
            log.warning("POST %s -> %s %s", path, e.code, e.message[:200])
            self._send_err(e)
        except Exception as e:
            log.exception("internal error on POST %s", path)
            self._send(500, {"error": {"message": f"internal error: {e}", "type": "server_error"}})
        log.debug("POST %s done in %.1fs", path, now() - t0)

    def handle_models(self):
        with LOCK:
            accts = list(STATE["accounts"])
        for a in accts:
            if a.get("status") == "disabled":
                continue
            if not a.get("models") or now() - a.get("models_fetched_at", 0) > MODEL_CACHE_TTL:
                fetch_models(a)
        data = all_model_catalog(accts)
        self._send(200, {"object": "list", "data": data})

    def handle_chat(self, body):
        model = body.get("model")
        if not model:
            raise ApiError(400, "'model' is required")
        if is_opencode_model(model):
            msgs = body.get("messages")
            if not isinstance(msgs, list) or not msgs:
                raise ApiError(400, "'messages' must be a non-empty list")
            t0 = now()
            if body.get("stream"):
                try:
                    stream_opencode_chat(self, model, msgs,
                                         bool((body.get("stream_options") or {}).get("include_usage")))
                except (ConnectionError, TimeoutError):
                    return
                log.info("opencode chat model=%s stream=1 dur=%.1fs", model, now() - t0)
            else:
                result = aggregate_opencode_chat(model, msgs)
                self._send(200, result)
                log.info("opencode chat model=%s stream=0 dur=%.1fs", model, now() - t0)
            return
        if not model_allowed(model):
            raise ApiError(404, f"model '{model}' is not available", "invalid_request_error")
        messages = body.get("messages")
        if not isinstance(messages, list) or not messages:
            raise ApiError(400, "'messages' must be a non-empty list")
        payload = {"model": model, "input": messages_to_items(messages),
                   "store": False, "stream": True}
        if text := chat_text_options(body):
            payload["text"] = text
        if body.get("service_tier") is not None:
            tier = body["service_tier"]
            if tier not in ("auto", "default", "flex", "scale", "priority", "fast"):
                raise ApiError(400, "invalid service_tier")
            payload["service_tier"] = tier
        if body.get("reasoning_effort"):
            payload["reasoning"] = {"effort": body["reasoning_effort"]}
        elif isinstance(body.get("reasoning"), dict):
            payload["reasoning"] = body["reasoning"]
        if body.get("tools"):
            payload["tools"] = convert_tools(body["tools"])
        if body.get("tool_choice") is not None:
            payload["tool_choice"] = convert_tool_choice(body["tool_choice"])
        if body.get("parallel_tool_calls") is not None:
            payload["parallel_tool_calls"] = body["parallel_tool_calls"]
        mt = body.get("max_completion_tokens") or body.get("max_tokens")
        if mt:
            payload["max_output_tokens"] = mt
        for k in ("temperature", "top_p", "prompt_cache_key", "prompt_cache_retention", "prompt_cache_options"):
            if body.get(k) is not None:
                payload[k] = body[k]
        session = session_route(body, self.headers)
        a, resp = open_upstream_monitored(payload, session)
        t0 = now()
        if body.get("stream"):
            try:
                stream_chat(self, model, resp,
                            bool((body.get("stream_options") or {}).get("include_usage")), a, session,
                            tier=payload.get("service_tier"))
            except (ConnectionError, TimeoutError):
                return
            finally:
                resp.close()  # Also covers failures while writing the initial headers/chunk.
            log.info("chat model=%s acct=%s stream=1 dur=%.1fs", model, a["id"], now() - t0)
        else:
            structured = payload.get("text", {}).get("format", {}).get("type") in ("json_schema", "json_object")
            result = aggregate_chat(model, resp, require_terminal=structured, acct=a, session=session,
                                    tier=payload.get("service_tier"))
            self._send(200, result)
            log.info("chat model=%s acct=%s stream=0 dur=%.1fs finish=%s",
                     model, a["id"], now() - t0, result["choices"][0]["finish_reason"])

    def handle_compact(self, body):
        if not isinstance(body.get("model"), str) or not body["model"].strip():
            raise ApiError(400, "'model' is required")
        if not model_allowed(body["model"]):
            raise ApiError(404, f"model '{body['model']}' is not available", "invalid_request_error")
        if not isinstance(body.get("input"), (str, list)):
            raise ApiError(400, "'input' must be a string or array")
        if body.get("stream", False) is not False:
            raise ApiError(400, "compaction does not support streaming")
        session = session_route(body, self.headers)
        a, resp = open_upstream_monitored(body, session, compact=True)
        try:
            result = json.load(resp)
        except (ValueError, OSError, IncompleteRead, RecursionError):
            result = None
        finally:
            resp.close()
        if (not isinstance(result, dict) or result.get("error") is not None
                or result.get("status", "completed") != "completed"
                or not isinstance(result.get("output"), list) or not result["output"]
                or result.get("object") != "response.compaction"
                or not all(isinstance(item, dict) and isinstance(item.get("type"), str) and item["type"]
                           for item in result["output"])
                or not any(item["type"] == "compaction" and isinstance(item.get("encrypted_content"), str)
                           and item["encrypted_content"] for item in result["output"])):
            error = result.get("error") if isinstance(result, dict) else None
            cooldown = quota_cooldown(str(error)) if error else 0
            msg = "upstream compaction failed or returned invalid JSON"
            note_failure(a, cooldown, msg, session)
            raise ApiError(502, msg, "upstream_error")
        # The output may contain opaque encrypted items needed verbatim on the next turn.
        note_success(a, session, body["model"], "compact", result, body.get("service_tier"))
        self._send(200, result)

    def handle_responses(self, body):
        payload = dict(body)
        inp = payload.get("input")
        if isinstance(inp, str):
            payload["input"] = [{"role": "user", "content": inp}]
        elif inp is None:
            raise ApiError(400, "'input' is required")
        payload["store"] = False
        payload["stream"] = True
        client_stream = bool(body.get("stream"))
        model = payload.get("model")
        if not isinstance(model, str) or not model:
            raise ApiError(400, "'model' is required")
        if not model_allowed(model):
            raise ApiError(404, f"model '{model}' is not available", "invalid_request_error")
        session = session_route(body, self.headers)
        a, resp = open_upstream_monitored(payload, session)
        t0 = now()
        completed = err_msg = None
        try:
            if client_stream:
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.end_headers()
            for ev in sse_events(resp, self.wfile if client_stream else None):
                if completed is not None or err_msg is not None:
                    continue
                t = ev.get("type")
                if t in ("response.completed", "response.incomplete"):
                    completed = ev.get("response", {})
                elif t in ("response.failed", "error"):
                    if session and session.single_attempt:
                        err_msg = "single upstream attempt failed"
                    else:
                        err_msg = note_stream_failure(a, session, ev)
        except (ConnectionError, TimeoutError):
            if not client_stream:
                raise
            # We may already have received usage before forwarding the final SSE frame.
            if completed is None:
                return  # Client cancelled before a result; the account is not at fault.
        finally:
            resp.close()
        if completed is None:
            if err_msg is None:
                err_msg = "upstream ended without response.completed"
                note_failure(a, session=session)
            if not client_stream:
                raise ApiError(502, err_msg, "upstream_error")
        else:
            note_success(a, session, model, "responses", completed, payload.get("service_tier"))
            if not client_stream:
                self._send(200, completed)
        log.info("responses model=%s acct=%s stream=%s dur=%.1fs", model, a["id"],
                 "pipe" if client_stream else "0", now() - t0)


def status_obj():
    with LOCK:
        loads = ROUTES.loads()
        return {"service": "siwc-gateway", "bind": f"{BIND_HOST}:{PORT}", "time": now(),
                "accounts": [acct_summary(a, loads) for a in STATE["accounts"]],
                "pending_logins": len(STATE.get("pending_logins", {}))}


def account_catalog(a, accts):
    cached = a.get("models") or []
    if cached or a["type"] != "codex":
        return cached, "upstream" if cached else None
    # Codex may return HTTP 200 with an empty catalog. Never overwrite a usable cache.
    shared = {}
    for other in accts:
        if other["type"] == "siwc" and other.get("status") != "disabled":
            for m in other.get("models", []):
                slug = model_slug(m)
                if slug:
                    shared.setdefault(slug, m)
    return (list(shared.values()), "siwc") if shared else (CODEX_FALLBACK_MODELS, "fallback")


def capabilities(model):
    """Cache evidence only: neither a live probe nor a promise of account access."""
    if not model_slug({"id": model}) or not model.strip():
        raise ApiError(400, "invalid model")
    routes = {}
    with LOCK:
        accts = [a for a in STATE["accounts"] if a.get("status") != "disabled"]
        for kind in ACCOUNT_TYPES:
            route = {"listed": False, "source": None, "metadata": {}}
            routes[kind] = route
            for a in accts:
                if a["type"] != kind:
                    continue
                models, source = account_catalog(a, accts)
                match = next((m for m in models if model_slug(m) == model), None)
                if match is not None:
                    if source == "upstream":
                        route.update(listed=True, source=source, metadata=model_metadata(match))
                        break
                    # A borrowed listing is not evidence of support on this route.
                    route["source"] = "siwc_fallback" if source == "siwc" else source
    return {"object": "siwc.capabilities", "version": 1, "model": model, "routes": routes,
            "features": {"route_selection": True, "compact": True, "single_attempt": True,
                         "websocket_delta": WS is not None,
                         "websocket_resume": hasattr(WS, "Recovery")}}


def aggregate_catalog(accts):
    """Dedup cached model catalogs, preferring real upstream metadata over fallback."""
    data, seen = [], set()
    for a in sorted(accts, key=lambda a: (not a.get("models"), a["type"] != "codex")):
        if a.get("status") == "disabled":
            continue
        models, _ = account_catalog(a, accts)
        for m in models:
            slug = model_slug(m)
            if not slug or slug in seen or not model_allowed(slug):
                continue
            seen.add(slug)
            entry = {"id": slug, "object": "model",
                     "created": int(a.get("models_fetched_at") or now()),
                     "owned_by": "siwc"}
            entry.update(model_metadata(m))
            data.append(entry)
    data.sort(key=lambda x: x["id"])
    return data


def opencode_model_catalog(force=False):
    """Dynamically list free models from `opencode models`, cached. Returns catalog entries."""
    with LOCK:
        at = _OPENCODE_CATALOG["at"]
        if not force and at and now() - at < OPENCODE_CATALOG_TTL and _OPENCODE_CATALOG["models"]:
            return list(_OPENCODE_CATALOG["models"])
    try:
        cp = subprocess.run([OPENCODE_BIN, "models"], capture_output=True, text=True,
                            timeout=30, cwd=OPENCODE_DIR)
        slugs = [ln.strip() for ln in cp.stdout.splitlines()
                 if ln.strip().startswith(OPENCODE_MODEL_PREFIX)]
    except Exception as e:
        log.warning("opencode models list failed: %s", e)
        slugs = []
    if not slugs:
        with LOCK:
            cached = list(_OPENCODE_CATALOG["models"])
        return cached
    entries = []
    for sid in sorted(set(slugs)):
        slug = sid[len(OPENCODE_MODEL_PREFIX):]
        entries.append({"id": sid, "object": "model", "owned_by": "opencode",
                        "display_name": slug, "description": "免费 · 本地 opencode CLI",
                        "is_free": True})
    with LOCK:
        _OPENCODE_CATALOG["at"] = now()
        _OPENCODE_CATALOG["models"] = entries
    return list(entries)


def all_model_catalog(accts, force_opencode=False):
    """Union of SIWC account models and dynamic opencode free models."""
    data = aggregate_catalog(accts)
    for m in data:
        m["owned_by"] = "siwc"
        m["is_free"] = False
    known = {m.get("id") for m in data}
    for m in opencode_model_catalog(force=force_opencode):
        if m["id"] not in known:
            data.append(m)
    return data


def _monitor_quota_windows(a, stamp):
    quota = a.get("quota") if isinstance(a.get("quota"), dict) else {}
    summary = quota.get("summary") if isinstance(quota.get("summary"), dict) else None
    if not summary:
        return []
    checked = reset_time(quota.get("checked_at"))
    if checked and checked + 2 * QUOTA_EVERY < stamp:
        return []
    windows = []
    for name, label in (("primary", "5h"), ("secondary", "7d")):
        w = summary.get(name)
        if not isinstance(w, dict):
            continue
        pct = w.get("used_percent")
        if type(pct) not in (int, float) or not 0 <= pct <= 100:
            continue
        reset = reset_time(w.get("reset_at") or w.get("resets_at"))
        if reset and reset <= stamp:
            continue
        windows.append({"window": label, "used_percent": round(float(pct), 1), "reset_at": reset or 0})
    return windows


def _monitor_account_state(a, model, stamp):
    if a.get("status") == "disabled":
        return "unavailable", "账号已停用", []
    if a.get("status") == "relogin":
        return "unavailable", "待重新登录", []
    windows = _monitor_quota_windows(a, stamp)
    err = str(a.get("last_error") or "")
    cool = a.get("cooldown_until", 0) - stamp
    if cool > 0:
        secs = int(cool + 0.999)
        if _quota_error_text(err):
            return "quota_exhausted", f"额度不足/限流，冷却 {secs}s" + (f"（{err[:100]}）" if err else ""), windows
        return "unavailable", f"冷却 {secs}s" + (f"（{err[:100]}）" if err else ""), windows
    if a.get("expires_at", 0) <= stamp:
        return "unavailable", "Token 已过期", windows
    quota = a.get("quota") if isinstance(a.get("quota"), dict) else {}
    summary = quota.get("summary") if isinstance(quota.get("summary"), dict) else None
    if isinstance(summary, dict):
        for item in summary.get("models") or []:
            if isinstance(item, dict) and item.get("id") == model and item.get("available") is False:
                until = reset_time(item.get("available_at"))
                tail = " 至 " + datetime.fromtimestamp(until).strftime("%m-%d %H:%M") if until else ""
                return "quota_exhausted", "该模型额度/权限不可用" + tail, windows
        if summary.get("limit_reached") is True or summary.get("allowed") is False:
            return "quota_exhausted", "上游标记额度已用尽", windows
    if windows:
        peak = max(w["used_percent"] for w in windows)
        if peak >= 100:
            return "quota_exhausted", f"额度已用满（{peak:.0f}%）", windows
        if peak >= 90:
            return "quota_low", f"额度紧张（已用 {peak:.0f}%）", windows
    return "ok", "", windows


MODEL_MONITOR_LABELS = {
    "ok": "可用", "quota_low": "额度紧张", "quota_exhausted": "额度不足",
    "unavailable": "不可用", "timeout": "超时", "error": "失败",
    "untested": "未检测", "probing": "检测中",
}


def model_monitor(accts=None):
    """Live model availability: account quota/cooldowns + recent call outcomes."""
    stamp = now()
    with LOCK:
        accts = list(STATE["accounts"]) if accts is None else list(accts)
        catalog = all_model_catalog(accts)
        health = {k: dict(v) for k, v in MODEL_HEALTH.items() if isinstance(v, dict)}
        probing = set(MONITOR_PROBING)
    entries = []
    for m in catalog:
        mid = str(m.get("id") or "")
        item = dict(m)
        h = health.get(mid) or {}
        if m.get("is_free") or is_opencode_model(mid):
            if mid in probing:
                status, detail = "probing", "正在执行探测…"
            elif not h.get("last_ok_at") and not h.get("last_fail_at"):
                status, detail = "untested", "尚未检测；点击检测或等待后台探测"
            elif (h.get("last_ok_at") or 0) >= (h.get("last_fail_at") or 0):
                status, detail = "ok", "最近调用成功"
            elif h.get("last_failure_kind") == "timeout":
                status, detail = "timeout", h.get("last_error") or "调用超时"
            else:
                status, detail = "error", h.get("last_error") or "最近调用失败"
            offers, usable_offers = [], []
            percent, reset_at = None, 0
            source = "opencode"
        else:
            offers = []
            with LOCK:
                for a in accts:
                    models, _ = account_catalog(a, accts)
                    if any(model_slug(x) == mid for x in models):
                        st, why, windows = _monitor_account_state(a, mid, stamp)
                        offers.append({"id": a["id"], "type": a["type"], "state": st,
                                       "detail": why, "quota": windows})
            ok_offers = [o for o in offers if o["state"] == "ok"]
            low_offers = [o for o in offers if o["state"] == "quota_low"]
            exh_offers = [o for o in offers if o["state"] == "quota_exhausted"]
            usable_offers = ok_offers + low_offers
            if ok_offers:
                status = "ok"
            elif low_offers:
                status = "quota_low"
            elif exh_offers:
                status = "quota_exhausted"
            else:
                status = "unavailable"
            parts = []
            for o in offers:
                if o["state"] == "ok":
                    parts.append(f"{o['id']} 可用")
                else:
                    parts.append(f"{o['id']} {o['detail'] or MODEL_MONITOR_LABELS.get(o['state'], o['state'])}")
            detail = "；".join(parts) if parts else "当前没有账号提供该模型"
            percent, reset_at = None, 0
            candidates = []
            for o in (usable_offers or offers):
                if o["quota"]:
                    worst = max(o["quota"], key=lambda w: w["used_percent"])
                    candidates.append((worst["used_percent"], worst.get("reset_at") or 0))
            if candidates:
                percent, reset_at = min(candidates, key=lambda x: x[0])
            source = "siwc"
        item.update({
            "source": source, "status": status,
            "status_label": MODEL_MONITOR_LABELS.get(status, status),
            "status_detail": detail[:400],
            "accounts_total": len(offers), "accounts_usable": len(usable_offers),
            "account_states": offers,
            "quota_used_percent": percent, "quota_reset_at": reset_at,
            "last_ok_at": float(h.get("last_ok_at") or 0),
            "last_fail_at": float(h.get("last_fail_at") or 0),
            "last_error": str(h.get("last_error") or "")[:300],
            "last_checked_at": float(h.get("last_checked_at") or 0),
            "last_duration": h.get("last_duration"),
            "last_source": h.get("last_source"),
            "consecutive_failures": int(h.get("consecutive_failures") or 0),
            "ok_count": int(h.get("ok_count") or 0),
            "fail_count": int(h.get("fail_count") or 0),
        })
        entries.append(item)
    counts = Counter(e["status"] for e in entries)
    summary = {
        "total": len(entries), "ok": counts["ok"], "quota_low": counts["quota_low"],
        "quota_exhausted": counts["quota_exhausted"], "unavailable": counts["unavailable"],
        "timeout": counts["timeout"], "error": counts["error"],
        "untested": counts["untested"], "probing": counts["probing"],
    }
    summary["usable"] = summary["ok"] + summary["quota_low"]
    summary["failed"] = summary["unavailable"] + summary["timeout"] + summary["error"]
    return {"time": stamp, "probe_interval": MONITOR_INTERVAL,
            "probe_timeout": MONITOR_PROBE_TIMEOUT, "probe_enabled": MONITOR_PROBE_ENABLED,
            "probing": sorted(probing), "summary": summary, "models": entries}


def start_monitor_probes(models):
    """Start one background worker that probes opencode models sequentially."""
    with LOCK:
        started = []
        for mid in models or []:
            if not is_opencode_model(mid) or mid in MONITOR_PROBING:
                continue
            MONITOR_PROBING.add(mid)
            started.append(mid)
    if not started:
        return []
    def worker():
        for mid in started:
            t0 = now()
            try:
                aggregate_opencode_chat(mid, [{"role": "user", "content": "只回复：OK"}],
                                        timeout=MONITOR_PROBE_TIMEOUT, source="probe")
            except ApiError:
                pass
            except Exception as e:
                log.warning("monitor probe error %s: %s", mid, e)
                note_model_result(mid, False, f"probe error: {type(e).__name__}: {e}",
                                  duration=now() - t0, source="probe")
            finally:
                with LOCK:
                    MONITOR_PROBING.discard(mid)
    threading.Thread(target=worker, daemon=True, name="model-monitor-probe").start()
    return started


def model_monitor_loop():
    if not MONITOR_PROBE_ENABLED:
        return
    time.sleep(10)
    while True:
        try:
            with LOCK:
                accts = list(STATE["accounts"])
            catalog = all_model_catalog(accts)
            stamp = now()
            due = []
            with LOCK:
                for m in catalog:
                    mid = m.get("id")
                    if not is_opencode_model(mid) or mid in MONITOR_PROBING:
                        continue
                    h = MODEL_HEALTH.get(mid) or {}
                    last = h.get("last_checked_at") or max(h.get("last_ok_at") or 0,
                                                           h.get("last_fail_at") or 0)
                    if last and stamp - last < MONITOR_INTERVAL:
                        continue
                    due.append(mid)
            if due:
                start_monitor_probes(due)
        except Exception:
            log.exception("model monitor loop error")
        time.sleep(min(60, max(5, MONITOR_INTERVAL // 4)))


def admin_status():
    with LOCK:
        loads = ROUTES.loads()
        accts = list(STATE["accounts"])
        return {
            "service": "siwc-gateway", "bind": f"{BIND_HOST}:{PORT}",
            "proxy": f"{PROXY_HOST}:{PROXY_PORT}", "time": now(),
            "pending_logins": len(STATE.get("pending_logins", {})),
            "preferred_account": STATE.get("preferred_account"),
            "quota_interval": QUOTA_EVERY,
            "usage_5h": ROUTES.usage.snapshot(),
            "usage_total": ROUTES.usage.snapshot(cumulative=True),
            "accounts": [dict(acct_summary(a, loads),
                              client_id=a.get("client_id"),
                              models_fetched_at=a.get("models_fetched_at", 0),
                              rate_limits=a.get("rate_limits"),
                              quota=a.get("quota")) for a in accts],
            "events": list(reversed(STATE.get("events", [])[-20:])),
            "models": all_model_catalog(accts),
            "monitor": model_monitor(accts),
        }


# ---------------------------------------------------------------- background refresh

def refresh_loop():
    while True:
        try:
            with LOCK:
                accts = list(STATE["accounts"])
            for a in accts:
                if a.get("status") == "disabled":
                    continue
                if a.get("expires_at", 0) - now() < REFRESH_MARGIN:
                    refresh_account(a)
            with LOCK:
                pend = STATE.get("pending_logins", {})
                expired = [s for s, v in pend.items() if now() - v.get("created_at", 0) > LOGIN_TTL]
                for s in expired:
                    pend.pop(s, None)
                if expired:
                    save_state()
        except Exception:
            log.exception("refresh loop error")
        time.sleep(REFRESH_CHECK_EVERY)


# ---------------------------------------------------------------- relogin / quota workers

def find_relogin_secrets(email):
    if not email:
        return None
    for path in RELOGIN_FILES.split(":"):
        try:
            with open(os.path.expanduser(path.strip()), encoding="utf-8") as f:
                for line in f:
                    p = [x.strip() for x in line.strip().split("----")]
                    if len(p) >= 3 and p[0] == email:
                        return (p[0], p[1], p[2], p[3] if len(p) > 3 else None)
        except OSError:
            continue
    return None


def run_relogin_browser(a, secrets):
    """Drive siwc_add_accounts.py (docker if available, else host Playwright); return callback URL or None."""
    work = os.path.expanduser(RELOGIN_WORKDIR)
    script = os.path.join(work, "siwc_add_accounts.py")
    if not os.path.exists(script):
        log.warning("relogin: script missing in %s", work)
        return None
    name = f".relogin-{uuid.uuid4().hex}.txt"
    tmp = os.path.join(work, name)
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write("----".join(x for x in secrets if x) + "\n")
        os.chmod(tmp, 0o600)
        if shutil.which("docker"):
            pylibs = os.path.expanduser(
                f"~/.local/lib/python{sys.version_info.major}.{sys.version_info.minor}/site-packages")
            argv = ["docker", "run", "--rm", "--network", "host",
                    "-v", f"{pylibs}:/pylibs:ro", "-v", f"{work}:/work",
                    "-v", f"{BASE_DIR}:/data:ro", "-e", "HOME=/tmp",
                    "-e", "PYTHONPATH=/pylibs", "--user", f"{os.getuid()}:{os.getgid()}",
                    RELOGIN_IMAGE, "python3", "/work/siwc_add_accounts.py",
                    "--accounts", f"/work/{name}", "--type", a["type"],
                    "--only", secrets[0], "--print-callback", "--attempts", "1"]
            # systemd user services may lack the docker supplementary group; sg
            # resolves membership from /etc/group (SupplementaryGroups= needs root).
            argv = ["sg", "docker", "-c", shlex.join(argv)]
        else:
            # No docker on this host: run the same Playwright script with the host interpreter.
            argv = [sys.executable, script, "--accounts", tmp, "--type", a["type"],
                    "--only", secrets[0], "--print-callback", "--attempts", "1",
                    "--gateway", f"http://127.0.0.1:{PORT}",
                    "--key-file", CRED_PATH,
                    "--shots-dir", os.path.join(work, "shots")]
            proxy = (os.getenv("HTTPS_PROXY") or os.getenv("https_proxy")
                     or os.getenv("HTTP_PROXY") or os.getenv("http_proxy"))
            if proxy:
                argv += ["--proxy", proxy]
        r = subprocess.run(argv, capture_output=True, text=True, timeout=480)
        for ln in r.stdout.splitlines():
            if ln.startswith("CALLBACK "):
                return ln[len("CALLBACK "):].strip()
        log.warning("relogin browser %s: no callback (rc=%s) %s", a["id"], r.returncode,
                    (r.stdout + r.stderr)[-300:])
    except Exception as e:
        log.warning("relogin browser %s error: %s", a["id"], e)
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass
    return None


def repair_account(acct_id):
    with LOCK:
        a = next((x for x in STATE["accounts"] if x["id"] == acct_id), None)
    if a is None or a.get("status") != "relogin":
        return
    delay = a.get("relogin_next_at", 0) - now()
    if delay > 0:
        threading.Timer(delay, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    secrets = find_relogin_secrets(a.get("email"))
    if not secrets:
        record_event("relogin_nosecrets", a["id"], a.get("email"),
                     f"no credentials in {RELOGIN_FILES}")
        with LOCK:
            a["relogin_next_at"] = now() + 3600
            save_state()
        threading.Timer(3600, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    with LOCK:
        a["relogin_attempts"] = a.get("relogin_attempts", 0) + 1
        attempts = a["relogin_attempts"]
        save_state()
    record_event("relogin_start", a["id"], a.get("email"), f"attempt {attempts}")
    cb = run_relogin_browser(a, secrets)
    backoff = min(3600, 300 * 2 ** (attempts - 1))
    if not cb:
        with LOCK:
            a["relogin_next_at"] = now() + backoff
            save_state()
        record_event("relogin_retry", a["id"], a.get("email"), f"next attempt in {backoff}s")
        threading.Timer(backoff, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    try:
        login_submit(cb, replace_id=acct_id)
    except ApiError as e:
        with LOCK:
            a["relogin_next_at"] = now() + backoff
            save_state()
        record_event("relogin_retry", a["id"], a.get("email"),
                     f"{e.message[:120]}; next in {backoff}s")
        threading.Timer(backoff, lambda: RELOGIN_QUEUE.put(acct_id)).start()
        return
    record_event("relogin_ok", acct_id, a.get("email"), "tokens replaced in place")


def relogin_loop():
    while True:
        acct_id = RELOGIN_QUEUE.get()
        try:
            repair_account(acct_id)
        except Exception:
            log.exception("relogin worker error for %s", acct_id)


def quota_loop():
    while True:
        time.sleep(QUOTA_EVERY)
        with LOCK:
            accts = [a for a in STATE["accounts"] if a["type"] == "codex"
                     and a.get("status") not in ("disabled", "relogin")]
        for a in accts:
            try:
                probe_quota(a)
            except Exception as e:
                log.warning("quota loop %s: %s", a["id"], e)


# ---------------------------------------------------------------- serve / CLI

def serve():
    global BIND_HOST, STATE
    try:
        address = ipaddress.IPv4Address("127.0.0.1" if BIND_HOST == "localhost" else BIND_HOST)
    except ipaddress.AddressValueError:
        sys.exit("SIWC_HOST must be localhost or a specific IPv4 address")
    if address.is_unspecified or not 1 <= PORT <= 65535:
        sys.exit("SIWC_HOST must not be a wildcard, and SIWC_PORT must be between 1 and 65535")
    if MAX_REQUEST_MIB < 0:
        sys.exit("SIWC_MAX_REQUEST_MIB must be non-negative")
    BIND_HOST = str(address)
    os.umask(0o077)
    os.makedirs(BASE_DIR, exist_ok=True)
    os.chmod(BASE_DIR, 0o700)
    with LOCK:
        STATE = load_state()
        save_state()
    setup_logging()
    httpd = None
    for _ in range(40):
        try:
            httpd = ThreadingHTTPServer((BIND_HOST, PORT), Handler)
            break
        except OSError as e:
            log.warning("bind %s:%s failed (%s); retry in 3s", BIND_HOST, PORT, e)
            time.sleep(3)
    if httpd is None:
        log.error("cannot bind %s:%s; exiting", BIND_HOST, PORT)
        sys.exit(1)
    httpd.daemon_threads = True
    with LOCK:
        ROUTES.usage.load_totals(USAGE_PATH)
    load_model_health()
    threading.Thread(target=refresh_loop, daemon=True, name="refresh").start()
    threading.Thread(target=relogin_loop, daemon=True, name="relogin").start()
    threading.Thread(target=quota_loop, daemon=True, name="quota").start()
    threading.Thread(target=model_monitor_loop, daemon=True, name="model-monitor").start()
    print(f"SIWC gateway listening on http://{BIND_HOST}:{PORT}", flush=True)
    print(f"Admin UI: http://{BIND_HOST}:{PORT}/ (API key auth)", flush=True)
    print(f"Credentials: {CRED_PATH}", flush=True)
    log.info("gateway started on %s:%s (%d accounts), inference body limit: %s",
             BIND_HOST, PORT, len(STATE["accounts"]),
             f"{MAX_REQUEST_MIB} MiB" if MAX_REQUEST_MIB else "unlimited")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass


def cli_call(method, path, body=None):
    try:
        with open(CRED_PATH) as f:
            key = json.load(f)["api_key"]
    except Exception as e:
        print(f"cannot read {CRED_PATH}: {e}", file=sys.stderr)
        sys.exit(1)
    url = f"http://{BIND_HOST}:{PORT}{path}"
    try:
        status, _, bodyb = http_req(method, url,
                                    headers={"Authorization": "Bearer " + key}, json_body=body)
    except Exception as e:
        print(f"cannot reach gateway at {url}: {e}\n"
              "check that the gateway is running and that SIWC_HOST / SIWC_PORT match",
              file=sys.stderr)
        sys.exit(1)
    print(bodyb.decode("utf-8", "replace"))
    sys.exit(0 if status < 400 else 1)


def main():
    ap = argparse.ArgumentParser(description="SIWC Gateway (ChatGPT subscription -> OpenAI API)")
    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("serve", help="run the gateway (default)")
    sub.add_parser("key", help="print API key")
    sub.add_parser("status", help="account status")
    p = sub.add_parser("login-new", help="get authorize URL for a new account")
    p.add_argument("--type", choices=ACCOUNT_TYPES, default="siwc")
    p = sub.add_parser("login-submit", help="finish login with pasted callback URL")
    p.add_argument("callback_url")
    p = sub.add_parser("import", help="import token JSON file")
    p.add_argument("file")
    p.add_argument("--id", default=None)
    p.add_argument("--type", choices=ACCOUNT_TYPES, help="override the type in the file (default: siwc)")
    p = sub.add_parser("refresh", help="force token refresh")
    p.add_argument("id")
    p = sub.add_parser("remove", help="remove account")
    p.add_argument("id")
    args = ap.parse_args()
    cmd = args.cmd or "serve"
    if cmd == "serve":
        return serve()
    if cmd == "key":
        with open(CRED_PATH) as f:
            print(json.load(f)["api_key"])
        return
    if cmd == "status":
        return cli_call("GET", "/status")
    if cmd == "login-new":
        return cli_call("GET", "/login/new?type=" + args.type)
    if cmd == "login-submit":
        return cli_call("POST", "/login/submit", {"callback_url": args.callback_url})
    if cmd == "import":
        with open(os.path.expanduser(args.file)) as f:
            d = json.load(f)
        if args.id:
            d["id"] = args.id
        if args.type:
            d["type"] = args.type
        return cli_call("POST", "/accounts/import", d)
    if cmd == "refresh":
        return cli_call("POST", "/accounts/refresh", {"id": args.id})
    if cmd == "remove":
        return cli_call("POST", "/accounts/remove", {"id": args.id})


if __name__ == "__main__":
    main()
