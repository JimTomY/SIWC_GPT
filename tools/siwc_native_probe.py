#!/usr/bin/env python3
"""Read local SIWC capabilities, or explicitly send one bounded Responses probe."""
import argparse
import base64
from datetime import datetime
import http.client
import io
import json
import math
import os
from pathlib import Path
import struct
import wave
import zlib

MODEL = "gpt-6.3-astra"
ROUTES = ("codex", "siwc")
FEATURES = ("baseline", "fast", "persistent", "clock", "client-clock", "verbosity", "strict", "audio", "image")
MAX_BYTES = 1024 * 1024


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally repeats untrusted command-line values in diagnostics.
        super().error("invalid arguments; use --help (live requires --live --route ROUTE --feature FEATURE)")


def arguments(argv):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--port", type=int, default=8318, help="gateway on 127.0.0.1 (default: 8318)")
    parser.add_argument("--timeout", type=int, default=30, help="socket timeout in seconds (1-60)")
    parser.add_argument("--live", action="store_true", help="send ONE inference request; may consume quota")
    parser.add_argument("--route", choices=ROUTES)
    parser.add_argument("--feature", choices=FEATURES, help="strict: JSON schema; image: original detail")
    args = parser.parse_args(argv)
    if not (1 <= args.port <= 65535 and 1 <= args.timeout <= 60):
        parser.error("bounds")
    if args.live != bool(args.route) or args.live != bool(args.feature):
        parser.error("live options")
    return args


def gateway_key():
    key = os.getenv("SIWC_GATEWAY_KEY")
    if not key:
        directory = Path(os.getenv("SIWC_DATA_DIR") or "~/.siwc-gateway").expanduser()
        with (directory / "credentials.json").open(encoding="utf-8") as f:
            state = json.load(f)
        key = state.get("api_key") if isinstance(state, dict) else None
    if not isinstance(key, str) or not key or not all(33 <= ord(c) <= 126 for c in key):
        raise ValueError("invalid gateway key")
    return key


def request(args, key, path, report, payload=None):
    # Direct literal loopback only: no environment proxies, DNS, redirects or retries.
    conn = http.client.HTTPConnection("127.0.0.1", args.port, timeout=args.timeout)
    headers = {"Authorization": "Bearer " + key, "Accept": "application/json"}
    body = None
    if payload is not None:
        headers["X-SIWC-Upstream"] = args.route
        headers["X-SIWC-Single-Attempt"] = "1"
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode()
    try:
        conn.request("GET" if body is None else "POST", "/v1/" + path, body, headers)
        with conn.getresponse() as response:
            report["http_status"] = response.status
            if not 200 <= response.status < 300:
                report["error"] = "http_error"
                return None
            data = response.read(MAX_BYTES + 1)
            if len(data) > MAX_BYTES:
                raise ValueError("response too large")
            obj = json.loads(data)
            if not isinstance(obj, dict):
                raise ValueError("expected JSON object")
            return obj
    finally:
        conn.close()


def capabilities(obj):
    if (obj.get("object") != "siwc.capabilities" or type(obj.get("version")) is not int
            or obj["version"] != 1 or obj.get("model") != MODEL):
        return None
    routes, features = obj.get("routes"), obj.get("features")
    if not isinstance(routes, dict) or not isinstance(features, dict):
        return None
    if not all(isinstance(features.get(k), bool) for k in ("route_selection", "compact")):
        return None
    summary = {}
    for name in ROUTES:
        route = routes.get(name)
        if not isinstance(route, dict) or not isinstance(route.get("listed"), bool):
            return None
        metadata = route.get("metadata")
        if not isinstance(metadata, dict):
            return None
        # Catalog hints only. Never dump arbitrary server strings or field names.
        flags = ("support_verbosity", "supports_verbosity", "supports_image_detail_original", "supports_audio_input",
                 "supports_reasoning_effort_updates", "supports_parallel_tool_calls", "supports_search_tool",
                 "supports_input_audio", "supports_service_tier", "supports_structured_outputs",
                 "supports_compaction", "supports_remote_compaction")
        hints = {k: metadata[k] for k in flags if isinstance(metadata.get(k), bool)}
        modalities = metadata.get("input_modalities")
        if isinstance(modalities, list):
            hints["input_modalities"] = [m for m in ("text", "image", "audio") if m in modalities]
        for field, prop, known in (("supported_reasoning_levels", "effort", ("low", "medium", "high", "xhigh", "max", "ultra", "persistent")),
                                   ("service_tiers", "id", ("priority", "fast")),
                                   ("experimental_supported_tools", "name", ("clock", "literature_search_query"))):
            if isinstance(metadata.get(field), list):
                found = [v.get(prop) if isinstance(v, dict) else v for v in metadata[field]]
                hints[field] = [v for v in known if v in found]
        budget = metadata.get("persistent_turn_budget")
        if isinstance(budget, dict) and type(budget.get("budget_seconds")) is int:
            hints["persistent_budget_seconds"] = budget["budget_seconds"]
        summary[name] = {"listed": route["listed"], "metadata": hints}
    return {"version": 1, "model": MODEL, "routes": summary,
            "features": {k: features.get(k) is True for k in ("route_selection", "compact", "single_attempt")}}


def audio_clip():
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        wav.writeframes(b"".join(struct.pack("<h", int(3000 * math.sin(i * math.pi / 16)))
                                 for i in range(3200)))
    return base64.b64encode(buf.getvalue()).decode("ascii")


def image_url():
    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    header = struct.pack(">IIBBBBB", 64, 64, 8, 2, 0, 0, 0)
    pixels = (b"\x00" + b"\x00\x00\xff" * 64) * 64
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b"")
    return "data:image/png;base64," + base64.b64encode(png).decode("ascii")


def live_payload(route, feature):
    body = {"model": MODEL, "input": "Reply only OK.", "max_output_tokens": 64,
            "store": False, "stream": False}
    if feature == "fast":
        # Both subscription routes advertise "priority"; acceptance is not a speed guarantee.
        body["service_tier"] = "priority"
    elif feature in ("persistent", "clock", "client-clock"):
        body["include"] = ["reasoning.encrypted_content"]
        if feature == "client-clock":
            # One turn only: observe the call, do not run or answer it.
            body["reasoning"] = {"effort": "disabled", "summary": "auto"}
            body["input"] = "Call curr_time exactly once. Do not wait."
            body["tools"] = [{"type": "function", "name": "curr_time", "description": "Read UTC time.",
                              "parameters": {"type": "object", "properties": {}, "additionalProperties": False}}]
        else:
            body["tools"] = [{"type": "clock"}]
            if feature == "persistent":
                body["reasoning"] = {"experimental": {"persistent": {"deadline": "24h"}}}
    elif feature == "verbosity":
        body["text"] = {"verbosity": "low"}
    elif feature == "strict":
        body["input"] = "Return JSON with ok set to true."
        body["text"] = {"format": {"type": "json_schema", "name": "probe", "strict": True,
                                   "schema": {"type": "object", "properties": {"ok": {"type": "boolean"}},
                                              "required": ["ok"], "additionalProperties": False}}}
    elif feature in ("audio", "image"):
        if feature == "audio":
            media = {"type": "input_audio", "audio_url": "data:audio/wav;base64," + audio_clip()}
        else:
            media = {"type": "input_image", "detail": "original", "image_url": image_url()}
        body["input"] = [{"role": "user", "content": [{"type": "input_text", "text": body["input"]}, media]}]
    return body


def valid_deadline(value):
    if type(value) in (int, float):
        return 0 < value < float("inf")
    if not isinstance(value, str) or "T" not in value:
        return False
    if value.endswith("Z"):  # Python 3.10 needs an explicit offset.
        value = value[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def classify(obj, feature):
    # A 2xx or an echoed option does not demonstrate that an upstream honored it.
    if (obj.get("status") != "completed" or obj.get("error") is not None
            or obj.get("object", "response") != "response" or not isinstance(obj.get("output"), list)):
        return "unknown", "no_completed_response"
    if feature == "persistent":
        # The public Responses contract emits an output item, not a top-level echo.
        deadlines = [item.get("deadline") for item in obj["output"]
                     if isinstance(item, dict) and item.get("type") == "reasoning_deadline"]
        if any(valid_deadline(d) for d in deadlines):
            return "verified", "reasoning_deadline_present"
        return "accepted", "no_reasoning_deadline"
    if feature == "client-clock":
        reasoning = obj.get("reasoning")
        calls = [v for v in obj["output"] if isinstance(v, dict) and v.get("type") == "function_call"]
        if (isinstance(reasoning, dict) and reasoning.get("effort") == "disabled" and len(calls) == 1
                and calls[0].get("name") == "curr_time" and calls[0].get("call_id")):
            return "accepted", "client_clock_call_and_effort_echo"
        return "accepted", "completed_only"
    if feature in ("baseline", "strict"):
        parts = [part for item in obj["output"] if isinstance(item, dict) and item.get("type") == "message"
                 and isinstance(item.get("content"), list) for part in item["content"]]
        if len(parts) == 1 and isinstance(parts[0], dict) and parts[0].get("type") == "output_text":
            text = parts[0].get("text")
            if isinstance(text, str):
                if feature == "baseline" and text.strip() == "OK":
                    return "verified", "expected_reply"
                if feature == "strict":
                    try:
                        value = json.loads(text)
                    except (ValueError, RecursionError):
                        value = None
                    if isinstance(value, dict) and len(value) == 1 and value.get("ok") is True:
                        return "verified", "schema_match"
        return "accepted", "expected_output_not_observed"
    return "accepted", "completed_only"


def run(args, report):
    report.update(stage="credentials", status="unknown")
    key = gateway_key()
    report["stage"] = "capabilities"
    obj = request(args, key, "capabilities?model=" + MODEL, report)
    if obj is None:
        return
    summary = capabilities(obj)
    if summary is None:
        report["error"] = "invalid_handshake"
        return
    report["capabilities"] = summary
    if not args.live:
        report["status"] = "advertised"
        return
    if not (summary["features"]["route_selection"] and summary["features"]["single_attempt"]):
        report["error"] = "single_route_probe_unavailable"
        return
    report.pop("http_status")
    report.update(stage="responses", route=args.route, feature=args.feature)
    obj = request(args, key, "responses", report, live_payload(args.route, args.feature))
    if obj is not None:
        report["status"], report["evidence"] = classify(obj, args.feature)
        if args.feature == "fast":
            tier = obj.get("service_tier")
            report["reported_tier"] = tier if tier in ("priority", "fast", "default", "standard", "flex", "auto") else None


def main(argv=None):
    args = arguments(argv)
    report = {}
    try:
        run(args, report)
    except TimeoutError:
        report["error"] = "timeout"
    except (OSError, http.client.HTTPException, ValueError, RuntimeError):
        report["error"] = "gateway_key_unavailable" if report["stage"] == "credentials" else "request_or_json_error"
    print(json.dumps(report, sort_keys=True))
    return 1 if report["status"] == "unknown" else 0


if __name__ == "__main__":
    raise SystemExit(main())
