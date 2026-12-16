"""Offline checks for the loopback-only SIWC capability probe."""
import base64
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from tools import siwc_native_probe as probe


SECRET = "dummy-gateway-secret"
PRIVATE = "sensitive-untrusted-content"


def handshake():
    return {"object": "siwc.capabilities", "version": 1, "model": "gpt-6.3-astra",
            "routes": {name: {"listed": True, "metadata": {PRIVATE: SECRET}} for name in probe.ROUTES},
            "features": {"route_selection": True, "compact": True, "single_attempt": True}}


def completed(text="OK"):
    return {"object": "response", "status": "completed", "output": [
        {"type": "message", "content": [{"type": "output_text", "text": text}]}]}


def response(data, status=200):
    resp = MagicMock(status=status)
    resp.__enter__.return_value = resp
    resp.read.return_value = data if isinstance(data, bytes) else json.dumps(data).encode()
    return resp


def live(feature="baseline", route="codex"):
    return ["--live", "--route", route, "--feature", feature]


class NativeProbeTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, SIWC_GATEWAY_KEY=SECRET, HTTP_PROXY="http://invalid.invalid")
        env.start()
        self.addCleanup(env.stop)
        http = patch.object(probe.http.client, "HTTPConnection")
        self.http = http.start()
        self.addCleanup(http.stop)
        self.conn = self.http.return_value

    def invoke(self, argv, *replies):
        self.http.reset_mock()
        self.conn.getresponse.side_effect = replies
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            code = probe.main(argv)
        for forbidden in (SECRET, PRIVATE, "Reply only OK.", "Authorization", "Bearer "):
            self.assertNotIn(forbidden, out.getvalue())
        report = json.loads(out.getvalue())
        self.assertEqual(code, int(report["status"] == "unknown"))
        self.assertEqual(self.conn.request.call_count, len(replies))
        return report

    def test_default_read_only(self):
        obj = handshake()
        obj["routes"]["siwc"]["listed"] = False
        obj["routes"]["codex"]["metadata"].update(supports_verbosity=True, supports_audio_input=SECRET,
                                                   input_modalities=["image", PRIVATE])
        report = self.invoke([], response(obj))
        self.assertEqual(report["status"], "advertised")
        self.assertFalse(report["capabilities"]["routes"]["siwc"]["listed"])
        self.assertEqual(report["capabilities"]["routes"]["codex"]["metadata"],
                         {"supports_verbosity": True, "input_modalities": ["image"]})
        self.http.assert_called_once_with("127.0.0.1", 8318, timeout=30)
        method, path, body, headers = self.conn.request.call_args.args
        self.assertEqual((method, path, body), ("GET", "/v1/capabilities?model=gpt-6.3-astra", None))
        self.assertEqual(headers["Authorization"], "Bearer " + SECRET)
        self.assertNotIn("X-SIWC-Upstream", headers)

    def test_state_fallback_only_api_key(self):
        with tempfile.TemporaryDirectory() as directory:
            os.environ.pop("SIWC_GATEWAY_KEY")
            os.environ["SIWC_DATA_DIR"] = directory
            path = Path(directory) / "credentials.json"
            path.write_text(json.dumps({"accounts": [{"access_token": PRIVATE}]}), encoding="utf-8")
            self.assertEqual(self.invoke([])["error"], "gateway_key_unavailable")
            path.write_text(json.dumps({"api_key": SECRET}), encoding="utf-8")
            self.invoke([], response(handshake()))
            self.assertEqual(self.conn.request.call_args.args[3]["Authorization"], "Bearer " + SECRET)
            os.environ["SIWC_GATEWAY_KEY"] = SECRET + "\r\nX-Test: 1"
            self.assertEqual(self.invoke([])["status"], "unknown")

    def test_no_implicit_live_or_remote_targets(self):
        for argv in (["--live"], live()[1:], live()[:3], ["--live", "--feature", "fast"],
                     ["--li", *live()[1:]], live(route="auto"), ["--timeout", "0"],
                     ["--gateway", "https://" + SECRET], ["--key", SECRET]):
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                probe.main(argv)
            self.assertNotIn(SECRET, err.getvalue())
        self.http.assert_not_called()

    def test_handshake_fails_closed(self):
        for obj in (dict(handshake(), version=True), dict(handshake(), version=2),
                    dict(handshake(), model="other"), dict(handshake(), object="other"),
                    dict(handshake(), routes={}), dict(handshake(), features={}),
                    dict(handshake(), features={"route_selection": True, "compact": True}),
                    *(dict(handshake(), features={"route_selection": v, "compact": True})
                      for v in (False, 1, "true"))):
            self.assertEqual(self.invoke(live(), response(obj))["status"], "unknown")
            self.assertEqual(self.conn.request.call_args.args[0], "GET")

    def test_one_bounded_post_per_feature(self):
        for route in probe.ROUTES:
            for feature in probe.FEATURES:
                with self.subTest(route=route, feature=feature):
                    report = self.invoke(live(feature, route), response(handshake()), response(completed(PRIVATE)))
                    self.assertEqual(report["status"], "accepted")
                    method, path, data, headers = self.conn.request.call_args.args
                    self.assertEqual((method, path), ("POST", "/v1/responses"))
                    self.assertEqual(headers["X-SIWC-Upstream"], route)
                    self.assertEqual(headers["X-SIWC-Single-Attempt"], "1")
                    self.assertEqual(headers["Authorization"], "Bearer " + SECRET)
                    self.assertNotIn(SECRET.encode(), data)
                    body = json.loads(data)
                    self.assertTrue(0 < body["max_output_tokens"] <= 128)
                    self.assertFalse(body["stream"] or body["store"])
                    if feature == "fast":
                        self.assertEqual(body["service_tier"], "priority")
                    elif feature in ("persistent", "clock", "client-clock"):
                        self.assertEqual(body["include"], ["reasoning.encrypted_content"])
                        if feature == "client-clock":
                            self.assertEqual(body["reasoning"], {"effort": "disabled", "summary": "auto"})
                            self.assertEqual(body["tools"][0]["type"], "function")
                            self.assertEqual(body["tools"][0]["name"], "curr_time")
                        else:
                            self.assertEqual(body["tools"], [{"type": "clock"}])
                            if feature == "persistent":
                                self.assertEqual(body["reasoning"], {"experimental": {"persistent": {"deadline": "24h"}}})
                            else:
                                self.assertNotIn("reasoning", body)
                    elif feature == "verbosity":
                        self.assertEqual(body["text"]["verbosity"], "low")
                    elif feature == "strict":
                        self.assertIs(body["text"]["format"]["strict"], True)
                    elif feature == "audio":
                        clip = body["input"][0]["content"][1]["audio_url"]
                        prefix, data = clip.split(",")
                        self.assertEqual(prefix, "data:audio/wav;base64")
                        self.assertTrue(base64.b64decode(data).startswith(b"RIFF"))
                    elif feature == "image":
                        image = body["input"][0]["content"][1]
                        self.assertEqual(image["detail"], "original")
                        self.assertTrue(image["image_url"].startswith("data:image/png;base64,"))

    def test_evidence(self):
        for feature, obj, status in (
                ("baseline", completed(), "verified"), ("strict", completed('{"ok":true}'), "verified"),
                ("strict", completed('{"ok":1}'), "accepted"), ("persistent", completed(), "accepted"),
                ("persistent", dict(completed(), reasoning_deadline=1800000000), "accepted"),
                ("persistent", dict(completed(), output=[{"type": "reasoning_deadline", "deadline": 1800000000}]), "verified"),
                ("persistent", dict(completed(), output=[{"type": "reasoning_deadline"}]), "accepted"),
                ("persistent", dict(completed(), output=[{"type": "reasoning_deadline", "deadline": "24h"}]), "accepted"),
                ("persistent", dict(completed(), output=[{"type": "reasoning_deadline", "deadline": "not-a-date"}]), "accepted"),
                ("persistent", dict(completed(), output=[{"type": "reasoning_deadline", "deadline": "2030-01-01T00:00:00Z"}]), "verified"),
                ("fast", dict(completed(), service_tier="priority"), "accepted"),
                ("baseline", dict(completed(), status="incomplete"), "unknown"),
                ("baseline", {"error": PRIVATE}, "unknown")):
            report = self.invoke(live(feature), response(handshake()), response(obj))
            self.assertEqual(report["status"], status)

    def test_client_clock_is_not_a_verified_hosted_deadline(self):
        obj = dict(completed(), reasoning={"effort": "disabled"}, output=[
            {"type": "function_call", "name": "curr_time", "call_id": PRIVATE, "arguments": "{}"}])
        report = self.invoke(live("client-clock"), response(handshake()), response(obj))
        self.assertEqual(report["status"], "accepted")
        self.assertEqual(report["evidence"], "client_clock_call_and_effort_echo")
        self.assertEqual(probe.classify(obj, "persistent"), ("accepted", "no_reasoning_deadline"))
        self.assertEqual(probe.classify(dict(obj, reasoning=None), "client-clock"), ("accepted", "completed_only"))

    def test_fast_reports_observed_tier_without_claiming_speed(self):
        for tier, expected in (("default", "default"), ("priority", "priority"), (PRIVATE, None)):
            report = self.invoke(live("fast"), response(handshake()), response(dict(completed(), service_tier=tier)))
            self.assertEqual(report["status"], "accepted")
            self.assertEqual(report["reported_tier"], expected)

    def test_redaction_no_redirect_no_retry(self):
        for status in (302, 307, 401, 429, 500):
            error = response({"error": PRIVATE + SECRET}, status)
            error.headers = {"Location": "https://invalid.invalid/" + SECRET}
            report = self.invoke(live(), response(handshake()), error)
            self.assertEqual(report["http_status"], status)
            self.assertEqual(report["status"], "unknown")
            error.read.assert_not_called()
        for failure in (response(SECRET.encode()), response(b"x" * (probe.MAX_BYTES + 1)),
                        TimeoutError(SECRET), OSError(PRIVATE), probe.http.client.BadStatusLine(SECRET)):
            self.assertEqual(self.invoke(live(), failure)["status"], "unknown")
