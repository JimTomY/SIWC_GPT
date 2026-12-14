"""Loopback-only integration of the real probe, gateway HTTP handler and a fake provider."""
import contextlib
import io
import json
import os
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import siwc_gateway as gw
from tools import siwc_native_probe as probe


@contextlib.contextmanager
def serve(handler):
    with ThreadingHTTPServer(('127.0.0.1', 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join(3)


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.calls.append(self.path)
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.calls.append((self.path, self.headers, payload))
        if self.path == '/redirect':
            self.send_response(302)
            self.send_header('Location', '/not-allowed')
            self.end_headers()
            return
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.end_headers()
        output = [{'type': 'reasoning_deadline', 'deadline': '2026-12-15T12:00:00Z', 'reason': 'activated'}]
        event = {'type': 'response.completed', 'response': {'object': 'response', 'status': 'completed', 'output': output}}
        self.wfile.write(b'data: ' + json.dumps(event).encode() + b'\n\ndata: [DONE]\n\n')


class NativeContractTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(os.environ, {'no_proxy': '127.0.0.1', 'SIWC_GATEWAY_KEY': 'fixture-key'}))
        self.stack.enter_context(patch.object(Provider, 'calls', self.calls, create=True))
        port = self.stack.enter_context(serve(Provider))
        self.origin = f'http://127.0.0.1:{port}'

    def test_no_redirects_on_authenticated_requests(self):
        req = urllib.request.Request(self.origin + '/redirect', data=b'{}', headers={'Authorization': 'Bearer fixture'})
        with self.assertRaises(urllib.error.HTTPError) as err:
            gw.upstream_open(req, timeout=3)
        err.exception.close()
        self.assertEqual(err.exception.code, 302)
        self.assertEqual(len(self.calls), 1)

    def test_probe_end_to_end_in_loopback(self):
        accounts = [dict(type=kind, id=kind, account_id='subject', tokens={'access_token': 'fake'},
                         expires_at=gw.now() + 3600, models=[{'slug': probe.MODEL}]) for kind in probe.ROUTES]
        state = {'accounts': accounts, 'api_key': 'fixture-key', 'rr_index': 0}
        self.stack.enter_context(patch.multiple(gw, STATE=state, ROUTES=gw.SessionRoutes(), save_state=Mock(),
                                               CODEX_API=self.origin + '/codex', API_BASE=self.origin + '/siwc'))
        port = self.stack.enter_context(serve(gw.Handler))
        args = ['--port', str(port), '--timeout', '3']
        def invoke(extra):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(probe.main(args + extra), 0)
            self.assertNotIn('fixture-key', out.getvalue())
            return json.loads(out.getvalue())
        self.assertEqual(invoke([])['status'], 'advertised')
        self.assertEqual(self.calls, [])
        for n, route in enumerate(probe.ROUTES, 1):
            result = invoke(['--live', '--route', route, '--feature', 'persistent'])
            self.assertEqual(result['status'], 'verified')
            self.assertEqual(len(self.calls), n)
            path, headers, payload = self.calls[-1]
            self.assertEqual(path, f'/{route}/responses')
            self.assertNotIn('X-SIWC-Upstream', headers)
            self.assertNotIn('X-SIWC-Single-Attempt', headers)
            self.assertTrue(payload['stream'])
            self.assertFalse(payload['store'])
            self.assertNotIn('effort', payload['reasoning'])
            self.assertEqual(payload['tools'], [{'type': 'clock'}])
        self.assertFalse(gw.ROUTES.bindings)
