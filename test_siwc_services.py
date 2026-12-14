"""Local service smoke tests; only loopback sockets and temporary state."""

import base64
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parent


class ServiceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.data = Path(temp.name) / 'data'
        self.env = {k: v for k, v in os.environ.items() if not k.upper().startswith('SIWC_')}
        self.env['SIWC_DATA_DIR'] = str(self.data)
        self.env['no_proxy'] = '*'  # Keep the gateway CLI's urllib requests on loopback.

    def command(self, script, *args):
        return [sys.executable, '-B', str(ROOT / script), *args]

    def run_cli(self, script, *args, **config):
        return subprocess.run(self.command(script, *args), env={**self.env, **config},
                              capture_output=True, text=True, encoding='utf-8', timeout=8)

    @staticmethod
    def request(port, path, headers=None):
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=1)
        try:
            conn.request('GET', path, headers=headers or {})
            res = conn.getresponse()
            return res.status, res.read()
        finally:
            conn.close()

    @staticmethod
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()

    def start_service(self, script, host_var, port_var, path, headers=None, **config):
        with socket.socket() as candidate:
            candidate.bind(('127.0.0.1', 0))
            port = candidate.getsockname()[1]
        env = {**self.env, host_var: '127.0.0.1', port_var: str(port), **config}
        proc = subprocess.Popen(self.command(script), env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.addCleanup(self.stop, proc)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                output, _ = proc.communicate()
                self.fail(f'{script} exited before serving: {output.decode(errors="replace")}')
            try:
                status, body = self.request(port, path, headers)
            except OSError:
                time.sleep(0.05)
            else:
                self.assertEqual(status, 200)
                return port, json.loads(body)
        self.fail(f'{script} did not bind to its configured loopback port')

    def test_gateway_health_and_cli_use_configured_port_and_state(self):
        port, health = self.start_service('siwc_gateway.py', 'SIWC_HOST', 'SIWC_PORT', '/health')
        self.assertEqual(health, {'ok': True, 'service': 'siwc-gateway'})
        self.assertEqual(self.request(port, '/v1/models')[0], 401)
        config = {'SIWC_PORT': str(port)}
        key = self.run_cli('siwc_gateway.py', 'key', **config)
        self.assertEqual(key.returncode, 0, key.stderr)
        self.assertTrue(key.stdout.strip().startswith('sk-siwc-'))
        status = self.run_cli('siwc_gateway.py', 'status', **config)
        self.assertEqual(status.returncode, 0, status.stderr)
        self.assertEqual(json.loads(status.stdout)['accounts'], [])
        code, models = self.request(port, '/v1/models', {'Authorization': f'Bearer {key.stdout.strip()}'})
        self.assertEqual((code, json.loads(models)), (200, {'object': 'list', 'data': []}))
        if os.name != 'nt':
            self.assertEqual((self.data / 'credentials.json').stat().st_mode & 0o777, 0o600)

    def gateway_post(self, **config):
        port, _ = self.start_service('siwc_gateway.py', 'SIWC_HOST', 'SIWC_PORT', '/health', **config)
        key = self.run_cli('siwc_gateway.py', 'key', SIWC_PORT=str(port)).stdout.strip()

        def post(path, body=None, length=None):
            headers = {'Authorization': 'Bearer ' + key}
            if length is not None:
                # Rejections must happen before reading the (possibly very large) body.
                headers['Content-Length'] = str(length)
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=8)
            try:
                conn.request('POST', path, body=body, headers=headers)
                res = conn.getresponse()
                return res.status, json.loads(res.read())['error']
            finally:
                conn.close()
        return post

    def test_inference_allows_more_than_20_mib_but_admin_does_not(self):
        post = self.gateway_post()
        mib = 1024 * 1024
        # Valid request: reaching the empty account pool proves it passed the body limit.
        body = b'{"model":"test","input":"' + b'a' * (20 * mib) + b'"}'
        status, err = post('/v1/responses', body)
        self.assertEqual((status, err['type']), (503, 'no_accounts'))
        self.assertEqual(post('/accounts/import', length=len(body))[0], 413)
        status, err = post('/v1/responses', length=128 * mib + 1)
        self.assertEqual(status, 413)
        self.assertIn('128 MiB', err['message'])

    def test_custom_inference_limit_inclusive_on_both_routes(self):
        post = self.gateway_post(SIWC_MAX_REQUEST_MIB='1')
        body = b'{}'.ljust(1024 * 1024)
        for path in ('/v1/responses', '/v1/chat/completions'):
            with self.subTest(path=path):
                self.assertEqual(post(path, body)[0], 400)  # Missing input/model, not 413.
                self.assertEqual(post(path, length=len(body) + 1)[0], 413)
                self.assertEqual(post(path, length=-1)[0], 400)

    def test_zero_disables_only_inference_limit(self):
        post = self.gateway_post(SIWC_MAX_REQUEST_MIB='0')
        body = b'{}'.ljust(20 * 1024 * 1024 + 1)
        self.assertEqual(post('/v1/chat/completions', body)[0], 400)
        self.assertEqual(post('/accounts/import', length=len(body))[0], 413)

    def test_negative_inference_limit_rejected(self):
        result = self.run_cli('siwc_gateway.py', 'serve', SIWC_MAX_REQUEST_MIB='-1')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('SIWC_MAX_REQUEST_MIB', result.stderr)

    def test_proxy_health_and_authentication(self):
        key = 'test-proxy-fixture'
        auth = {'Proxy-Authorization': f'Bearer {key}'}
        port, health = self.start_service('siwc_proxy.py', 'SIWC_PROXY_HOST', 'SIWC_PROXY_PORT',
                                          '/', auth, SIWC_PROXY_KEY=key)
        self.assertEqual(health, {'ok': True, 'service': 'siwc-proxy',
                                  'bind': f'127.0.0.1:{port}', 'auth': True})
        self.assertEqual(self.request(port, '/')[0], 407)
        credential = base64.b64encode(f'local:{key}'.encode()).decode()
        self.assertEqual(self.request(port, '/', {'Proxy-Authorization': f'Basic {credential}'})[0], 200)

    def test_rejects_wildcard_listeners_and_proxy_requires_key_outside_loopback(self):
        gateway = self.run_cli('siwc_gateway.py', 'serve', SIWC_HOST='0.0.0.0')
        self.assertNotEqual(gateway.returncode, 0)
        self.assertIn('must not be a wildcard', gateway.stderr)
        proxy = self.run_cli('siwc_proxy.py', '--host', '0.0.0.0')
        self.assertNotEqual(proxy.returncode, 0)
        self.assertIn('must not be a wildcard', proxy.stderr)
        proxy = self.run_cli('siwc_proxy.py', '--host', '192.0.2.10')
        self.assertNotEqual(proxy.returncode, 0)
        self.assertIn('requires SIWC_PROXY_KEY', proxy.stderr)
        self.assertFalse(self.data.exists())


if __name__ == '__main__':
    unittest.main()
