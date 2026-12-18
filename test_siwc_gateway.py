"""Offline gateway contract tests; never use real tokens or upstream services."""
import base64
import hashlib
import io
import json
import os
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPMessage, IncompleteRead
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import siwc_gateway as gw


def jwt(claims):
    return 'eyJ9.' + base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip('=') + '.test'


def tokens(account_id='test-account'):
    return {'access_token': jwt({'exp': int(gw.now()) + 4000}), 'refresh_token': 'initial-rt',
            'id_token': jwt({'email': 'test@example.invalid', 'https://api.openai.com/auth': {
                'chatgpt_account_id': account_id, 'chatgpt_plan_type': 'plus'}}), 'expires_in': 5000}


def sse_response(*events):
    resp = io.BytesIO(b''.join(b'data: ' + json.dumps(e).encode() + b'\n\n' for e in events))
    resp.headers = {}
    return resp


class CaptureHandler:
    def __init__(self):
        self.frames = []
        self.headers = HTTPMessage()
        self.wfile = io.BytesIO()

    def send_response(self, *args):
        pass

    def send_header(self, *args):
        pass

    def end_headers(self):
        pass

    def sse_write(self, obj):
        self.frames.append(obj)


class GatewayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Path(temp.name) / 'credentials.json'
        state = {'accounts': [], 'pending_logins': {}, 'rr_index': 0, 'api_key': 'test'}
        fake = patch.multiple(gw, CRED_PATH=str(self.store), STATE=state, REFRESH_LOCKS={},
                              ROUTES=gw.SessionRoutes())
        fake.start()
        self.addCleanup(fake.stop)

    def test_legacy_state_migrates_without_resetting(self):
        legacy = {'id': 'acct1', 'tokens': tokens(), 'requests': 20, 'failures': 3}
        self.store.write_text(json.dumps({'accounts': [legacy], 'api_key': 'unchanged'}))
        state = gw.load_state()
        self.assertEqual(state['api_key'], 'unchanged')
        self.assertEqual(state['accounts'][0]['type'], 'siwc')
        self.assertEqual(state['accounts'][0]['successes'], 17)
        self.assertEqual(state['accounts'][0]['tokens'], legacy['tokens'])

    def test_login_and_token_forms_for_both_types(self):
        for kind in gw.ACCOUNT_TYPES:
            with self.subTest(kind=kind):
                codex = kind == 'codex'
                pending = gw.login_new(kind)
                url = urlsplit(pending['authorize_url'])
                q = {k: v[0] for k, v in parse_qs(url.query).items()}
                redirect = gw.CODEX_REDIRECT_URI if codex else gw.REDIRECT_URI
                cid = gw.CODEX_CLIENT_ID if codex else 'oaiapp_test'
                self.assertEqual(url.path, '/oauth/authorize' if codex else '/api/accounts/authorize')
                self.assertEqual(q['redirect_uri'], redirect)
                self.assertEqual(q['code_challenge_method'], 'S256')
                self.assertEqual(q['state'], pending['state'])
                if codex:
                    self.assertEqual(q['client_id'], gw.CODEX_CLIENT_ID)
                    self.assertEqual(q['scope'], 'openid email profile offline_access')
                    self.assertEqual(q['prompt'], 'login')
                    self.assertEqual(q['id_token_add_organizations'], 'true')
                    self.assertEqual(q['codex_cli_simplified_flow'], 'true')
                    self.assertNotIn('resource', q)
                else:
                    self.assertEqual(q['client_id'], 'dynamic_agent_client')
                    self.assertEqual(q['resource'], gw.RESOURCE)
                callback = redirect + '?code=mock-code&state=' + q['state']
                if not codex:
                    callback += '&client_id=' + cid
                with patch.object(gw, 'http_req', return_value=(200, {}, json.dumps(tokens()).encode())) as exchange, patch.object(gw, 'fetch_models'):
                    response = gw.login_submit(callback)
                    self.assertEqual(response['account']['type'], kind)
                    self.assertEqual(response['account']['account_id'], 'test-account')
                    self.assertEqual(response['account']['plan'], 'plus')
                    self.assertEqual(exchange.call_args.args, ('POST', gw.CODEX_TOKEN_URL if codex else gw.TOKEN_URL))
                    form = exchange.call_args.kwargs['form']
                    verifier = form.pop('code_verifier')
                    expected = {'grant_type': 'authorization_code', 'client_id': cid,
                                'redirect_uri': redirect, 'code': 'mock-code'}
                    if not codex:
                        expected['resource'] = gw.RESOURCE
                    self.assertEqual(form, expected)
                    self.assertEqual(q['code_challenge'], gw.b64url(hashlib.sha256(verifier.encode()).digest()))
                    with self.assertRaisesRegex(gw.ApiError, 'unknown or expired state'):
                        gw.login_submit(callback)
                    self.assertEqual(exchange.call_count, 1)

    def test_codex_import_uses_identity_not_shared_client_id(self):
        with patch.object(gw, 'fetch_models'):
            for id_ in ('first', 'second'):
                added = gw.import_account({'type': 'codex', 'id': id_, **tokens(id_)})
                self.assertEqual(added['account']['models'], ['gpt-6.2-sol'])
                self.assertEqual(added['account']['models_source'], 'fallback')
            with self.assertRaisesRegex(gw.ApiError, 'already added'):
                gw.import_account({'type': 'codex', **tokens('first')})
            with self.assertRaisesRegex(gw.ApiError, 'ID already exists'):
                gw.import_account({'type': 'codex', 'id': 'first', **tokens('third')})
            with self.assertRaisesRegex(gw.ApiError, 'missing chatgpt_account_id'):
                gw.import_account({'type': 'codex', 'access_token': 'at', 'refresh_token': 'rt'})

    def test_siwc_astra_session_header(self):
        gw.new_account(tokens(), 'oaiapp_test')
        model = 'gpt-6.3-astra'
        key = '01234567-89ab-7def-8123-456789abcdef'
        done = {'type': 'response.completed', 'response': {'status': 'completed', 'output': []}}
        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response(done)) as send:
            for m, value, expected in [(model, key, key), ('other', key, None), (model, None, None),
                                       (model, key + '\r\nX-Bad: 1', None), (model, 42, None)]:
                with self.subTest(model=m, key=value):
                    body = {'model': m, 'messages': [{'role': 'user', 'content': 'test'}], 'stream': True}
                    if value is not None:
                        body['prompt_cache_key'] = value
                    gw.Handler.handle_chat(CaptureHandler(), body)
                    req = send.call_args.args[0]
                    self.assertEqual(req.get_header('Session_id'), expected)
                    self.assertEqual(json.loads(req.data).get('prompt_cache_key'), value)

    def test_codex_headers_carry_stable_session_id_for_prompt_cache(self):
        codex = gw.new_account(tokens('cache-acct'), 'codex-client', None, account_type='codex')
        siwc = gw.new_account(tokens('siwc-acct'), 'oaiapp_x', None, account_type='siwc')
        h1, h2 = gw.upstream_headers(codex), gw.upstream_headers(codex)
        self.assertEqual(h1['session_id'], h2['session_id'])
        self.assertEqual(h1['session_id'],
                         str(uuid.uuid5(uuid.NAMESPACE_URL, 'siwc-gateway:' + codex['id'])))
        self.assertNotIn('session_id', gw.upstream_headers(siwc))

    def test_refresh_session_ended_queues_relogin(self):
        a = gw.new_account(tokens(), gw.CODEX_CLIENT_ID, account_type='codex')
        body = b'{"error":{"message":"Your session has ended. Please log in again."}}'
        with patch.object(gw, 'http_req', return_value=(401, {}, body)):
            self.assertFalse(gw.refresh_account(a, force=True))
        self.assertEqual(a['status'], 'relogin')
        self.assertFalse(gw.ensure_fresh(a))
        self.assertEqual(gw.RELOGIN_QUEUE.get_nowait(), a['id'])
        self.assertIn('relogin_queued', [e['kind'] for e in gw.load_state()['events']])

    def test_relogin_replaces_tokens_in_place(self):
        a = gw.new_account(tokens('same-id'), gw.CODEX_CLIENT_ID, acct_id='acct9',
                           account_type='codex')
        a['status'] = 'relogin'
        pend = gw.login_new('codex')
        cb = f"http://localhost:1455/auth/callback?code=c1&state={pend['state']}"
        newtok = tokens('same-id')
        newtok['refresh_token'] = 'rotated-rt'
        with patch.object(gw, 'find_relogin_secrets',
                          return_value=('test@example.invalid', 'pw', 'secret', None)), \
             patch.object(gw, 'run_relogin_browser', return_value=cb), \
             patch.object(gw, 'http_req', return_value=(200, {}, json.dumps(newtok).encode())), \
             patch.object(gw, 'fetch_models'):
            gw.repair_account('acct9')
        self.assertEqual(a['status'], 'ok')
        self.assertEqual(a['tokens']['refresh_token'], 'rotated-rt')
        self.assertEqual(a['id'], 'acct9')
        self.assertEqual(len(gw.STATE['accounts']), 1)
        self.assertIn('relogin_ok', [e['kind'] for e in gw.load_state()['events']])

    def test_codex_quota_summary_and_profile(self):
        a = gw.new_account(tokens(), gw.CODEX_CLIENT_ID, account_type='codex')
        wham = {"plan_type": "plus", "rate_limit": {"allowed": True, "limit_reached": False,
                "primary_window": {"used_percent": 12, "limit_window_seconds": 18000,
                                   "reset_at": 1797103496},
                "secondary_window": {"used_percent": 2, "limit_window_seconds": 604800,
                                     "reset_at": 1797662019}},
                "credits": {"balance": "0"},
                "model_usage": {"gpt-6-astra": {"available": True},
                                "gpt-6-sol": {"available": False}}}
        me = {"object": "user", "name": "T T", "country": "US", "region": "California",
              "created": 1796228392, "phone_number": "+18653076016"}

        def get(method, url, **kw):
            return (200, {}, json.dumps(wham if url.endswith('/wham/usage') else me).encode())

        with patch.object(gw, 'http_req', side_effect=get), \
             patch.object(gw, 'ensure_fresh', return_value=True):
            q = gw.probe_quota(a)
        s = q['summary']
        self.assertEqual(s['primary']['used_percent'], 12)
        self.assertEqual(s['primary']['reset_at'], 1797103496)
        self.assertEqual(s['secondary']['used_percent'], 2)
        self.assertEqual(s['models_unavailable'], ['gpt-6-sol'])
        self.assertEqual([m['id'] for m in s['models'] if not m['available']], ['gpt-6-sol'])
        self.assertFalse(s['spend_reached'])
        self.assertEqual(s['profile']['phone'], '+18****6016')
        self.assertEqual(s['profile']['country'], 'US')
        self.assertEqual(gw.acct_summary(a)['quota_summary']['primary']['used_percent'], 12)

    def test_profile_only_is_not_a_successful_quota_probe(self):
        acct = self.add_codex('codex')
        with patch.object(gw, 'http_req', side_effect=[(401, {}, b'{}'), (200, {}, b'{"object":"user"}')]):
            q = gw.probe_quota(acct)
        self.assertFalse(q['available'])
        self.assertIsNone(q['summary'])
        self.assertEqual(gw.admin_status()['accounts'][0]['quota']['sources'][gw.CHATGPT_API+'/wham/usage']['status'], 401)

    def test_refresh_persists_rotated_token_and_preserves_unrotated(self):
        codex = gw.new_account(tokens(), gw.CODEX_CLIENT_ID, account_type='codex')
        siwc = gw.new_account(tokens(), 'oaiapp_test')
        with patch.object(gw, 'http_req', side_effect=(
                (200, {}, b'{"access_token":"new-codex-at","refresh_token":"new-codex-rt","expires_in":900}'),
                (200, {}, b'{"access_token":"new-siwc-at","expires_in":700}'))) as exchange:
            self.assertTrue(gw.refresh_account(codex, force=True))
            self.assertTrue(gw.refresh_account(siwc, force=True))
        for call, url, cid, extra in (
                (exchange.call_args_list[0], gw.CODEX_TOKEN_URL, gw.CODEX_CLIENT_ID, {'scope': 'openid profile email'}),
                (exchange.call_args_list[1], gw.TOKEN_URL, 'oaiapp_test', {'resource': gw.RESOURCE})):
            self.assertEqual(call.args, ('POST', url))
            self.assertEqual(call.kwargs['form'], {'grant_type': 'refresh_token', 'client_id': cid,
                                                  'refresh_token': 'initial-rt', **extra})
        persisted = gw.load_state()['accounts']
        self.assertEqual(persisted[0]['tokens']['refresh_token'], 'new-codex-rt')
        self.assertEqual(persisted[0]['account_id'], 'test-account')
        self.assertEqual(persisted[1]['tokens']['refresh_token'], 'initial-rt')
        if os.name != 'nt':
            self.assertEqual(self.store.stat().st_mode & 0o777, 0o600)

    def test_stale_401s_share_one_rotating_refresh(self):
        a = gw.new_account(tokens(), gw.CODEX_CLIENT_ID, account_type='codex')
        old = a['tokens']['access_token']
        with patch.object(gw, 'http_req', return_value=(200, {}, b'{"access_token":"new-at","refresh_token":"new-rt"}')) as exchange:
            with ThreadPoolExecutor(max_workers=4) as pool:
                self.assertTrue(all(pool.map(lambda _: gw.refresh_account(a, force=True, stale_token=old), range(8))))
            exchange.assert_called_once()

    def test_codex_empty_catalog_keeps_siwc_fallback(self):
        siwc = gw.new_account(tokens(), 'oaiapp_test')
        siwc['models'] = [{'slug': 'gpt-6.2-sol', 'context_window': 256000}]
        codex = gw.new_account(tokens(), gw.CODEX_CLIENT_ID, account_type='codex')
        with patch.object(gw, 'http_req', return_value=(200, {}, b'{"models":[]}')) as get:
            gw.fetch_models(codex)
            gw.fetch_models(codex)
            self.assertEqual(get.call_count, 1)
            self.assertEqual(get.call_args.args, ('GET', gw.CODEX_API + '/models?client_version=' + gw.CODEX_CATALOG_VERSION))
            self.assertEqual(get.call_args.kwargs['headers']['chatgpt-account-id'], 'test-account')
        self.assertEqual(gw.acct_summary(codex)['models_source'], 'siwc')
        self.assertEqual(gw.aggregate_catalog([codex, siwc])[0]['context_window'], 256000)

    def test_codex_first_sticky_and_fallback_to_siwc(self):
        first = gw.new_account(tokens(), 'oaiapp_test', acct_id='acct1')
        gw.new_account(tokens(), gw.CODEX_CLIENT_ID, acct_id='acct3', account_type='codex')
        event = {'type': 'response.completed', 'response': {'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': 'ok'}]}]}}
        calls = []
        rate_limited = False

        def get(req, timeout):
            calls.append(req)
            if rate_limited and req.full_url.startswith(gw.CODEX_API):
                raise HTTPError(req.full_url, 429, 'rate limited', {'Retry-After': '20'}, io.BytesIO(b'test 429'))
            return sse_response(event)

        model = 'gpt-6.2-sol'
        payload = {'model': model, 'input': [{'role': 'user', 'content': 'test'}],
                   'store': False, 'stream': True, 'reasoning_effort': 'low'}

        def check_account(expected):
            a, resp = gw.open_upstream(payload)
            self.assertEqual(a['id'], expected)
            self.assertEqual(gw.aggregate_chat(model, resp)['choices'][0]['message']['content'], 'ok')

        stamp = gw.now()
        with patch.object(gw, 'upstream_open', side_effect=get), patch.object(gw, 'now', return_value=stamp):
            # Codex wins even though rr_index points at the siwc account.
            check_account('acct3')
            check_account('acct3')
            rate_limited = True
            check_account('acct1')
            self.assertEqual(first['cooldown_until'], 0)
            codex_acct = gw.find_account('acct3')
            self.assertEqual(codex_acct['cooldown_until'], stamp + 20)
            self.assertEqual(gw.load_state()['rr_index'], 0)
            # While codex cools, siwc stays sticky.
            check_account('acct1')
            # Recovered codex takes traffic back: cache lives there.
            rate_limited = False
            codex_acct['cooldown_until'] = 0
            check_account('acct3')

        self.assertEqual(len(calls), 6)
        for req, codex in zip(calls, (True, True, True, False, False, True)):
            self.assertEqual(req.full_url, (gw.CODEX_API if codex else gw.API_BASE) + '/responses')
            headers = {k.lower(): v for k, v in req.header_items()}
            self.assertEqual(headers.get('chatgpt-account-id'), 'test-account' if codex else None)
            self.assertEqual(headers.get('user-agent'), 'codex_cli_rs/0.50.0' if codex else None)
            self.assertEqual(headers.get('originator'), 'codex_cli_rs' if codex else None)
            self.assertEqual(bool(headers.get('session_id')), codex)
            self.assertEqual(json.loads(req.data)['reasoning'], {'effort': 'low'})
            self.assertNotIn('reasoning_effort', json.loads(req.data))

    def add_codex(self, name):
        return gw.new_account(tokens(name), gw.CODEX_CLIENT_ID, acct_id=name, account_type='codex')

    def routed_account(self, key, model='test'):
        acct, resp = gw.open_upstream({'model': model, 'prompt_cache_key': key})
        resp.close()
        return acct

    def test_cached_quota_skips_exhausted_pin_until_its_own_reset(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        stamp = gw.now()
        summary = {'allowed': True, 'limit_reached': False,
                   'primary': {'used_percent': 97, 'reset_at': stamp + 3600},
                   'secondary': {'used_percent': 43, 'reset_at': stamp + 604800}}
        first['quota'] = {'checked_at': stamp, 'summary': summary}
        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response()) as send:
            self.assertIs(self.routed_account('sticky'), first)
            summary.update(allowed=False, limit_reached=True)
            summary['primary']['used_percent'] = 100
            self.assertIs(self.routed_account('sticky'), second)
            self.assertIs(self.routed_account(None), second)
            self.assertEqual(send.call_count, 3)
            self.assertFalse(gw.available(first, stamp + 61))
            self.assertTrue(gw.available(first, stamp + 3600))
            self.assertEqual(gw.acct_summary(first)['cooldown_until'], stamp + 3600)
            summary['secondary']['used_percent'] = 100
            self.assertFalse(gw.available(first, stamp + 3600))
            summary.update(allowed=True, limit_reached=False)
            self.assertTrue(gw.available(first, stamp))
            self.assertIs(self.routed_account('sticky'), second)

    def test_model_only_limit_and_missing_reset_expire_without_blocking_other_models(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        stamp = gw.now()
        item = {'id': 'busy', 'available': False, 'available_at': '2030-01-01T00:00:00Z'}
        summary = {'models': [item], 'allowed': True}
        first['quota'] = {'checked_at': stamp, 'summary': summary}
        self.assertEqual(gw.quota_until(first, 'busy'), 1893456000)
        self.assertTrue(gw.available(first, 1893456000, 'busy'))
        item['available_at'] = 'unknown'
        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response()):
            self.assertIs(self.routed_account('abc', 'other'), first)
            self.assertIs(self.routed_account('abc', 'busy'), second)
        self.assertTrue(gw.available(first, stamp + gw.QUOTA_EVERY, 'busy'))
        summary.update(allowed=False, limit_reached=True)
        self.assertFalse(gw.available(first, stamp + 1, 'other'))
        self.assertTrue(gw.available(first, stamp + gw.QUOTA_EVERY, 'other'))

    def test_http_limit_honors_reset_and_never_shortens_existing_cooldown(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        stamp = gw.now()
        body = json.dumps({'error': {'type': 'usage_limit_reached', 'resets_at': stamp + 3000}}).encode()
        failure = HTTPError('mock', 429, 'limit', {'Retry-After': '10'}, io.BytesIO(body))
        with patch.object(gw, 'upstream_open', side_effect=[failure, sse_response()]), \
             patch.object(gw, 'now', return_value=stamp):
            self.assertIs(self.routed_account('abc'), second)
            gw.set_cooldown(first, 30, 'later failure')
            self.assertEqual(first['cooldown_until'], stamp + 3000)
            self.assertEqual(gw.limit_delay('bad date'), 60)
            self.assertEqual(gw.limit_delay('15'), 15)
            self.assertEqual(gw.limit_delay(error={'type': 'usage_limit_reached'}), 600)

    def test_sessions_distribute_then_stick_across_models_and_legacy_traffic(self):
        gw.new_account(tokens(), 'oaiapp_backup')
        first, second = self.add_codex('first'), self.add_codex('second')
        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response()):
            self.assertIs(self.routed_account('session-A'), first)
            self.assertIs(self.routed_account('session-B'), second)
            self.assertEqual(gw.STATE['rr_index'], 0)
            self.assertIs(self.routed_account(None), first)
            self.assertIs(self.routed_account('session-B', 'other-model'), second)
            self.assertIs(self.routed_account('session-A'), first)
            self.assertIs(self.routed_account('   '), first)
        self.assertEqual(len(gw.ROUTES.bindings), 2)
        self.assertNotIn('session-', self.store.read_text())
        self.assertNotIn('session-', repr(gw.ROUTES.bindings))

    def test_simultaneous_turns_reserve_before_network_io(self):
        self.add_codex('first')
        self.add_codex('second')
        ready = threading.Barrier(4, timeout=5)

        def respond(req, timeout):
            ready.wait()
            return sse_response()

        with patch.object(gw, 'upstream_open', side_effect=respond), ThreadPoolExecutor(4) as pool:
            a, b, c, d = pool.map(self.routed_account, ('same', 'different', 'same', 'different'))
        self.assertIs(a, c)
        self.assertIs(b, d)
        self.assertIsNot(a, b)

    def test_session_failover_sticks_after_codex_recovers_and_other_sessions_are_independent(self):
        backup = gw.new_account(tokens(), 'oaiapp_backup')
        first, second = self.add_codex('first'), self.add_codex('second')

        def limited(req, timeout):
            if req.get_header('Chatgpt-account-id') == first['account_id']:
                raise HTTPError('mock', 429, 'limited', {'Retry-After': '60'}, io.BytesIO())
            return sse_response()

        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response()) as get:
            self.assertIs(self.routed_account('A'), first)
            self.assertIs(self.routed_account('B'), second)
            get.side_effect = limited
            self.assertIs(self.routed_account('A'), second)
            get.side_effect = lambda *a, **kw: sse_response()
            first['cooldown_until'] = 0
            self.assertIs(self.routed_account('A'), second)
            first['status'] = 'relogin'
            second['status'] = 'disabled'
            self.assertIs(self.routed_account('A'), backup)
            first['status'] = second['status'] = 'ok'
            self.assertIs(self.routed_account('A'), backup)
            self.assertIs(self.routed_account('B'), second)
            self.assertIs(self.routed_account('new'), first)
        self.assertEqual(gw.STATE['rr_index'], 0)

    def test_session_removal_expiry_and_lru_do_not_reuse_stale_bindings(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        gw.ROUTES = gw.SessionRoutes(capacity=2, ttl=10)
        a, b, c = [gw.session_route({'prompt_cache_key': k}) for k in 'ABC']
        with patch.object(gw.time, 'monotonic', return_value=10) as clock:
            self.assertIs(gw.account_order(a)[0], first)
            self.assertIs(gw.account_order(b)[0], second)
            clock.return_value = 15
            self.assertIs(gw.account_order(a)[0], first)
            gw.account_order(c)
            self.assertEqual(list(gw.ROUTES.bindings), [a.key, c.key])
            gw.remove_account(first['id'])
            self.assertFalse(gw.ROUTES.owns(a))
            self.add_codex('first')
            clock.return_value = 25
            self.assertIs(gw.account_order(a)[0], second)
            self.assertEqual(list(gw.ROUTES.bindings), [a.key])

    def test_session_headers_and_chat_key_share_response_affinity_not_upstream_headers(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        handler = CaptureHandler()
        handler.headers['Session-Id'] = 'other'
        done = {'type': 'response.completed', 'response': {'status': 'completed', 'output': []}}
        body = {'model': 'test', 'input': 'hello', 'stream': True, 'prompt_cache_key': 'pi',
                'reasoning': {'effort': 'max', 'summary': 'auto'}, 'include': ['reasoning.encrypted_content']}
        with patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response(done)) as get:
            gw.Handler.handle_responses(handler, body)
            req = get.call_args.args[0]
            self.assertEqual(json.loads(req.data), dict(body, store=False, input=[{'role': 'user', 'content': 'hello'}]))
            self.assertEqual(req.get_header('Session_id'), gw.upstream_headers(first)['session_id'])
            self.assertIs(self.routed_account('other'), second)
            gw.Handler.handle_responses(handler, {'model': 'test', 'input': 'hello', 'stream': True})
            self.assertEqual(get.call_args.args[0].get_header('Chatgpt-account-id'), second['account_id'])
            cache = {'prompt_cache_key': 'pi', 'prompt_cache_retention': 'in_memory',
                     'prompt_cache_options': {'comparison_response_id': 'prev'}}
            gw.Handler.handle_chat(handler, {'model': 'test', 'messages': [{'role': 'user', 'content': 'hi'}],
                                            'stream': True, **cache})
            req = get.call_args.args[0]
            self.assertEqual(req.get_header('Chatgpt-account-id'), first['account_id'])
            self.assertEqual({k: json.loads(req.data)[k] for k in cache}, cache)
            self.assertEqual(req.get_header('Session_id'), gw.upstream_headers(first)['session_id'])
        self.assertEqual(gw.session_route({}, {'x-session-id': 'pi'}).key, gw.session_route(body).key)
        self.assertIsNone(gw.session_route({'prompt_cache_key': 1}, {'x-client-request-id': 'unique'}))
        prefix = 'p' * 64
        self.assertNotEqual(gw.session_route({'prompt_cache_key': prefix}, {'session-id': prefix + 'a'}).key,
                            gw.session_route({'prompt_cache_key': prefix}, {'session-id': prefix + 'b'}).key)

    def test_streaming_responses_preserve_wire_bytes_and_move_only_failed_session(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        body = {'model': 'test', 'input': 'hello', 'stream': True, 'prompt_cache_key': 'pi'}
        raw = (b': ping\r\n\r\nevent: response.reasoning_summary_text.delta\r\n'
               b'data: {"type":"response.reasoning_summary_text.delta","delta":"summary"}\r\n\r\n'
               b'data: {"type":"response.failed","response":{"error":{"message":"quota exceeded"}}}\n\n'
               b'data: [DONE]\n\n')
        resp = io.BytesIO(raw)
        resp.headers = {}
        handler = CaptureHandler()
        with patch.object(gw, 'upstream_open', return_value=resp) as get:
            gw.Handler.handle_responses(handler, body)
            get.assert_called_once()
        self.assertEqual(handler.wfile.getvalue(), raw)
        self.assertTrue(resp.closed)
        self.assertEqual((first['successes'], first['failures']), (0, 1))
        self.assertGreater(first['cooldown_until'], gw.now())
        first['cooldown_until'] = 0
        self.assertIs(gw.account_order(gw.session_route(body))[0], second)
        self.assertIs(gw.account_order(None)[0], first)

    def test_late_error_cannot_displace_a_new_reservation_even_on_same_account(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        body = {'prompt_cache_key': 'pi'}
        stale, newer = gw.session_route(body), gw.session_route(body)
        self.assertIs(gw.account_order(stale)[0], first)
        first['status'] = 'disabled'
        self.assertIs(gw.account_order(gw.session_route(body))[0], second)
        first['status'], second['status'] = 'ok', 'disabled'
        self.assertIs(gw.account_order(newer)[0], first)
        second['status'] = 'ok'
        gw.note_failure(first, session=stale)
        self.assertIs(gw.account_order(gw.session_route(body))[0], first)

    def test_client_cancel_does_not_move_session_or_leak_response(self):
        first = self.add_codex('first')
        self.add_codex('second')
        body = {'model': 'test', 'input': 'hello', 'stream': True, 'prompt_cache_key': 'pi'}
        for at_headers in (True, False):
            handler = CaptureHandler()
            resp = sse_response({'type': 'response.output_text.delta', 'delta': 'hello'})
            target, name = (handler, 'end_headers') if at_headers else (handler.wfile, 'write')
            with patch.object(gw, 'upstream_open', return_value=resp), \
                 patch.object(target, name, side_effect=BrokenPipeError):
                gw.Handler.handle_responses(handler, body)
            self.assertTrue(resp.closed)
            self.assertEqual(first['failures'], 0)
            self.assertIs(gw.account_order(gw.session_route(body))[0], first)

    def test_usage_counts_received_terminal_even_if_forwarding_disconnects(self):
        account = self.add_codex('first')
        handler = CaptureHandler()
        event = {'type': 'response.incomplete', 'response': {'status': 'incomplete',
                 'usage': {'input_tokens': 20, 'output_tokens': 3}}}
        with patch.object(gw, 'upstream_open', return_value=sse_response(event)), \
             patch.object(handler.wfile, 'write', side_effect=BrokenPipeError):
            gw.Handler.handle_responses(handler, {'model': 'gpt-6', 'input': 'hello', 'stream': True})
        self.assertEqual((account['successes'], account['failures']), (1, 0))
        self.assertEqual(gw.admin_status()['usage_total']['overall']['total']['total_tokens'], 23)

    def test_truncated_stream_fails_without_replaying_and_complete_stream_stops_at_done(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        body = {'model': 'test', 'input': 'hello', 'stream': True, 'prompt_cache_key': 'pi'}

        class BrokenStream(io.BytesIO):
            headers = {}

            def __iter__(self):
                yield b': keep-alive\n\n'
                raise IncompleteRead(b'')

        handler = CaptureHandler()
        with patch.object(gw, 'upstream_open', return_value=BrokenStream()) as get:
            gw.Handler.handle_responses(handler, body)
            get.assert_called_once()
        self.assertEqual(first['failures'], 1)
        raw = b'data: {"type":"response.completed","response":{}}\n\ndata: [DONE]\n\n'
        resp = io.BytesIO(raw + b'after DONE\n')
        resp.headers = {}
        handler = CaptureHandler()
        with patch.object(gw, 'upstream_open', return_value=resp):
            gw.Handler.handle_responses(handler, body)
        self.assertEqual(handler.wfile.getvalue(), raw)
        # An interruption alone isn't evidence that the account needs replacing.
        self.assertEqual((first['successes'], second['successes']), (1, 0))

    def test_ambiguous_post_and_non_account_errors_do_not_replay_or_rotate(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        for error in [TimeoutError(), ConnectionResetError(),
                      *(HTTPError('mock', code, 'error', {}, io.BytesIO(b'error')) for code in (404, 422, 500, 504))]:
            with self.subTest(error=error), patch.object(gw, 'upstream_open', side_effect=error) as send:
                with self.assertRaises(gw.ApiError):
                    self.routed_account('warm')
                send.assert_called_once()
                self.assertFalse(gw.ROUTES.in_flight)
                self.assertFalse(first['cooldown_until'])
                self.assertIs(gw.account_order(gw.session_route({'prompt_cache_key': 'warm'}))[0], first)
        self.assertEqual(second['failures'], 0)

    def test_sse_schema_failure_keeps_pin_but_explicit_limit_code_rebinds(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        stamp = gw.now()
        body = {'model': 'test', 'input': 'hello', 'stream': True, 'prompt_cache_key': 'warm'}
        for code, expected in [('context_length_exceeded', first), ('usage_limit_reached', second)]:
            error = {'code': code, 'message': 'request refused', 'resets_at': stamp + 3600}
            event = {'type': 'response.failed', 'response': {'error': error}}
            with patch.object(gw, 'now', return_value=stamp), patch.object(
                    gw, 'upstream_open', return_value=sse_response(event)) as send:
                gw.Handler.handle_responses(CaptureHandler(), body)
                send.assert_called_once()
                self.assertIs(gw.account_order(gw.session_route(body))[0], expected)
        self.assertEqual(first['cooldown_until'], stamp + 3600)
        self.assertFalse(gw.admin_status()['usage_5h']['overall'])
        self.assertFalse(gw.admin_status()['usage_total']['overall'])

    def test_upstream_413_keeps_session_and_does_not_replay_or_cool_down(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        with patch.object(gw, 'upstream_open', return_value=sse_response()):
            self.assertIs(self.routed_account('pi'), first)
        error = HTTPError('mock', 413, 'too large', {},
                          io.BytesIO(b'{"error":{"message":"image payload too large"}}'))
        with patch.object(gw, 'upstream_open', side_effect=error) as send:
            with self.assertRaisesRegex(gw.ApiError, 'image payload too large') as caught:
                self.routed_account('pi')
            self.assertEqual((caught.exception.code, caught.exception.etype), (413, 'upstream_error'))
            send.assert_called_once()
        for account in (first, second):
            self.assertFalse(account.get('cooldown_until'))
            self.assertFalse(account.get('failures'))
        with patch.object(gw, 'upstream_open', return_value=sse_response()):
            self.assertIs(self.routed_account('pi'), first)

    def test_local_save_failure_cannot_retry_open_post(self):
        self.add_codex('first')
        self.add_codex('second')
        resp = sse_response()
        with patch.object(gw, 'upstream_open', return_value=resp) as get, \
             patch.object(gw, 'save_state', side_effect=OSError('disk error')):
            with self.assertRaisesRegex(OSError, 'disk error'):
                self.routed_account('pi')
            get.assert_called_once()
        self.assertTrue(resp.closed)

    def test_late_failure_and_removing_another_account_keep_the_preferred_one(self):
        first, second, third = [gw.new_account(tokens(), f'oaiapp_test{i}') for i in range(3)]
        gw.STATE['rr_index'] = 2
        gw.note_failure(first)
        self.assertEqual(first['failures'], 1)
        self.assertEqual(gw.STATE['rr_index'], 2)

        gw.remove_account(first['id'])
        self.assertIs(gw.STATE['accounts'][gw.STATE['rr_index']], third)
        gw.remove_account(third['id'])
        self.assertIs(gw.STATE['accounts'][gw.STATE['rr_index']], second)

    def test_nonstream_quota_error_cools_account_without_replaying_request(self):
        first = gw.new_account(tokens(), 'oaiapp_first')
        backup = gw.new_account(tokens(), 'oaiapp_backup')
        cases = (
            (gw.Handler.handle_chat, {'model': 'test', 'messages': [{'role': 'user', 'content': 'test'}]}),
            (gw.Handler.handle_responses, {'model': 'test', 'input': 'test'}),
        )
        stamp = gw.now()
        message = 'Subscription Sharing usage limit reached'
        event = {'type': 'response.failed', 'response': {'error': {'message': message}}}
        for handle, body in cases:
            with self.subTest(endpoint=handle.__name__), patch.object(gw, 'now', return_value=stamp):
                gw.STATE['rr_index'] = 0
                first['cooldown_until'] = 0
                with patch.object(gw, 'upstream_open', return_value=sse_response(event)) as get:
                    with self.assertRaisesRegex(gw.ApiError, message):
                        handle(CaptureHandler(), body)
                    get.assert_called_once()
                self.assertEqual(first['cooldown_until'], stamp + 600)
                self.assertEqual(first['last_error'], message)
                self.assertEqual(gw.load_state()['rr_index'], 1)
                with patch.object(gw, 'upstream_open', return_value=sse_response()):
                    a, resp = gw.open_upstream({'model': 'test'})
                    resp.close()
                self.assertIs(a, backup)

    def test_usage_aggregates_real_terminals_and_distinguishes_switches_and_tiers(self):
        first, second = self.add_codex('first'), self.add_codex('second')
        handler = CaptureHandler()
        sent = []
        handler._send = lambda code, obj: sent.append((code, obj))
        base = {'model': 'gpt-6.3-astra', 'prompt_cache_key': 'private-session', 'service_tier': 'priority'}
        chat = dict(base, messages=[{'role': 'user', 'content': 'private-text'}])
        responses = dict(base, input='private-text')

        def terminal(n, cached=None, tier='default'):
            usage = {'input_tokens': n, 'output_tokens': 40, 'output_tokens_details': {'reasoning_tokens': 11}}
            if cached is not None:
                usage['input_tokens_details'] = {'cached_tokens': cached}
            return {'type': 'response.completed', 'response': {'id': 'private-id', 'output': [],
                    'status': 'completed', 'usage': usage, 'service_tier': tier}}

        # The Chat client didn't request a usage chunk. Still count upstream usage once.
        with patch.object(gw, 'upstream_open', side_effect=[sse_response(terminal(100, 0)),
                sse_response(terminal(1900, 1800)), sse_response(terminal(400)),
                sse_response(terminal(2500, 0, 'priority'), terminal(2500, 0, 'priority'))]):
            gw.Handler.handle_chat(handler, chat)
            gw.Handler.handle_chat(handler, dict(chat, stream=True))
            gw.Handler.handle_responses(handler, responses)
            first['cooldown_until'] = gw.now() + 600
            gw.Handler.handle_responses(handler, dict(responses, stream=True))
        self.assertEqual([code for code, _ in sent], [200, 200])
        self.assertEqual(sent[0][1]['usage'], {'prompt_tokens': 100, 'completion_tokens': 40, 'total_tokens': 140,
                         'completion_tokens_details': {'reasoning_tokens': 11},
                         'prompt_tokens_details': {'cached_tokens': 0}})
        usage = gw.admin_status()['usage_5h']
        stats = usage['overall']
        self.assertEqual(stats['total'], {'responses': 4, 'input_tokens': 4900, 'cached_tokens': 1800,
                         'measured_input_tokens': 4500, 'cache_reports': 3, 'output_tokens': 160,
                         'reasoning_tokens': 44, 'total_tokens': 5060, 'usage_reports': 4, 'cache_hits': 1,
                         'uncached_tokens': 2700, 'unreported_input_tokens': 400, 'cache_hit_percent': 40})
        lifetime = gw.admin_status()['usage_total']
        self.assertEqual(lifetime['overall'], stats)
        self.assertEqual(lifetime['accounts']['first']['total_tokens'], 2520)
        self.assertEqual(lifetime['accounts']['first']['cache_hit_percent'], 90)
        self.assertEqual(lifetime['accounts']['second']['total_tokens'], 2540)
        self.assertEqual(lifetime['accounts']['second']['cache_hit_percent'], 0)
        self.assertEqual(lifetime['providers']['codex'], stats['total'])
        self.assertEqual(lifetime['models']['gpt-6.3-astra'], stats['total'])
        self.assertEqual({k: row['responses'] for k, row in lifetime['cache'].items()},
                         {'hit': 1, 'miss': 2, 'unknown': 1})
        self.assertNotIn('cache_hit_percent', lifetime['cache']['unknown'])
        self.assertEqual(stats['same']['responses'], 2)
        self.assertEqual(stats['same']['measured_input_tokens'], 1900)
        self.assertEqual(stats['switched']['input_tokens'], 2500)
        self.assertEqual(stats['other']['responses'], 1)
        self.assertEqual(usage['channels']['codex:chat']['responses'], 2)
        self.assertEqual(usage['accounts'][second['id']]['responses'], 1)
        self.assertEqual(usage['tiers']['codex:priority:default']['responses'], 3)
        self.assertEqual(usage['tiers']['codex:priority:priority']['responses'], 1)
        self.assertNotIn('private-', json.dumps(gw.admin_status()))
        self.assertNotIn('usage_5h', gw.status_obj())
        self.assertNotIn('usage_total', gw.status_obj())
        self.assertNotIn('measured_input_tokens', self.store.read_text())
        gw.remove_account(first['id'])
        self.assertNotIn(first['id'], gw.admin_status()['usage_5h']['accounts'])

    def test_usage_survives_restart_without_reusing_removed_account_attribution(self):
        path = self.store.with_name('token_usage.json')
        gw.ROUTES.usage.load_totals(str(path))
        acct = self.add_codex('first')
        route = gw.session_route({'prompt_cache_key': 'private-session'})
        result = {'id': 'private-id', 'output': ['private-text'], 'service_tier': 'private-tier',
                  'usage': {'input_tokens': 100, 'output_tokens': 5, 'total_tokens': 105,
                            'input_tokens_details': {'cached_tokens': 80}}}
        gw.note_success(acct, route, 'private-model', 'responses', result)
        before = gw.admin_status()['usage_total']
        self.assertFalse(before['storage_error'])
        self.assertTrue(before['since'])
        saved = path.read_text()
        for text in ('private-', 'initial-rt', 'example.invalid', 'access_token', 'session'):
            self.assertNotIn(text, saved)
        self.assertNotIn('measured_input_tokens', self.store.read_text())
        if os.name != 'nt':
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

        gw.STATE = gw.load_state()
        gw.ROUTES = gw.SessionRoutes()
        gw.ROUTES.usage.load_totals(str(path))
        self.assertEqual(gw.admin_status()['usage_total'], before)
        self.assertFalse(gw.admin_status()['usage_5h']['overall'])
        old = gw.find_account('first')
        gw.remove_account('first')
        self.assertNotIn('first', path.read_text())
        new = gw.new_account(tokens(), 'oaiapp_new', acct_id='first')
        gw.note_success(old, route, 'gpt-6.3-astra', 'responses', {'usage': {'total_tokens': 7}})
        gw.note_success(new, None, 'gpt-6.3-astra', 'chat', {'usage': {'input_tokens': 12, 'output_tokens': 2}})
        restored = gw.UsageWindow(10)
        restored.load_totals(str(path))
        stats = restored.snapshot(cumulative=True)
        self.assertEqual(stats['since'], before['since'])
        self.assertEqual(stats['overall']['total']['total_tokens'], 126)
        self.assertEqual(stats['overall']['removed']['total_tokens'], 112)
        self.assertEqual(stats['accounts']['first']['total_tokens'], 14)
        self.assertEqual(stats['providers']['siwc'], stats['accounts']['first'])
        self.assertEqual(stats['providers']['codex'], stats['overall']['removed'])
        self.assertEqual(before['accounts']['first']['total_tokens'], 105)

    def test_usage_storage_failure_does_not_replace_history_or_fail_inference(self):
        path = self.store.with_name('token_usage.json')
        account = self.add_codex('first')
        path.write_text('broken history')
        with self.assertLogs(gw.log, 'WARNING'):
            gw.ROUTES.usage.load_totals(str(path))
        gw.note_success(account, None, 'gpt-6', 'chat', {'usage': {'total_tokens': 40}})
        stats = gw.admin_status()['usage_total']
        self.assertTrue(stats['storage_error'])
        self.assertEqual(stats['overall']['total']['total_tokens'], 40)
        self.assertEqual(path.read_text(), 'broken history')

        # A transient write error is retried on the next result, with both samples.
        path.unlink()
        meter = gw.UsageWindow(10)
        meter.load_totals(str(path))
        with self.assertLogs(gw.log, 'WARNING'), patch.object(gw, 'write_json', side_effect=OSError):
            meter.record(account, None, 'gpt-6', 'chat', {'usage': {'total_tokens': 30}})
        self.assertTrue(meter.snapshot(cumulative=True)['storage_error'])
        meter.record(account, None, 'gpt-6', 'chat', {'usage': {'total_tokens': 10}})
        self.assertFalse(meter.snapshot(cumulative=True)['storage_error'])
        restored = gw.UsageWindow(10)
        restored.load_totals(str(path))
        self.assertEqual(restored.snapshot(cumulative=True)['overall']['total']['total_tokens'], 40)

    def test_usage_keeps_missing_partial_and_zero_distinct(self):
        meter = gw.UsageWindow(10)
        acct = self.add_codex('first')
        for usage in (None, 'bad', {'input_tokens': True, 'output_tokens': -1, 'total_tokens': 2**53},
                      {'input_tokens': 80, 'total_tokens': 90}, {'total_tokens': 25},
                      {'output_tokens': 10, 'output_tokens_details': {'reasoning_tokens': 11}},
                      {'input_tokens': 0, 'input_tokens_details': {'cached_tokens': 0}, 'output_tokens': 0}):
            meter.record(acct, None, 'gpt-6', 'responses', {'usage': usage})
        total = meter.snapshot()['overall']['total']
        self.assertEqual((total['responses'], total['usage_reports'], total['partial_reports']), (7, 4, 3))
        self.assertEqual((total['total_tokens'], total['input_tokens'], total['output_tokens']), (125, 80, 10))
        self.assertEqual((total['cache_reports'], total['cached_tokens'], total['unreported_input_tokens']), (1, 0, 80))
        self.assertNotIn('reasoning_tokens', total)
        self.assertNotIn('cache_hit_percent', total)

    def test_usage_expires_bounds_history_and_skips_invalid_cache_reports(self):
        a = self.add_codex('first')
        meter = gw.UsageWindow(capacity=2)
        with patch.object(gw.time, 'monotonic', return_value=0) as clock:
            for i, value in enumerate((True, -1, 101, '50', None)):
                route = gw.session_route({'prompt_cache_key': str(i)})
                meter.record(a, route, 'test', 'responses', {'service_tier': 'private-tier', 'usage': {
                    'input_tokens': 100, 'input_tokens_details': {'cached_tokens': value}}}, ['private-tier'])
            self.assertEqual(len(meter.previous), 2)
            before = meter.snapshot()
            self.assertNotIn('private-tier', json.dumps(before))
            self.assertNotIn('cached_tokens', before['overall']['total'])
            self.assertEqual(before['overall']['total']['input_tokens'], 500)
            clock.return_value = 299 * 60
            meter.record(a, route, 'test', 'responses', {})
            self.assertEqual(meter.snapshot()['overall']['same']['responses'], 1)
            clock.return_value = 300 * 60
            self.assertEqual(meter.snapshot()['overall']['total'], {'responses': 1})
            clock.return_value += 300 * 60
            self.assertFalse(meter.snapshot()['overall'])
            self.assertFalse(meter.previous)
            self.assertEqual(meter.snapshot(cumulative=True)['overall']['total']['total_tokens'], 500)

    def test_stream_chat_finish_reason_matches_outcome(self):
        gw.new_account(tokens(), 'oaiapp_backup')
        cases = (
            ([{'type': 'response.completed', 'response': {'status': 'completed', 'output': []}}], 'stop', 0),
            ([{'type': 'response.incomplete', 'response': {'status': 'incomplete', 'output': []}}], 'length', 0),
            ([{'type': 'response.failed', 'response': {'error': {'message': 'boom'}}}], 'error', 0),
            ([{'type': 'error', 'error': {'message': 'usage limit reached'}}], 'error', 600),
            ([{'type': 'response.output_text.delta', 'delta': 'partial'}], 'error', 0),
        )
        stamp = gw.now()
        for i, (events, finish, cooldown) in enumerate(cases, 1):
            with self.subTest(case=i, finish=finish), patch.object(gw, 'now', return_value=stamp):
                acct = gw.new_account(tokens(), f'oaiapp_test{i}')
                gw.STATE['rr_index'] = i
                handler = CaptureHandler()
                gw.stream_chat(handler, 'gpt-6.2-sol', sse_response(*events), True, acct)
                self.assertEqual(handler.frames[-1]['choices'][0]['finish_reason'], finish)
                ok = finish != 'error'
                self.assertEqual(acct['successes'], 1 if ok else 0)
                self.assertEqual(acct['failures'], 0 if ok else 1)
                self.assertEqual(acct['cooldown_until'], stamp + cooldown if cooldown else 0)
                self.assertEqual(gw.load_state()['rr_index'], i if ok else 0)


if __name__ == '__main__':
    unittest.main()
