"""Offline native gateway tests: in-memory handler, credentials and upstream."""
import io
import json
import os
import subprocess
import sys
import unittest
from http.client import HTTPMessage, IncompleteRead
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import siwc_gateway as gw


MODEL = 'gpt-6.3-astra'
COMPACT = '/v1/responses/compact'
RESPONSES = '/v1/responses'
CHAT = '/v1/chat/completions'
BODY = {'model': MODEL, 'input': 'hello'}
DONE = b'data: {"type":"response.completed","response":{"output":[]}}\r\n\r\n'


def response(data):
    resp = io.BytesIO(data if isinstance(data, bytes) else json.dumps(data).encode())
    resp.headers = {}
    return resp


class NativeGatewayTests(unittest.TestCase):
    def setUp(self):
        self.codex, self.siwc = [dict(id='private-' + kind, type=kind, account_id='private-subject',
                                      tokens={'access_token': 'private-token'}, expires_at=gw.now() + 7200,
                                      models=[]) for kind in ('codex', 'siwc')]
        state = {'accounts': [self.siwc, self.codex], 'api_key': 'test', 'rr_index': 0}
        for p in (patch.multiple(gw, STATE=state, ROUTES=gw.SessionRoutes(), save_state=Mock()),
                  patch.object(gw, 'http_req', side_effect=AssertionError('unexpected HTTP'))):
            p.start()
            self.addCleanup(p.stop)
        p = patch.object(gw, 'upstream_open', side_effect=AssertionError('unexpected inference'))
        self.send = p.start()
        self.addCleanup(p.stop)

    def request(self, path, body=None, route=None, auth=True, length=None, status=200, single=False):
        h = gw.Handler.__new__(gw.Handler)
        h.path = path
        h.headers = HTTPMessage()
        h._send = Mock()
        if auth:
            h.headers['Authorization'] = 'Bearer test'
        if route is not None:
            h.headers['X-SIWC-Upstream'] = route
        if single:
            h.headers['X-SIWC-Single-Attempt'] = '1'
        if body is None:
            h.do_GET()
        else:
            data = json.dumps(body).encode()
            h.headers['Content-Length'] = str(length if length is not None else len(data))
            h.rfile = io.BytesIO(data)
            h.do_POST()
        h._send.assert_called_once()
        code, obj = h._send.call_args.args
        self.assertEqual(code, status, obj)
        return obj

    def test_stateless_computer_actions_and_screenshot_survive_both_routes(self):
        call = dict(type='computer_call', id='cu_test', call_id='call_test', status='completed',
                    actions=[dict(type='screenshot')])
        shot = dict(type='computer_call_output', call_id='call_test',
                    output=dict(type='computer_screenshot', detail='original', image_url='data:image/png;base64,AA=='))
        result = dict(id='resp_test', status='completed', output=[call])
        wire = ('data: ' + json.dumps(dict(type='response.completed', response=result)) + '\n\n').encode()
        self.send.side_effect = lambda *a, **kw: response(wire)
        for kind in ('codex', 'siwc'):
            body = dict(model=MODEL, input=[call, shot], tools=[dict(type='computer')], store=False, stream=False)
            self.assertEqual(self.request(RESPONSES, body, kind, single=True), result)
            self.assertEqual(json.loads(self.send.call_args.args[0].data), dict(body, stream=True))
        self.assertEqual(self.send.call_count, 2)

    def test_catalog_version_is_independent_of_user_agent(self):
        for version, expected in [('', '0.177.4'), ('1.2.3', '1.2.3'), ('1.2.3&key=test', None), ('1x2x3', None)]:
            result = subprocess.run([sys.executable, '-B', '-c', 'import siwc_gateway as g; print(g.CODEX_CATALOG_VERSION)'],
                                    cwd=os.path.dirname(os.path.abspath(gw.__file__)), capture_output=True, text=True,
                                    env={**os.environ, 'SIWC_CODEX_CATALOG_VERSION': version})
            if expected:
                self.assertEqual(result.stdout.strip(), expected, result.stderr)
            else:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('SIWC_CODEX_CATALOG_VERSION', result.stderr)
        self.assertEqual(gw.upstream_headers(self.codex)['User-Agent'], 'codex_cli_rs/0.50.0')

    def test_catalog_and_legacy_cache_share_bounded_projection(self):
        safe = dict(context_window=256000, minimal_client_version='0.177.4', supports_verbosity=True,
                    default_verbosity='medium', prefer_websockets=False, web_search_tool_type='web_search',
                    multi_agent_reasoning_effort='high', supports_image_detail_original=True,
                    supported_speed_tiers=['fast'], additional_speed_tiers=[{'id': 'fast', 'name': 'Fast'}],
                    experimental_supported_tools=['tool_search'], supported_reasoning_levels=[{'effort': 'high'}])
        safe.update(support_verbosity=True, supports_reasoning_effort_updates=True,
                    supports_reasoning_summary_parameter=True, tool_mode='code_mode_only',
                    service_tiers=[{'id': 'priority', 'name': 'Fast'}])
        budget = {'budget_seconds': 86400, 'refresh_interval_seconds': 43200}
        raw = dict(safe, slug=MODEL, supports_unknown='private-flag', base_instructions='private-prompt',
                   model_messages={'instructions': 'private', 'persistent_turn_budget': dict(budget, prompt='private')},
                   description='private' * 1000, supports_parallel_tool_calls={'data': 'private'},
                   supported_reasoning_levels=[{'effort': 'high', 'secret': 'private'}],
                   experimental_supported_tools=['tool_search', {'secret': 'private'}])
        safe['persistent_turn_budget'] = budget
        with patch.object(gw, 'http_req', return_value=(200, {}, json.dumps({'models': [raw]}).encode())) as get:
            self.assertEqual(gw.fetch_models(self.codex), [dict(safe, slug=MODEL)])
            self.assertEqual(get.call_args.args, ('GET', gw.CODEX_API + '/models?client_version=' + gw.CODEX_CATALOG_VERSION))
        self.siwc.update(models=[{'id': MODEL}], models_fetched_at=gw.now())
        for entry in (self.codex['models'][0], raw):
            self.codex['models'] = [entry]
            public = self.request('/v1/models')['data'][0]
            self.assertEqual(public, dict(safe, id=MODEL, object='model', owned_by='siwc', created=public['created']))
            caps = self.request('/v1/capabilities')
            self.assertEqual(caps['routes']['codex'], {'source': 'upstream', 'listed': True, 'metadata': safe})
            self.assertNotIn('private', json.dumps(caps))
        for val in (True, -1, float('nan'), float('inf'), 'private', {'text': 'private'}):
            self.assertEqual(gw.model_metadata({'persistent_turn_budget': {'budget_seconds': val}}), {})
        self.assertEqual(len(gw.model_metadata({'input_modalities': ['text'] * 300})['input_modalities']), 64)

    def test_capabilities_authorized_cached_only_not_fallback_entitlements(self):
        self.siwc['models'] = [{'id': MODEL, 'input_modalities': ['audio']}]
        self.request('/v1/capabilities', auth=False, status=401)
        caps = self.request('/v1/capabilities')
        self.assertEqual((caps['object'], caps['version'], caps['model']), ('siwc.capabilities', 1, MODEL))
        self.assertEqual(caps['features'], {'route_selection': True, 'compact': True, 'single_attempt': True,
                                           'websocket_delta': gw.WS is not None,
                                           'websocket_resume': hasattr(gw.WS, 'Recovery')})
        self.assertEqual(caps['routes']['codex'], {'listed': False, 'metadata': {}, 'source': 'siwc_fallback'})
        self.assertTrue(caps['routes']['siwc']['listed'])
        self.siwc['status'] = 'disabled'
        self.assertFalse(self.request('/v1/capabilities')['routes']['siwc']['listed'])
        fallback = self.request('/v1/capabilities?model=gpt-6.2-sol')['routes']['codex']
        self.assertEqual(fallback, {'listed': False, 'metadata': {}, 'source': 'fallback'})
        gw.http_req.assert_not_called()
        gw.save_state.assert_not_called()

    def test_strict_route_isolation_and_no_cross_route_retries(self):
        self.send.side_effect = lambda *a, **kw: response(DONE)
        body = dict(BODY, prompt_cache_key='same')
        for kind, base in [('siwc', gw.API_BASE), (None, gw.CODEX_API), ('codex', gw.CODEX_API)]:
            self.request(RESPONSES, body, kind)
            req = self.send.call_args.args[0]
            self.assertEqual(req.full_url, base + '/responses')
            self.assertNotIn('x-siwc-upstream', dict((k.lower(), v) for k, v in req.header_items()))
        self.assertEqual(len(gw.ROUTES.bindings), 3)
        strict = gw.session_route(body, {'X-SIWC-Upstream': 'codex'})
        gw.note_failure(self.codex, session=gw.ROUTES.bindings[strict.key])
        self.assertEqual(gw.ROUTES.bindings[strict.key].account_id, self.codex['id'])
        self.send.reset_mock()
        self.send.side_effect = HTTPError('mock', 429, 'limit', {}, io.BytesIO())
        self.request(RESPONSES, BODY, 'codex', status=502)
        self.request(RESPONSES, BODY, 'codex', status=503)
        self.send.assert_called_once()
        self.assertEqual(gw.STATE['rr_index'], 0)

    def test_first_explicit_route_keeps_compatible_auto_account(self):
        second = dict(self.codex, id='codex-2')
        gw.STATE['accounts'].append(second)
        def choose(key, kind=None):
            return gw.account_order(gw.session_route({'prompt_cache_key':key},
                                    {'X-SIWC-Upstream':kind} if kind else {}))[0]
        self.assertIs(choose('one'), self.codex)
        self.assertIs(choose('two'), second)
        self.assertIs(choose('two', 'codex'), second)
        self.assertIs(choose('two', 'siwc'), self.siwc)
        self.assertIs(choose('two'), second)
        second['cooldown_until'] = gw.now() + 300
        self.assertIs(choose('two', 'codex'), self.codex)
        self.assertIs(choose('two'), self.codex)

    def test_single_attempt_probe_cannot_retry_or_rotate(self):
        gw.STATE['accounts'].append(dict(self.codex, id='other-codex'))
        headers = {'X-SIWC-Upstream': 'codex', 'X-SIWC-Single-Attempt': '1'}
        session = gw.session_route({'prompt_cache_key': 'x'}, headers)
        for failure in [HTTPError('mock', code, 'stop', {}, io.BytesIO(b'secret'))
                        for code in (400, 401, 403, 429, 500)] + [TimeoutError('secret')]:
            self.send.reset_mock()
            self.send.side_effect = failure
            with self.assertRaises(gw.ApiError) as err:
                gw.open_upstream(BODY, session)
            self.assertNotIn('secret', err.exception.message)
            self.send.assert_called_once()
            self.assertIsNone(self.send.call_args.args[0].get_header('X-siwc-single-attempt'))
            self.assertFalse(gw.ROUTES.bindings)
        for bad in ({'X-SIWC-Single-Attempt': '1'}, {**headers, 'X-SIWC-Single-Attempt': '0'}):
            with self.assertRaises(gw.ApiError):
                gw.session_route(BODY, bad)

    def test_invalid_route_or_missing_credentials_never_sends(self):
        for path, body in [(CHAT, {'model': MODEL, 'messages': [{'role': 'user', 'content': 'test'}]}),
                           (RESPONSES, BODY), (COMPACT, BODY)]:
            self.request(path, body, 'unknown', status=400)
        self.codex['tokens'] = {}
        self.request(COMPACT, BODY, 'codex', status=503)
        gw.STATE['accounts'].remove(self.codex)
        self.request(RESPONSES, BODY, 'codex', status=503)
        self.send.assert_not_called()

    def test_probe_stream_error_does_not_leak_or_cool_account(self):
        ev = {'type': 'response.failed', 'response': {'error': {'message': 'private-sentinel quota exceeded'}}}
        self.send.side_effect = [response(b'data: ' + json.dumps(ev).encode() + b'\n\n')]
        with self.assertLogs(gw.log, 'WARNING') as logs:
            error = self.request(RESPONSES, BODY, 'codex', status=502, single=True)
        self.assertNotIn('private-sentinel', str([error, logs.output, gw.STATE]))
        self.assertNotIn('cooldown_until', self.codex)
        self.request(RESPONSES, dict(BODY, stream=True), 'codex', single=True, status=400)
        self.send.assert_called_once()

    def test_validation_error_never_replays_compaction(self):
        self.send.side_effect = HTTPError('mock', 400, 'bad', {}, io.BytesIO(b'Invalid field billing_details'))
        self.request(COMPACT, BODY, status=400)
        self.send.assert_called_once()
        self.assertNotIn('cooldown_until', self.codex)
        self.assertEqual(gw.quota_cooldown('Invalid field billing_details or credit'), 0)
        self.assertEqual(gw.quota_cooldown('insufficient_quota'), 600)

    def test_truncated_schema_is_not_successful_json(self):
        self.send.side_effect = [response(b'data: {"type":"response.output_text.delta","delta":"{"}\n\n')]
        self.request(CHAT, {'model': MODEL, 'messages': [{'role':'user','content':'json'}],
                            'response_format': {'type':'json_object'}}, status=502)
        self.send.assert_called_once()
        self.assertNotIn('successes', self.codex)

    def test_compact_json_opaque_round_trip_and_limits(self):
        body = dict(BODY, input=[{'type': 'compaction', 'encrypted_content': 'opaque'}], prompt_cache_key='key')
        result = {'object': 'response.compaction', 'output': body['input'], 'usage': {'input_tokens': 10}}
        self.request(COMPACT, body, auth=False, status=401)
        self.request(COMPACT, dict(body, stream=True), status=400)
        with patch.object(gw, 'MAX_REQUEST_MIB', 1):
            self.request(COMPACT, body, length=1048577, status=413)
        self.send.assert_not_called()
        for kind, base in [('siwc', gw.API_BASE), ('codex', gw.CODEX_API)]:
            resp = response(result)
            self.send.side_effect = [resp]
            self.assertEqual(self.request(COMPACT, body, kind), result)
            self.assertTrue(resp.closed)
            req = self.send.call_args.args[0]
            self.assertEqual((req.full_url, req.get_header('Accept')), (base + '/responses/compact', 'application/json'))
            self.assertEqual(json.loads(req.data), body)
            self.assertNotIn('opaque', json.dumps(gw.STATE))
        self.assertEqual(len(gw.ROUTES.bindings), 2)
        usage = self.request('/admin/status')['usage_total']
        self.assertEqual(usage['overall']['total']['total_tokens'], 20)
        self.assertEqual(usage['overall']['total']['partial_reports'], 2)
        self.assertEqual(usage['channels']['siwc:compact']['input_tokens'], 10)
        self.assertEqual(usage['channels']['codex:compact']['unreported_input_tokens'], 10)
        self.assertNotIn('opaque', json.dumps(usage))

    def test_compact_errors_no_replay_or_opaque_leak(self):
        broken = response(b'')
        broken.read = Mock(side_effect=IncompleteRead(b'private'))
        for resp, status in [(response(b'private'), 502), (response([]), 502), (broken, 502),
                             (response({'output': []}), 502), (response({'output': ['private']}), 502),
                             (response({'object': 'response.compaction', 'output': [{}]}), 502),
                             (response({'object': 'response', 'output': [{'type': 'message'}]}), 502),
                             (HTTPError('mock', 413, 'limit', {}, io.BytesIO(b'private')), 413),
                             (HTTPError('mock', 500, 'oops', {}, io.BytesIO(b'private')), 500),
                             (response({'error': {'message': 'private quota exceeded'}}), 502)]:
            self.send.reset_mock()
            self.send.side_effect = [resp]
            obj = self.request(COMPACT, BODY, status=status)
            self.assertNotIn('private', json.dumps(obj))
            self.send.assert_called_once()
            self.assertTrue(resp.closed)
        self.assertGreater(self.codex['cooldown_until'], gw.now())

    def test_chat_audio_detail_text_and_service_tier(self):
        self.send.side_effect = [response(DONE)]
        schema = {'name': 'result', 'schema': {'type': 'object'}, 'strict': False, 'description': 'ok'}
        parts = [{'type': 'text', 'text': 'test'}, {'type': 'image_url', 'image_url': {'url': 'img', 'detail': 'original'}}]
        parts += [{'type': 'input_audio', 'input_audio': {'format': fmt, 'data': 'YQ=='}} for fmt in ('wav', 'mp3')]
        body = {'model': MODEL, 'messages': [{'role': 'user', 'content': parts}], 'service_tier': 'fast',
                'verbosity': 'high', 'response_format': {'type': 'json_schema', 'json_schema': schema}}
        self.request(CHAT, body, 'siwc')
        req = self.send.call_args.args[0]
        self.assertEqual(req.full_url, gw.API_BASE + '/responses')
        payload = json.loads(req.data)
        self.assertEqual(payload['input'][0]['content'], [
            {'type': 'input_text', 'text': 'test'}, {'type': 'input_image', 'image_url': 'img', 'detail': 'original'},
            {'type': 'input_audio', 'audio_url': 'data:audio/wav;base64,YQ=='},
            {'type': 'input_audio', 'audio_url': 'data:audio/mpeg;base64,YQ=='}])
        self.assertEqual(payload['service_tier'], 'fast')
        self.assertEqual(payload['text'], {'verbosity': 'high', 'format': dict(schema, type='json_schema')})
        self.assertEqual(gw.chat_text_options({}), {})
        for fmt in ('json_object', 'text'):
            self.assertEqual(gw.chat_text_options({'response_format': {'type': fmt}}), {'format': {'type': fmt}})

    def test_chat_bad_options_rejected_before_upstream(self):
        body = dict(model=MODEL, messages=[{'role': 'user', 'content': 'hello'}])
        for field, value in [('verbosity', 'max'), ('service_tier', []), ('response_format', {'type': 'json_schema'}),
                             ('response_format', {'type': 'json_schema', 'json_schema': {'name': 'n', 'schema': {}, 'strict': 1}})]:
            self.request(CHAT, {**body, field: value}, status=400)
        for kind, val in [('input_audio', {'format': 'wav', 'data': '!'}), ('input_audio', {'format': 'ogg', 'data': 'YQ=='}),
                          ('image_url', {'url': 'img', 'detail': 'wrong'})]:
            msg = {'role': 'user', 'content': [{'type': kind, kind: val}]}
            self.request(CHAT, dict(body, messages=[msg]), status=400)
        self.send.assert_not_called()
