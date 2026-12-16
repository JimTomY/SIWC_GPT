"""Offline scheduling regressions: separate durable affinity from recent physical load."""
import io
import json
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import siwc_gateway as gw
import test_siwc_ws as ws
from test_siwc_gateway import CaptureHandler, sse_response


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.accounts = [dict(id=k, type='codex', account_id=k, tokens={'access_token': 'fake'},
                              expires_at=gw.now()+3600, models=[]) for k in 'ABCDE']
        state = {'accounts': self.accounts, 'pending_logins': {}, 'rr_index': 0}
        for p in (patch.multiple(gw, STATE=state, ROUTES=gw.SessionRoutes(), save_state=Mock()),
                  patch.object(gw, 'upstream_open', side_effect=lambda *a, **kw: sse_response())):
            p.start()
            self.addCleanup(p.stop)

    def tearDown(self):
        self.assertFalse(gw.ROUTES.in_flight)

    def choose(self, key, upstream=None):
        headers = {'X-SIWC-Upstream': upstream} if upstream else {}
        route = gw.session_route({'prompt_cache_key': key}, headers)
        return gw.account_order(route, 'test')[0]['id']

    def stats(self, index=0):
        info = gw.acct_summary(self.accounts[index])
        return info['active_sessions'], info['bound_sessions'], info['in_flight']

    @staticmethod
    def quota(short, weekly):
        return {'checked_at': gw.now(), 'summary': {'allowed': True, 'primary': {'used_percent': short},
                                                     'secondary': {'used_percent': weekly}}}

    def test_idle_pins_are_not_load_but_can_still_resume(self):
        with patch.object(gw.time, 'monotonic', return_value=10) as clock:
            for i, j in enumerate([0, 0, 3]):
                route = gw.session_route({'prompt_cache_key': f'old-{i}'})
                gw.ROUTES.bind(route, self.accounts[j]['id'])
            clock.return_value += 12 * 3600
            self.accounts[2]['status'] = 'disabled'
            self.assertEqual(self.choose('pi1'), 'B')
            self.assertEqual(self.choose('other'), 'E')
            self.assertEqual(self.stats(), (0, 2, 0))
            # Counting 24h bindings used to select B again: B, D and E all had one.
            self.accounts[0]['quota'] = self.quota(0, 40)
            self.accounts[3]['quota'] = self.quota(15, 50)
            self.assertEqual(self.choose('pi2'), 'A')
            self.assertEqual(self.choose('pi3'), 'D')
            self.assertEqual(self.choose('old-0'), 'A')
            self.assertEqual(self.stats(), (2, 3, 0))
            clock.return_value += 300
            self.assertEqual(self.stats(), (0, 3, 0))
            clock.return_value += 86400
            self.assertEqual(self.stats(), (0, 0, 0))

    def test_quota_breaks_ties_but_never_moves_healthy_pins(self):
        a, b, c, d, e = self.accounts
        a['quota'] = self.quota(90, 40)
        b['quota'] = self.quota(4, 95)
        c['quota'] = self.quota(50, 65)
        d['quota'] = self.quota(20, 65)
        e['quota'] = self.quota(0, 0)
        e['quota']['checked_at'] -= 2 * gw.QUOTA_EVERY + 1
        self.assertEqual(self.choose('pi1'), 'D')
        d['quota'] = self.quota(99, 99)
        self.assertEqual(self.choose('pi1'), 'D')
        self.assertEqual([self.choose(k) for k in '2345'], ['C', 'A', 'B', 'E'])
        self.assertEqual(self.choose('sixth'), 'C')
        self.assertEqual(self.choose('seventh'), 'A')
        self.assertEqual(self.choose('pi1'), 'D')

    def test_same_account_counts_auto_and_explicit_key_once_and_uses_lru(self):
        del self.accounts[2:]
        with patch.object(gw.time, 'monotonic', return_value=20) as clock:
            self.assertEqual(self.choose('pi1'), 'A')
            self.assertEqual(self.choose('pi1', 'codex'), 'A')
            self.assertEqual(self.stats(), (1, 1, 0))
            self.assertEqual(len(gw.ROUTES.bindings), 2)
            clock.return_value += 1
            self.assertEqual(self.choose('pi2', 'codex'), 'B')
            clock.return_value += 1
            self.assertEqual(self.choose('pi1'), 'A')
            # The explicit pin on B counts for a different auto session too.
            self.assertEqual(self.choose('pi3'), 'B')
            self.assertEqual(self.choose('pi4'), 'A')

    def test_long_http_requests_count_until_close_even_if_pin_is_replaced(self):
        del self.accounts[2:]
        with patch.object(gw.time, 'monotonic', return_value=10) as clock:
            payload = {'model': 'test', 'prompt_cache_key': 'private-session'}
            _, first = gw.open_upstream(payload)
            _, second = gw.open_upstream(payload)
            try:
                clock.return_value += 400
                self.assertEqual(self.stats(), (1, 1, 2))
                self.assertEqual(self.choose('pi2'), 'B')
                self.assertEqual(self.choose('pi3'), 'B')  # A still has two requests in flight.
                first.close()
                first.close()
                self.assertEqual(self.stats(), (1, 1, 1))
                for status in (gw.status_obj(), gw.admin_status()):
                    self.assertEqual(status['accounts'][0]['in_flight'], 1)
                    self.assertNotIn('private-session', json.dumps(status))
                self.assertNotIn('in_flight', json.dumps(gw.STATE))
            finally:
                first.close()
                second.close()
            self.assertEqual(self.stats(), (1, 1, 0))

    def test_http_failover_rechecks_concurrent_reservation_and_releases_both_attempts(self):
        def send(req, timeout):
            if req.get_header('Chatgpt-account-id') == 'A':
                self.assertEqual(self.stats(), (1, 1, 1))
                self.assertEqual(self.choose('other'), 'B')
                raise HTTPError('mock', 429, 'limit', {}, io.BytesIO())
            return sse_response()

        gw.upstream_open.side_effect = send
        a, resp = gw.open_upstream({'model': 'test', 'prompt_cache_key': 'pi1'})
        try:
            self.assertEqual(a['id'], 'C')
            self.assertEqual(self.stats(), (0, 0, 0))
            self.assertEqual(self.stats(2), (1, 1, 1))
        finally:
            resp.close()
        self.assertEqual(self.choose('pi1'), 'C')
        self.assertEqual(gw.upstream_open.call_count, 2)

    def test_http_cancellation_rejection_and_anonymous_traffic_leave_no_phantom_load(self):
        handler = CaptureHandler()
        handler.end_headers = Mock(side_effect=BrokenPipeError)
        gw.Handler.handle_chat(handler, {'model': 'test', 'stream': True, 'prompt_cache_key': 'pi1',
                                         'messages': [{'role': 'user', 'content': 'hello'}]})
        self.assertEqual(self.stats(), (1, 1, 0))
        gw.upstream_open.side_effect = HTTPError('mock', 413, 'size', {}, io.BytesIO())
        with self.assertRaises(gw.ApiError):
            gw.open_upstream({'model': 'test', 'prompt_cache_key': 'pi1'})
        self.assertEqual(self.stats(), (1, 1, 0))
        gw.upstream_open.side_effect = lambda *a, **kw: sse_response()
        _, resp = gw.open_upstream({'model': 'test'})
        try:
            self.assertEqual(self.stats(), (1, 1, 1))
        finally:
            resp.close()


@unittest.skipUnless(ws.transport, 'optional wsproto not installed')
class WebSocketLoadTests(unittest.TestCase):
    def test_delta_renews_activity_and_idle_socket_does_not_count_as_generation(self):
        with ws.fixture(codex_count=2) as (port, provider, accounts):
            peer = ws.open_client(port)
            try:
                peer.send_json(ws.body(service_tier='priority'))
                next(e for e in ws.messages(peer) if e['type'] == 'response.completed')
                with gw.LOCK:
                    pin = next(iter(gw.ROUTES.bindings.values()))
                    pin.last_used -= 301
                self.assertEqual(gw.acct_summary(accounts[0])['active_sessions'], 0)
                seen = []
                original = ws.transport.record

                def during(*args):
                    seen.append(gw.acct_summary(accounts[0])['in_flight'])
                    return original(*args)

                with patch.object(ws.transport, 'record', side_effect=during):
                    peer.send_json(ws.body(previous_response_id='resp_1', service_tier='priority'))
                    next(e for e in ws.messages(peer) if e['type'] == 'response.completed')
                self.assertEqual(seen, [1])
                usage = gw.admin_status()['usage_5h']
                self.assertEqual(usage['channels']['codex:ws_full']['responses'], 1)
                self.assertEqual(usage['channels']['codex:ws_delta']['cached_tokens'], 1024)
                self.assertEqual(usage['overall']['same']['responses'], 1)
                self.assertEqual(usage['tiers']['codex:priority:none']['responses'], 2)
                totals = gw.admin_status()['usage_total']
                self.assertEqual(totals['overall']['total']['total_tokens'], 2406)
                self.assertEqual(totals['accounts'][accounts[0]['id']]['cached_tokens'], 2048)
                self.assertEqual(totals['channels']['codex:ws_delta']['uncached_tokens'], 176)
                self.assertEqual(gw.acct_summary(accounts[0])['active_sessions'], 1)
                self.assertFalse(gw.ROUTES.in_flight)
                self.assertEqual(len(provider.connections), 1)
                other = gw.session_route({'prompt_cache_key': 'other'})
                self.assertIs(gw.account_order(other)[0], accounts[1])
                provider.break_after_send = True
                peer.send_json(ws.body(previous_response_id='resp_2', service_tier='priority'))
                with self.assertRaises(ws.transport.Closed):
                    next(ws.messages(peer))
                self.assertFalse(gw.ROUTES.in_flight)
            finally:
                peer.close()
