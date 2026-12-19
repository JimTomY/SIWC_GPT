#!/usr/bin/env python3
"""gw-admin: standalone reverse proxy to SIWC gateway management page on 33213.
Gateway page shell is public; its API is protected by the gateway key in Authorization: Bearer.
"""
import http.server, urllib.request, urllib.error

LISTEN = ("0.0.0.0", 33213)
UPSTREAM = "http://127.0.0.1:8318"

import json, uuid, re


def bind_conversation(data, headers):
    ids = headers.get_all('X-Conversation-ID', [])
    if len(ids) != 1 or not re.fullmatch(r'[a-zA-Z0-9_.:@-]{1,256}', ids[0]):
        return data
    if any(headers.get(h) for h in ('session-id', 'session_id', 'x-session-id')):
        return data
    try:
        body = json.loads(data)
        if not isinstance(body, dict) or body.get('model') != 'gpt-6.3-astra' or 'prompt_cache_key' in body:
            return data
        body['prompt_cache_key'] = str(uuid.uuid5(uuid.NAMESPACE_URL, 'siwc:wb:chat:v1:' + ids[0]))
        return json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()
    except (ValueError, TypeError, RecursionError):
        return data


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def _relay(self, method):
        length = int(self.headers.get("Content-Length") or 0)
        data = self.rfile.read(length) if length else None
        if method == 'POST' and self.path.partition('?')[0] == '/v1/chat/completions' and data and self.headers.get('Authorization') and not self.headers.get('Content-Encoding'):
            data = bind_conversation(data, self.headers)
        req = urllib.request.Request(UPSTREAM + self.path, data=data, method=method)
        for k in ("Authorization", "Content-Type"):
            v = self.headers.get(k)
            if v:
                req.add_header(k, v)
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                body = r.read()
                self.send_response(r.status)
                self.send_header("Content-Type", r.headers.get("Content-Type", "text/html; charset=utf-8"))
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if method != "HEAD":
                    self.wfile.write(body)
        except urllib.error.HTTPError as e:
            body = e.read()
            self.send_response(e.code)
            self.send_header("Content-Type", e.headers.get("Content-Type", "text/plain"))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception as e:
            self.send_response(502); self.send_header("Content-Length", "0"); self.end_headers()
    def do_GET(self): self._relay("GET")
    def do_POST(self): self._relay("POST")
    def do_HEAD(self): self._relay("HEAD")
    def log_message(self, fmt, *a): pass

if __name__ == "__main__":
    http.server.ThreadingHTTPServer.allow_reuse_address = True
    http.server.ThreadingHTTPServer(LISTEN, Handler).serve_forever()
