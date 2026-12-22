"""Stand-in webhook receiver for local runs and the end-to-end test.

    POST /webhook    store the JSON body (the first FAIL_FIRST requests get HTTP 503,
                     to exercise the notifier's retries)
    GET  /received   everything stored, oldest first
"""
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RECEIVED = []
LOCK = threading.Lock()
FAIL_FIRST = int(os.getenv("FAIL_FIRST", "0"))
_calls = {"n": 0}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body=b""):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with LOCK:
            _calls["n"] += 1
            if _calls["n"] <= FAIL_FIRST:
                return self._send(503, b'{"error":"simulated outage"}')
            try:
                RECEIVED.append(json.loads(body))
            except ValueError:
                return self._send(400, b'{"error":"not json"}')
        self._send(200, b'{"ok":true}')

    def do_GET(self):
        if self.path.startswith("/received"):
            with LOCK:
                return self._send(200, json.dumps(RECEIVED).encode())
        if self.path.startswith("/health"):
            return self._send(200, b'{"status":"ok"}')
        self._send(404)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("PORT", "8099"))), Handler).serve_forever()
