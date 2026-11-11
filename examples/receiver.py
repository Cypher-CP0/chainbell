#!/usr/bin/env python3
"""A minimal chainbell webhook receiver, standard library only.

    python3 examples/receiver.py <signing-secret> [port]

Verifies each request's signature, rejects stale timestamps, ignores
deliveries it has already seen, and prints the rest.
"""
import hashlib
import hmac
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

SECRET = sys.argv[1] if len(sys.argv) > 1 else sys.exit(__doc__)
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 9000
TOLERANCE_SECS = 300
seen = set()  # use your database in production


def verify(headers, body: bytes) -> bool:
    timestamp = headers.get("X-Chainbell-Timestamp", "")
    signature = headers.get("X-Chainbell-Signature", "")
    if not timestamp.isdigit() or abs(time.time() - int(timestamp)) > TOLERANCE_SECS:
        return False
    expected = hmac.new(SECRET.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, "v1=" + expected)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if not verify(self.headers, body):
            self.send_response(401)
            self.end_headers()
            print("rejected: bad signature or stale timestamp", flush=True)
            return
        msg = json.loads(body)
        # Deliveries are at-least-once: the id is stable across retries.
        if msg["id"] not in seen:
            seen.add(msg["id"])
            event = msg.get("event") or {}
            print(msg["type"], event.get("chain", ""), event.get("kind", ""), json.dumps(event.get("data")), flush=True)
        self.send_response(200)
        self.end_headers()

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    print(f"listening on http://0.0.0.0:{PORT}", flush=True)
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
