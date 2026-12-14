#!/usr/bin/env python3
"""Verify and log chainbell webhooks using only the Python standard library.

Set CHAINBELL_WEBHOOK_SECRET in the environment, or pass a signing secret as
the first argument. Use --log to keep a JSONL record of all signed deliveries.
"""
import argparse
import hashlib
import hmac
import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

TOLERANCE_SECS = 300


def verify(secret, headers, body):
    timestamp = headers.get("X-Chainbell-Timestamp", "")
    signature = headers.get("X-Chainbell-Signature", "")
    if not timestamp.isascii() or not timestamp.isdigit() or len(timestamp) > 16:
        return False
    if abs(time.time() - int(timestamp)) > TOLERANCE_SECS:
        return False
    expected = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, "v1=" + expected)


class Receiver(ThreadingHTTPServer):
    def __init__(self, address, secret, output):
        super().__init__(address, Handler)
        self.secret = secret
        self.output = output
        self.lock = threading.Lock()
        self.seen = set()  # Use persistent deduplication in production.


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if not verify(self.server.secret, self.headers, body):
            self.send_error(401, "Bad signature or stale timestamp")
            return

        msg = json.loads(body)
        event = msg.get("event") or {}
        with self.server.lock:
            duplicate = msg["id"] in self.server.seen
            if self.server.output:
                record = {
                    "received_at": datetime.now(timezone.utc).isoformat(),
                    "delivery_id": msg["id"],
                    "type": msg["type"],
                    "event_id": event.get("id"),
                    "duplicate": duplicate,
                }
                self.server.output.write(json.dumps(record) + "\n")
                self.server.output.flush()
            if not duplicate:
                self.server.seen.add(msg["id"])
                print(msg["type"], event.get("chain", ""), event.get("kind", ""), flush=True)
        self.send_response(200)
        self.end_headers()

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("secret", nargs="?", default=os.environ.get("CHAINBELL_WEBHOOK_SECRET"))
    parser.add_argument("port", nargs="?", type=int, default=9000)
    parser.add_argument("--log", type=Path, help="Append signed delivery metadata to a JSONL file")
    args = parser.parse_args()
    if not args.secret:
        parser.error("set CHAINBELL_WEBHOOK_SECRET or pass a signing secret")

    print(f"listening on port {args.port}", flush=True)
    if args.log:
        with args.log.open("a", encoding="utf-8") as output, Receiver(("0.0.0.0", args.port), args.secret, output) as receiver:
            receiver.serve_forever()
    else:
        with Receiver(("0.0.0.0", args.port), args.secret, None) as receiver:
            receiver.serve_forever()


if __name__ == "__main__":
    main()
