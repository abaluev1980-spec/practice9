"""Управляемый HTTP-источник для реальных таймаутов и испорченных партий."""
import copy
import json
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from pipeline import store

PAYLOAD = store.read(store.ROOT / "fixtures" / "lastfm.json")
ATTEMPTS = Counter()
LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        scenario = urlparse(self.path).path.strip("/")
        with LOCK:
            ATTEMPTS[self.path] += 1
            attempt = ATTEMPTS[self.path]
        payload = copy.deepcopy(PAYLOAD)
        if scenario == "missing-field":
            del payload["events"][0]["plays"]
        elif scenario == "wrong-type":
            payload["events"][0]["plays"] = "много"
        elif scenario == "empty":
            payload["events"] = []
        elif scenario == "empty-file":
            self.send_response(200)
            self.end_headers()
            return
        elif scenario == "timeout":
            time.sleep(3)
        elif scenario == "recovery" and attempt <= 2:
            self.send_response(503)
            self.end_headers()
            return
        elif scenario == "mixed":
            first = payload["events"][0]
            payload["events"] += [{**first, "plays": 0} for _ in range(3)]
            payload["events"] += [{**first, "artist_id": 999999} for _ in range(3)]
            payload["events"] += [copy.deepcopy(r) for r in payload["events"][:2]]
        elif scenario != "healthy" and scenario != "recovery":
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, fmt, *args):
        print(json.dumps({"http": fmt % args}), flush=True)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
