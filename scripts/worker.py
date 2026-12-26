import hmac
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

lock = threading.Lock()
jobs = {
    "import": ["ingestion/data.py", os.environ["SOURCE"]],
    "verify": ["spark/main.py", "verify"],
    "replay": ["scripts/simulation.py", "replay", "8", "4"],
    "dashboard": ["scripts/decision.py"],
    "access": ["tests/permissions.py"],
    "check": ["ingestion/cdc.py", "check"],
}
jobs.update({m: ["spark/main.py", m] for m in ["batch", "train", "serve", "promote"]})


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        name = self.path[1:]
        if (
            not hmac.compare_digest(
                self.headers.get("Authorization", ""),
                os.environ["WORKER_TOKEN"],
            )
            or name not in jobs
        ):
            return self.send_error(403)
        if not lock.acquire(False):
            return self.send_error(409)
        try:
            code = subprocess.call([sys.executable, "-u", *jobs[name]])
            self.send_response(500 if code else 200)
            self.end_headers()
        finally:
            lock.release()


if len(os.getenv("WORKER_TOKEN", "")) < 24:
    raise RuntimeError("Configurer un WORKER_TOKEN dédié de 24 caractères minimum")
ThreadingHTTPServer(("0.0.0.0", 8081), Handler).serve_forever()
