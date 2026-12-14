import hmac
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

lock = threading.Lock()
jobs = {
    "import": ["ingestion/data.py", os.environ["SOURCE"]],
    "check": ["ingestion/cdc.py", "check"],
}
jobs.update({m: ["spark/main.py", m] for m in ["batch", "train", "serve", "promote"]})


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        name = self.path[1:]
        if (
            not hmac.compare_digest(
                self.headers.get("Authorization", ""),
                os.getenv("WORKER_TOKEN") or os.environ["ADMIN_PASSWORD"],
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


ThreadingHTTPServer(("0.0.0.0", 8081), Handler).serve_forever()
