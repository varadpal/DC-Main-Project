"""
Dashboard Web Server
====================
Serves dashboard.html and proxies /api/* requests to the registry,
so the browser doesn't hit CORS issues talking to the registry directly.

Usage:
    python web_server.py                         # registry default: 127.0.0.1:8500
    python web_server.py --registry-port 18600   # if running demo.py
    python web_server.py --port 5000             # change dashboard port

Then open:  http://127.0.0.1:4000
"""

import argparse
import json
import os
import urllib.request
import urllib.error
from http.server import HTTPServer, BaseHTTPRequestHandler

REGISTRY_URL = "http://127.0.0.1:8500"


class DashboardHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        pass  # silence default CLF logging

    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    # ── Static files ──────────────────────────────────────────────────────────

    def do_GET(self):
        path = self.path.split("?")[0]

        if path.startswith("/api/"):
            self._proxy("GET", path[4:], query=self.path[len(path):])
            return

        # Default: serve dashboard.html
        file_map = {
            "/":           "dashboard.html",
            "/dashboard":  "dashboard.html",
            "/index.html": "index.html",
        }
        filename = file_map.get(path, path.lstrip("/"))
        base = os.path.dirname(os.path.abspath(__file__))
        filepath = os.path.join(base, filename)

        if os.path.isfile(filepath):
            with open(filepath, "rb") as f:
                content = f.read()
            ctype = "text/html" if filepath.endswith(".html") else "text/plain"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(content)))
            self._cors()
            self.end_headers()
            self.wfile.write(content)
        else:
            self._json(404, {"error": f"File not found: {filename}"})

    def do_POST(self):
        if self.path.startswith("/api/"):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length) if length else b"{}"
            self._proxy("POST", self.path[4:], body=body)
        else:
            self._json(404, {"error": "Not found"})

    def do_DELETE(self):
        if self.path.startswith("/api/"):
            self._proxy("DELETE", self.path[4:])
        else:
            self._json(404, {"error": "Not found"})

    # ── Proxy helper ──────────────────────────────────────────────────────────

    def _proxy(self, method: str, registry_path: str, body: bytes = b"", query: str = ""):
        url = REGISTRY_URL + registry_path + query
        try:
            req = urllib.request.Request(url, method=method)
            if body:
                req.data = body
                req.add_header("Content-Type", "application/json")

            with urllib.request.urlopen(req, timeout=5) as resp:
                data = resp.read()
                self.send_response(resp.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self._cors()
                self.end_headers()
                self.wfile.write(data)

        except urllib.error.HTTPError as e:
            data = e.read()
            self.send_response(e.code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self._cors()
            self.end_headers()
            self.wfile.write(data)

        except Exception as e:
            self._json(503, {"error": str(e), "registry": REGISTRY_URL})

    def _json(self, status: int, payload: dict):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        self.end_headers()
        self.wfile.write(body)


def main():
    global REGISTRY_URL
    ap = argparse.ArgumentParser(description="Dashboard web server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=4000)
    ap.add_argument("--registry-host", default="127.0.0.1")
    ap.add_argument("--registry-port", type=int, default=8500)
    args = ap.parse_args()

    REGISTRY_URL = f"http://{args.registry_host}:{args.registry_port}"
    server = HTTPServer((args.host, args.port), DashboardHandler)
    print(f"  Dashboard  →  http://{args.host}:{args.port}")
    print(f"  Registry   →  {REGISTRY_URL}")
    print(f"  Press Ctrl+C to stop\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
