"""
Microservice Base
=================
Any microservice can inherit from MicroService to get:
  - Auto-registration with the registry on startup
  - Periodic heartbeat to stay in the registry
  - Auto-deregistration on shutdown
  - /health endpoint
"""

import json
import logging
import threading
import time
import uuid
import urllib.request
import urllib.error
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Callable, Optional

logger = logging.getLogger("MicroService")


class ServiceHandler(BaseHTTPRequestHandler):
    """Generic HTTP handler; routes are set by the MicroService instance."""
    routes: dict[str, Callable] = {}

    def log_message(self, fmt, *args):
        pass

    def _send_json(self, status: int, payload: dict):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0].rstrip("/") or "/"
        handler = self.routes.get(path)
        if handler:
            result = handler(self)
            if result is not None:
                self._send_json(200, result)
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        path = self.path.rstrip("/") or "/"
        handler = self.routes.get(path)
        if handler:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            result = handler(self, body)
            if result is not None:
                self._send_json(200, result)
        else:
            self._send_json(404, {"error": "Not found"})


class MicroService:
    """
    Base class for a microservice that auto-registers with the discovery registry.

    Usage:
        svc = MicroService("order-service", "127.0.0.1", 9001,
                           registry_url="http://127.0.0.1:8500")
        svc.add_route("/orders", lambda req: {"orders": []})
        svc.start()
    """

    HEARTBEAT_INTERVAL = 5  # seconds

    def __init__(
        self,
        service_name: str,
        host: str,
        port: int,
        registry_url: str = "http://127.0.0.1:8500",
        weight: int = 1,
        metadata: Optional[dict] = None,
    ):
        self.service_name = service_name
        self.host = host
        self.port = port
        self.registry_url = registry_url.rstrip("/")
        self.weight = weight
        self.metadata = metadata or {}
        self.instance_id = f"{service_name}-{uuid.uuid4().hex[:8]}"

        self._routes: dict[str, Callable] = {"/health": self._health_handler}
        self._server: Optional[HTTPServer] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._running = False
        self._registered = False

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

    # ── Route Management ──────────────────────

    def add_route(self, path: str, handler: Callable):
        """Add a GET handler. handler(request) → dict"""
        self._routes[path] = handler

    def add_post_route(self, path: str, handler: Callable):
        """Add a POST handler. handler(request, body) → dict"""
        self._routes[path] = handler

    def _health_handler(self, _req):
        return {
            "status": "UP",
            "service": self.service_name,
            "instance_id": self.instance_id,
            "uptime": round(time.time() - self._start_time, 1),
        }

    # ── Lifecycle ─────────────────────────────

    def start(self):
        self._start_time = time.time()
        self._running = True

        # Build dynamic handler class with our routes
        routes = self._routes

        class BoundHandler(ServiceHandler):
            pass

        BoundHandler.routes = routes

        self._server = HTTPServer((self.host, self.port), BoundHandler)
        logger.info(f"[{self.service_name}] Listening on http://{self.host}:{self.port}")

        self._register()

        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, daemon=True
        )
        self._heartbeat_thread.start()

        try:
            self._server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        self._running = False
        self._deregister()
        if self._server:
            self._server.shutdown()
        logger.info(f"[{self.service_name}] Stopped")

    # ── Registry Communication ─────────────────

    def _http_post(self, url: str, payload: dict) -> dict:
        body = json.dumps(payload).encode()
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read())

    def _http_delete(self, url: str):
        req = urllib.request.Request(url, method="DELETE")
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read())

    def _register(self):
        payload = {
            "service_name": self.service_name,
            "instance_id": self.instance_id,
            "host": self.host,
            "port": self.port,
            "health_endpoint": "/health",
            "weight": self.weight,
            "metadata": self.metadata,
        }
        try:
            self._http_post(f"{self.registry_url}/register", payload)
            self._registered = True
            logger.info(f"[{self.service_name}] Registered as {self.instance_id}")
        except Exception as e:
            logger.error(f"[{self.service_name}] Registration failed: {e}")

    def _deregister(self):
        if not self._registered:
            return
        try:
            self._http_delete(
                f"{self.registry_url}/deregister/{self.service_name}/{self.instance_id}"
            )
            logger.info(f"[{self.service_name}] Deregistered {self.instance_id}")
        except Exception as e:
            logger.error(f"[{self.service_name}] Deregistration error: {e}")

    def _heartbeat_loop(self):
        while self._running:
            time.sleep(self.HEARTBEAT_INTERVAL)
            try:
                self._http_post(
                    f"{self.registry_url}/heartbeat/{self.service_name}/{self.instance_id}",
                    {},
                )
            except Exception as e:
                logger.warning(f"[{self.service_name}] Heartbeat failed: {e}")
