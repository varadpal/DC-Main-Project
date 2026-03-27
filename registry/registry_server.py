"""
Distributed Service Discovery Registry Server
============================================
Central registry that handles:
  - Service registration / deregistration
  - Health checks via heartbeat
  - Service discovery (lookup)
  - Load balancing (Round Robin, Least Connections, Weighted Round Robin)
"""

import asyncio
import json
import logging
import time
import threading
from collections import defaultdict
from dataclasses import dataclass, field, asdict
from typing import Optional
from http.server import HTTPServer, BaseHTTPRequestHandler
import urllib.parse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("Registry")


# ─────────────────────────────────────────────
# Data Models
# ─────────────────────────────────────────────

@dataclass
class ServiceInstance:
    service_name: str
    instance_id: str
    host: str
    port: int
    health_endpoint: str = "/health"
    weight: int = 1                  # for weighted round-robin
    active_connections: int = 0      # for least-connections
    status: str = "HEALTHY"          # HEALTHY | UNHEALTHY | DEREGISTERED
    registered_at: float = field(default_factory=time.time)
    last_heartbeat: float = field(default_factory=time.time)
    metadata: dict = field(default_factory=dict)

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def to_dict(self) -> dict:
        d = asdict(self)
        d["address"] = self.address
        return d


# ─────────────────────────────────────────────
# Load Balancers
# ─────────────────────────────────────────────

class RoundRobinBalancer:
    """Cycles requests across instances in order."""
    def __init__(self):
        self._counters: dict[str, int] = defaultdict(int)

    def pick(self, service_name: str, instances: list[ServiceInstance]) -> Optional[ServiceInstance]:
        if not instances:
            return None
        idx = self._counters[service_name] % len(instances)
        self._counters[service_name] += 1
        return instances[idx]


class LeastConnectionsBalancer:
    """Routes to the instance with fewest active connections."""
    def pick(self, instances: list[ServiceInstance]) -> Optional[ServiceInstance]:
        if not instances:
            return None
        return min(instances, key=lambda i: i.active_connections)


class WeightedRoundRobinBalancer:
    """Higher-weight instances receive proportionally more traffic."""
    def __init__(self):
        self._counters: dict[str, int] = defaultdict(int)

    def pick(self, service_name: str, instances: list[ServiceInstance]) -> Optional[ServiceInstance]:
        if not instances:
            return None
        # Expand instances by weight
        weighted: list[ServiceInstance] = []
        for inst in instances:
            weighted.extend([inst] * inst.weight)
        idx = self._counters[service_name] % len(weighted)
        self._counters[service_name] += 1
        return weighted[idx]


# ─────────────────────────────────────────────
# Circuit Breaker
# ─────────────────────────────────────────────

class CircuitBreaker:
    """
    Prevents repeated calls to a failing service.
    States: CLOSED (normal) → OPEN (failing) → HALF_OPEN (probe)
    """
    FAILURE_THRESHOLD = 3
    RECOVERY_TIMEOUT = 10   # seconds

    def __init__(self, name: str):
        self.name = name
        self.state = "CLOSED"
        self.failure_count = 0
        self.opened_at: Optional[float] = None

    def record_success(self):
        self.failure_count = 0
        self.state = "CLOSED"

    def record_failure(self):
        self.failure_count += 1
        if self.failure_count >= self.FAILURE_THRESHOLD:
            self.state = "OPEN"
            self.opened_at = time.time()
            logger.warning(f"[CircuitBreaker] {self.name} → OPEN after {self.failure_count} failures")

    def allow_request(self) -> bool:
        if self.state == "CLOSED":
            return True
        if self.state == "OPEN":
            if time.time() - self.opened_at >= self.RECOVERY_TIMEOUT:
                self.state = "HALF_OPEN"
                logger.info(f"[CircuitBreaker] {self.name} → HALF_OPEN (probing)")
                return True
            return False
        # HALF_OPEN: allow one probe
        return True


# ─────────────────────────────────────────────
# Service Registry
# ─────────────────────────────────────────────

class ServiceRegistry:
    HEARTBEAT_TIMEOUT = 15  # seconds before a service is marked unhealthy
    HEALTH_CHECK_INTERVAL = 5

    def __init__(self, lb_strategy: str = "round_robin"):
        self._lock = threading.RLock()
        # service_name → {instance_id → ServiceInstance}
        self._services: dict[str, dict[str, ServiceInstance]] = defaultdict(dict)
        self._circuit_breakers: dict[str, CircuitBreaker] = {}

        self._rr = RoundRobinBalancer()
        self._lc = LeastConnectionsBalancer()
        self._wrr = WeightedRoundRobinBalancer()
        self.lb_strategy = lb_strategy

        # Stats
        self._request_counts: dict[str, int] = defaultdict(int)

        # Start background health-check thread
        self._running = True
        self._health_thread = threading.Thread(target=self._health_monitor_loop, daemon=True)
        self._health_thread.start()
        logger.info(f"Registry started | LB strategy: {lb_strategy}")

    # ── Registration ──────────────────────────

    def register(self, data: dict) -> ServiceInstance:
        required = {"service_name", "instance_id", "host", "port"}
        if not required.issubset(data):
            raise ValueError(f"Missing fields: {required - data.keys()}")

        inst = ServiceInstance(**{k: data[k] for k in ServiceInstance.__dataclass_fields__ if k in data})
        with self._lock:
            self._services[inst.service_name][inst.instance_id] = inst
            if inst.service_name not in self._circuit_breakers:
                self._circuit_breakers[inst.service_name] = CircuitBreaker(inst.service_name)
        logger.info(f"[REGISTER] {inst.service_name}/{inst.instance_id} @ {inst.address}")
        return inst

    def deregister(self, service_name: str, instance_id: str) -> bool:
        with self._lock:
            if service_name in self._services and instance_id in self._services[service_name]:
                self._services[service_name][instance_id].status = "DEREGISTERED"
                del self._services[service_name][instance_id]
                logger.info(f"[DEREGISTER] {service_name}/{instance_id}")
                return True
        return False

    def heartbeat(self, service_name: str, instance_id: str) -> bool:
        with self._lock:
            inst = self._services.get(service_name, {}).get(instance_id)
            if inst:
                inst.last_heartbeat = time.time()
                inst.status = "HEALTHY"
                return True
        return False

    # ── Discovery ─────────────────────────────

    def discover(self, service_name: str, strategy: Optional[str] = None) -> Optional[ServiceInstance]:
        strategy = strategy or self.lb_strategy
        with self._lock:
            cb = self._circuit_breakers.get(service_name)
            if cb and not cb.allow_request():
                logger.warning(f"[CIRCUIT OPEN] {service_name} — request blocked")
                return None

            instances = [i for i in self._services.get(service_name, {}).values()
                         if i.status == "HEALTHY"]

        if not instances:
            return None

        self._request_counts[service_name] += 1

        if strategy == "least_connections":
            return self._lc.pick(instances)
        elif strategy == "weighted_round_robin":
            return self._wrr.pick(service_name, instances)
        else:  # default: round_robin
            return self._rr.pick(service_name, instances)

    def list_services(self) -> dict:
        with self._lock:
            return {
                name: [i.to_dict() for i in insts.values()]
                for name, insts in self._services.items()
            }

    def get_stats(self) -> dict:
        with self._lock:
            total_healthy = sum(
                1 for insts in self._services.values()
                for i in insts.values() if i.status == "HEALTHY"
            )
            return {
                "total_services": len(self._services),
                "total_healthy_instances": total_healthy,
                "request_counts": dict(self._request_counts),
                "lb_strategy": self.lb_strategy,
                "circuit_breakers": {
                    name: cb.state for name, cb in self._circuit_breakers.items()
                },
            }

    # ── Background Health Monitor ──────────────

    def _health_monitor_loop(self):
        while self._running:
            time.sleep(self.HEALTH_CHECK_INTERVAL)
            self._check_heartbeats()

    def _check_heartbeats(self):
        now = time.time()
        to_remove = []
        with self._lock:
            for svc, insts in self._services.items():
                for iid, inst in insts.items():
                    age = now - inst.last_heartbeat
                    if age > self.HEARTBEAT_TIMEOUT and inst.status == "HEALTHY":
                        inst.status = "UNHEALTHY"
                        logger.warning(f"[UNHEALTHY] {svc}/{iid} — no heartbeat for {age:.1f}s")
                        cb = self._circuit_breakers.get(svc)
                        if cb:
                            cb.record_failure()
                        to_remove.append((svc, iid))

            for svc, iid in to_remove:
                if svc in self._services and iid in self._services[svc]:
                    del self._services[svc][iid]
                    logger.info(f"[AUTO-REMOVE] {svc}/{iid} removed from pool")

    def stop(self):
        self._running = False


# ─────────────────────────────────────────────
# HTTP Request Handler
# ─────────────────────────────────────────────

_registry: Optional[ServiceRegistry] = None  # module-level singleton


class RegistryHandler(BaseHTTPRequestHandler):
    """Simple REST API over HTTP for the registry."""

    def log_message(self, fmt, *args):
        pass  # suppress default CLF logging; we use our own

    def _send_json(self, status: int, payload: dict):
        body = json.dumps(payload, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path.rstrip("/")
        qs = dict(urllib.parse.parse_qsl(parsed.query))

        if path == "/health":
            self._send_json(200, {"status": "UP"})

        elif path == "/services":
            self._send_json(200, _registry.list_services())

        elif path == "/stats":
            self._send_json(200, _registry.get_stats())

        elif path.startswith("/discover/"):
            svc = path[len("/discover/"):]
            strategy = qs.get("strategy")
            inst = _registry.discover(svc, strategy)
            if inst:
                self._send_json(200, inst.to_dict())
            else:
                self._send_json(404, {"error": f"No healthy instance for '{svc}'"})

        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        path = self.path.rstrip("/")

        if path == "/register":
            try:
                data = self._read_body()
                inst = _registry.register(data)
                self._send_json(201, inst.to_dict())
            except (ValueError, TypeError) as e:
                self._send_json(400, {"error": str(e)})

        elif path.startswith("/heartbeat/"):
            # POST /heartbeat/<service_name>/<instance_id>
            parts = path[len("/heartbeat/"):].split("/")
            if len(parts) == 2:
                ok = _registry.heartbeat(parts[0], parts[1])
                self._send_json(200 if ok else 404, {"ok": ok})
            else:
                self._send_json(400, {"error": "Use /heartbeat/<service>/<instance_id>"})

        else:
            self._send_json(404, {"error": "Not found"})

    def do_DELETE(self):
        path = self.path.rstrip("/")
        # DELETE /deregister/<service_name>/<instance_id>
        if path.startswith("/deregister/"):
            parts = path[len("/deregister/"):].split("/")
            if len(parts) == 2:
                ok = _registry.deregister(parts[0], parts[1])
                self._send_json(200 if ok else 404, {"ok": ok})
            else:
                self._send_json(400, {"error": "Use /deregister/<service>/<instance_id>"})
        else:
            self._send_json(404, {"error": "Not found"})


# ─────────────────────────────────────────────
# Entry Point
# ─────────────────────────────────────────────

def run_registry(host: str = "127.0.0.1", port: int = 8500, lb_strategy: str = "round_robin"):
    global _registry
    _registry = ServiceRegistry(lb_strategy=lb_strategy)
    server = HTTPServer((host, port), RegistryHandler)
    logger.info(f"Registry listening on http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Registry shutting down")
    finally:
        _registry.stop()
        server.server_close()


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Service Registry Server")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8500)
    ap.add_argument("--lb", default="round_robin", choices=["round_robin", "least_connections", "weighted_round_robin"])
    args = ap.parse_args()
    run_registry(args.host, args.port, args.lb)