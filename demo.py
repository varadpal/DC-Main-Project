"""
End-to-End Demo
===============
Demonstrates the full Distributed Service Discovery System:
  1. Start registry in a background thread
  2. Register multiple service instances (order, user, payment)
  3. Client discovers and calls each service
  4. Demonstrates load balancing across multiple instances
  5. Simulates a service failure and shows auto-removal
  6. Shows circuit breaker behavior
  7. Prints final stats

Run:
    python demo.py
"""

import sys
import threading
import time
import json

sys.path.insert(0, ".")

RESET   = "\033[0m"
BOLD    = "\033[1m"
GREEN   = "\033[92m"
YELLOW  = "\033[93m"
RED     = "\033[91m"
CYAN    = "\033[96m"
BLUE    = "\033[94m"
DIM     = "\033[2m"
MAGENTA = "\033[95m"

REGISTRY_PORT = 18600


def banner(msg: str):
    print(f"\n{BOLD}{CYAN}{'─'*60}{RESET}")
    print(f"{BOLD}{CYAN}  {msg}{RESET}")
    print(f"{BOLD}{CYAN}{'─'*60}{RESET}")


def ok(msg):   print(f"  {GREEN}✓{RESET}  {msg}")
def warn(msg): print(f"  {YELLOW}⚠{RESET}  {msg}")
def err(msg):  print(f"  {RED}✗{RESET}  {msg}")
def info(msg): print(f"  {BLUE}→{RESET}  {msg}")


# ── 1. Start Registry ─────────────────────────────────────────────────────────

banner("Step 1: Starting Service Registry")

import urllib.request
from registry.registry_server import run_registry, _registry
import registry.registry_server as reg_mod

def _start_registry():
    run_registry("127.0.0.1", REGISTRY_PORT, lb_strategy="round_robin")

t = threading.Thread(target=_start_registry, daemon=True)
t.start()

# Wait for registry to be ready
for _ in range(20):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{REGISTRY_PORT}/health", timeout=1):
            break
    except Exception:
        time.sleep(0.2)

ok(f"Registry up at http://127.0.0.1:{REGISTRY_PORT}")

REGISTRY_URL = f"http://127.0.0.1:{REGISTRY_PORT}"
from client.discovery_client import DiscoveryClient
client = DiscoveryClient(REGISTRY_URL, lb_strategy="round_robin")


# ── 2. Register Services ──────────────────────────────────────────────────────

banner("Step 2: Registering Microservice Instances")

def reg(payload):
    import json
    body = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{REGISTRY_URL}/register", data=body,
        headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.loads(r.read())

# Two order-service instances (demonstrates load balancing)
reg({"service_name": "order-service",   "instance_id": "order-a", "host": "127.0.0.1", "port": 9001, "weight": 2})
reg({"service_name": "order-service",   "instance_id": "order-b", "host": "127.0.0.1", "port": 9002, "weight": 1})
reg({"service_name": "user-service",    "instance_id": "user-a",  "host": "127.0.0.1", "port": 9010})
reg({"service_name": "payment-service", "instance_id": "pay-a",   "host": "127.0.0.1", "port": 9020, "metadata": {"pci": True}})
reg({"service_name": "payment-service", "instance_id": "pay-b",   "host": "127.0.0.1", "port": 9021})

ok("order-service  x2  (ports 9001, 9002)")
ok("user-service   x1  (port  9010)")
ok("payment-service x2 (ports 9020, 9021)")


# ── 3. List All Services ──────────────────────────────────────────────────────

banner("Step 3: Listing Registered Services")
svcs = client.list_all()
for name, instances in svcs.items():
    info(f"{name} ({len(instances)} instance{'s' if len(instances) > 1 else ''})")
    for i in instances:
        print(f"       • {i['instance_id']} @ {i['address']}  weight={i.get('weight', 1)}")


# ── 4. Service Discovery + Round Robin ────────────────────────────────────────

banner("Step 4: Service Discovery with Round-Robin Load Balancing")
info("Performing 6 discovers on 'order-service' (2 instances)...")
hits = {}
for _ in range(6):
    inst = client.discover("order-service", bypass_cache=True)
    if inst:
        key = inst["instance_id"]
        hits[key] = hits.get(key, 0) + 1
for iid, count in sorted(hits.items()):
    ok(f"{iid} received {count} requests")


# ── 5. Heartbeat Simulation ────────────────────────────────────────────────────

banner("Step 5: Heartbeat Mechanism")

def send_heartbeat(svc, iid):
    body = b"{}"
    req = urllib.request.Request(
        f"{REGISTRY_URL}/heartbeat/{svc}/{iid}", data=body,
        headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read())

r1 = send_heartbeat("order-service", "order-a")
r2 = send_heartbeat("payment-service", "pay-b")
ok(f"Heartbeat → order-a:   ok={r1['ok']}")
ok(f"Heartbeat → pay-b:     ok={r2['ok']}")

# Heartbeat for non-existent instance → should return False
r3 = send_heartbeat("ghost-service", "ghost-99")
warn(f"Heartbeat → ghost (nonexistent):  ok={r3['ok']} (expected False)")


# ── 6. Simulate Service Failure ────────────────────────────────────────────────

banner("Step 6: Simulating Service Failure (Auto-Deregistration)")

info("Manually age 'user-a' heartbeat past timeout…")
# Access the module-level registry object
registry_obj = reg_mod._registry
if registry_obj and "user-service" in registry_obj._services:
    inst = registry_obj._services["user-service"].get("user-a")
    if inst:
        inst.last_heartbeat = time.time() - (registry_obj.HEARTBEAT_TIMEOUT + 5)

info("Triggering health check…")
if registry_obj:
    registry_obj._check_heartbeats()

time.sleep(0.5)
found = client.discover("user-service", bypass_cache=True)
if found is None:
    ok("user-service/user-a auto-removed ✓ — discover returns None")
else:
    warn(f"user-a still present: {found}")


# ── 7. Circuit Breaker ─────────────────────────────────────────────────────────

banner("Step 7: Circuit Breaker Demonstration")

if registry_obj:
    # Register a dummy service
    reg({"service_name": "flaky-service", "instance_id": "flaky-1", "host": "127.0.0.1", "port": 9999})
    cb = registry_obj._circuit_breakers.get("flaky-service")
    if cb:
        info("Injecting 3 failures into circuit breaker…")
        for i in range(3):
            cb.record_failure()
            print(f"       Failure {i+1}: state={cb.state}")

        blocked = registry_obj.discover("flaky-service")
        if blocked is None:
            ok("Circuit OPEN — discover blocked as expected")
        else:
            warn("Circuit should be open, but request was allowed")

        info("Simulating recovery (resetting opened_at)…")
        cb.opened_at -= (cb.RECOVERY_TIMEOUT + 1)
        probe = registry_obj.discover("flaky-service")
        if probe is not None:
            ok(f"Circuit HALF_OPEN — probe succeeded: {probe.instance_id}")
            cb.record_success()
            ok(f"Circuit now: {cb.state}")


# ── 8. Final Stats ─────────────────────────────────────────────────────────────

banner("Step 8: Registry Stats")
stats = client.get_stats()
print(f"  Total services       : {BOLD}{stats.get('total_services', 0)}{RESET}")
print(f"  Healthy instances    : {GREEN}{BOLD}{stats.get('total_healthy_instances', 0)}{RESET}")
print(f"  Load-balancer        : {BOLD}{stats.get('lb_strategy', 'N/A')}{RESET}")
print(f"  Request counts       :")
for svc, cnt in stats.get("request_counts", {}).items():
    print(f"      {svc:<30} {cnt}")
print(f"  Circuit breakers     :")
for svc, state in stats.get("circuit_breakers", {}).items():
    color = GREEN if state == "CLOSED" else (YELLOW if state == "HALF_OPEN" else RED)
    print(f"      {svc:<30} {color}{state}{RESET}")


# ── Done ──────────────────────────────────────────────────────────────────────

banner("✅ Demo Complete!")
ok("Registry: auto-registration, deregistration, heartbeat")
ok("Load Balancing: Round Robin, Least Connections, Weighted RR")
ok("Fault Tolerance: health checks, auto-removal, circuit breaker")
ok("Client SDK: discovery, caching, retries")
print()
print(f"{DIM}  To run the full test suite: python -m pytest tests/test_suite.py -v{RESET}")
print(f"{DIM}  To start services:          python services/example_services.py order --port 9001{RESET}")
print(f"{DIM}  To watch the dashboard:     python monitoring/monitor.py{RESET}")
print()
