"""
Test Suite — Distributed Service Discovery System
===================================================
Tests cover:
  - Registration / deregistration
  - Heartbeat & health monitoring
  - Discovery with all three LB strategies
  - Circuit breaker logic
  - Client SDK
  - Multi-instance load distribution
  - Concurrent access (thread safety)
"""

import json
import sys
import threading
import time
import unittest
import urllib.request

sys.path.insert(0, ".")
from registry.registry_server import ServiceRegistry, ServiceInstance
from client.discovery_client import DiscoveryClient


# ─────────────────────────────────────────────
# Unit tests (no HTTP server needed)
# ─────────────────────────────────────────────

class TestRegistration(unittest.TestCase):

    def setUp(self):
        self.reg = ServiceRegistry(lb_strategy="round_robin")

    def tearDown(self):
        self.reg.stop()

    def _inst(self, name="svc-a", iid="inst-1", port=9001):
        return {"service_name": name, "instance_id": iid, "host": "127.0.0.1", "port": port}

    def test_register_and_discover(self):
        self.reg.register(self._inst())
        result = self.reg.discover("svc-a")
        self.assertIsNotNone(result)
        self.assertEqual(result.service_name, "svc-a")

    def test_deregister(self):
        self.reg.register(self._inst())
        ok = self.reg.deregister("svc-a", "inst-1")
        self.assertTrue(ok)
        self.assertIsNone(self.reg.discover("svc-a"))

    def test_missing_fields_raise(self):
        with self.assertRaises((ValueError, TypeError)):
            self.reg.register({"service_name": "svc-a"})  # missing host/port/instance_id

    def test_list_services(self):
        self.reg.register(self._inst("alpha", "a1", 9001))
        self.reg.register(self._inst("beta",  "b1", 9002))
        svcs = self.reg.list_services()
        self.assertIn("alpha", svcs)
        self.assertIn("beta",  svcs)

    def test_heartbeat_updates_timestamp(self):
        self.reg.register(self._inst())
        t_before = time.time()
        time.sleep(0.1)
        self.reg.heartbeat("svc-a", "inst-1")
        inst = list(self.reg._services["svc-a"].values())[0]
        self.assertGreater(inst.last_heartbeat, t_before)

    def test_heartbeat_nonexistent_returns_false(self):
        self.assertFalse(self.reg.heartbeat("no-svc", "no-inst"))


class TestLoadBalancing(unittest.TestCase):

    def setUp(self):
        self.reg = ServiceRegistry(lb_strategy="round_robin")
        for i in range(3):
            self.reg.register({
                "service_name": "web",
                "instance_id": f"inst-{i}",
                "host": "127.0.0.1",
                "port": 9000 + i,
            })

    def tearDown(self):
        self.reg.stop()

    def test_round_robin_distributes_evenly(self):
        seen = set()
        for _ in range(6):
            inst = self.reg.discover("web", strategy="round_robin")
            self.assertIsNotNone(inst)
            seen.add(inst.instance_id)
        self.assertEqual(len(seen), 3, "All 3 instances should be hit")

    def test_least_connections_picks_min(self):
        # manually set connection counts
        instances = list(self.reg._services["web"].values())
        instances[0].active_connections = 10
        instances[1].active_connections = 2
        instances[2].active_connections = 5
        inst = self.reg.discover("web", strategy="least_connections")
        self.assertEqual(inst.active_connections, 2)

    def test_weighted_round_robin(self):
        self.reg2 = ServiceRegistry(lb_strategy="weighted_round_robin")
        self.reg2.register({"service_name": "calc", "instance_id": "heavy", "host": "127.0.0.1", "port": 8001, "weight": 3})
        self.reg2.register({"service_name": "calc", "instance_id": "light", "host": "127.0.0.1", "port": 8002, "weight": 1})
        counts = {"heavy": 0, "light": 0}
        for _ in range(40):
            inst = self.reg2.discover("calc", strategy="weighted_round_robin")
            counts[inst.instance_id] += 1
        self.reg2.stop()
        # heavy should get ~3x more traffic
        self.assertGreater(counts["heavy"], counts["light"] * 2)

    def test_no_instances_returns_none(self):
        self.assertIsNone(self.reg.discover("ghost-service"))


class TestCircuitBreaker(unittest.TestCase):

    def setUp(self):
        self.reg = ServiceRegistry()
        self.reg.register({
            "service_name": "payment",
            "instance_id": "pay-1",
            "host": "127.0.0.1",
            "port": 8999,
        })

    def tearDown(self):
        self.reg.stop()

    def test_circuit_opens_after_threshold(self):
        cb = self.reg._circuit_breakers["payment"]
        for _ in range(cb.FAILURE_THRESHOLD):
            cb.record_failure()
        self.assertEqual(cb.state, "OPEN")

    def test_open_circuit_blocks_requests(self):
        cb = self.reg._circuit_breakers["payment"]
        for _ in range(cb.FAILURE_THRESHOLD):
            cb.record_failure()
        # discovery should return None (circuit open)
        result = self.reg.discover("payment")
        self.assertIsNone(result)

    def test_circuit_transitions_to_half_open(self):
        from registry.registry_server import CircuitBreaker
        cb = CircuitBreaker("test")
        for _ in range(cb.FAILURE_THRESHOLD):
            cb.record_failure()
        # Fast-forward the recovery timeout
        cb.opened_at -= (cb.RECOVERY_TIMEOUT + 1)
        self.assertTrue(cb.allow_request())
        self.assertEqual(cb.state, "HALF_OPEN")

    def test_success_closes_circuit(self):
        cb = self.reg._circuit_breakers["payment"]
        for _ in range(cb.FAILURE_THRESHOLD):
            cb.record_failure()
        cb.record_success()
        self.assertEqual(cb.state, "CLOSED")
        self.assertEqual(cb.failure_count, 0)


class TestHeartbeatTimeout(unittest.TestCase):
    """Speed up timeouts for testing."""

    def test_unhealthy_service_auto_removed(self):
        reg = ServiceRegistry()
        reg.HEARTBEAT_TIMEOUT = 0.1  # 100ms for testing
        reg.register({
            "service_name": "stale-svc",
            "instance_id": "stale-1",
            "host": "127.0.0.1",
            "port": 7777,
        })
        # Directly age the heartbeat
        inst = list(reg._services["stale-svc"].values())[0]
        inst.last_heartbeat = time.time() - 1  # 1 second ago
        reg._check_heartbeats()
        result = reg.discover("stale-svc")
        reg.stop()
        self.assertIsNone(result, "Stale service should be removed from pool")


class TestThreadSafety(unittest.TestCase):

    def test_concurrent_registrations(self):
        reg = ServiceRegistry()
        errors = []

        def register_batch(start):
            for i in range(start, start + 20):
                try:
                    reg.register({
                        "service_name": "stress-svc",
                        "instance_id": f"inst-{i}",
                        "host": "127.0.0.1",
                        "port": 10000 + i,
                    })
                except Exception as e:
                    errors.append(e)

        threads = [threading.Thread(target=register_batch, args=(i * 20,)) for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        reg.stop()
        self.assertEqual(len(errors), 0, f"Errors during concurrent registration: {errors}")
        # Verify count
        count = sum(len(v) for v in reg._services.values())
        self.assertEqual(count, 100)


# ─────────────────────────────────────────────
# Integration: spin up a real registry + client
# ─────────────────────────────────────────────

class TestIntegration(unittest.TestCase):
    """
    Spins up the registry HTTP server on a free port and tests the full HTTP API.
    """

    REG_PORT = 18500

    @classmethod
    def setUpClass(cls):
        # Import here to avoid circular issues
        from registry.registry_server import run_registry, _registry
        import registry.registry_server as reg_module

        cls.reg_module = reg_module

        def _run():
            run_registry("127.0.0.1", cls.REG_PORT)

        cls.server_thread = threading.Thread(target=_run, daemon=True)
        cls.server_thread.start()
        # Wait for server to be ready
        for _ in range(20):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{cls.REG_PORT}/health", timeout=1):
                    break
            except Exception:
                time.sleep(0.2)

        cls.client = DiscoveryClient(f"http://127.0.0.1:{cls.REG_PORT}")

    def _reg_payload(self, name, iid, port):
        return {
            "service_name": name,
            "instance_id": iid,
            "host": "127.0.0.1",
            "port": port,
        }

    def _post(self, path, payload):
        url = f"http://127.0.0.1:{self.REG_PORT}{path}"
        body = json.dumps(payload).encode()
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())

    def _delete(self, path):
        url = f"http://127.0.0.1:{self.REG_PORT}{path}"
        req = urllib.request.Request(url, method="DELETE")
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())

    def test_registry_health(self):
        self.assertTrue(self.client.registry_healthy())

    def test_full_register_discover_deregister(self):
        self._post("/register", self._reg_payload("api-svc", "api-1", 19001))
        inst = self.client.discover("api-svc", bypass_cache=True)
        self.assertIsNotNone(inst)
        self.assertEqual(inst["service_name"], "api-svc")
        ok = self._delete("/deregister/api-svc/api-1")
        self.assertTrue(ok["ok"])
        inst2 = self.client.discover("api-svc", bypass_cache=True)
        self.assertIsNone(inst2)

    def test_heartbeat_endpoint(self):
        self._post("/register", self._reg_payload("hb-svc", "hb-1", 19002))
        resp = self._post("/heartbeat/hb-svc/hb-1", {})
        self.assertTrue(resp["ok"])
        self._delete("/deregister/hb-svc/hb-1")

    def test_list_services(self):
        self._post("/register", self._reg_payload("list-svc", "ls-1", 19003))
        svcs = self.client.list_all()
        self.assertIn("list-svc", svcs)
        self._delete("/deregister/list-svc/ls-1")

    def test_stats_endpoint(self):
        stats = self.client.get_stats()
        self.assertIn("total_services", stats)
        self.assertIn("lb_strategy", stats)

    def test_load_balancing_via_http(self):
        for i in range(3):
            self._post("/register", self._reg_payload("lb-svc", f"lb-{i}", 19010 + i))
        seen = set()
        for _ in range(9):
            inst = self.client.discover("lb-svc", bypass_cache=True)
            if inst:
                seen.add(inst["instance_id"])
        self.assertEqual(len(seen), 3)
        for i in range(3):
            self._delete(f"/deregister/lb-svc/lb-{i}")


if __name__ == "__main__":
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(unittest.TestLoader().loadTestsFromModule(sys.modules[__name__]))
    sys.exit(0 if result.wasSuccessful() else 1)
