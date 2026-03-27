"""
Example Microservices
=====================
Three sample services that demonstrate auto-registration, heartbeat,
and route handling.

Run each in a separate process / terminal:
    python services/example_services.py order   --port 9001
    python services/example_services.py user    --port 9002
    python services/example_services.py payment --port 9003
    python services/example_services.py order   --port 9004  # second instance
"""

import sys
import time
import random
import argparse

sys.path.insert(0, ".")
from services.microservice_base import MicroService


# ─────────────────────────────────────────────
# Order Service
# ─────────────────────────────────────────────

ORDERS = [
    {"id": "ORD-001", "product": "Laptop", "qty": 1, "status": "shipped"},
    {"id": "ORD-002", "product": "Phone",  "qty": 2, "status": "processing"},
    {"id": "ORD-003", "product": "Tablet", "qty": 1, "status": "delivered"},
]


def build_order_service(host: str, port: int, registry_url: str, weight: int = 1) -> MicroService:
    svc = MicroService(
        "order-service", host, port,
        registry_url=registry_url,
        weight=weight,
        metadata={"version": "1.0", "team": "commerce"},
    )

    def get_orders(_req):
        # Simulate variable latency
        time.sleep(random.uniform(0.01, 0.05))
        return {"service": "order-service", "port": port, "orders": ORDERS}

    def get_order_by_id(req):
        order_id = req.path.split("/")[-1]
        order = next((o for o in ORDERS if o["id"] == order_id), None)
        return order if order else {"error": "Order not found"}

    svc.add_route("/orders", get_orders)
    svc.add_route("/orders/ORD-001", get_order_by_id)
    svc.add_route("/orders/ORD-002", get_order_by_id)
    svc.add_route("/orders/ORD-003", get_order_by_id)
    return svc


# ─────────────────────────────────────────────
# User Service
# ─────────────────────────────────────────────

USERS = [
    {"id": "USR-001", "name": "Alice Kumar",  "email": "alice@example.com", "role": "admin"},
    {"id": "USR-002", "name": "Bob Sharma",   "email": "bob@example.com",   "role": "user"},
    {"id": "USR-003", "name": "Carol Singh",  "email": "carol@example.com", "role": "user"},
]


def build_user_service(host: str, port: int, registry_url: str, weight: int = 1) -> MicroService:
    svc = MicroService(
        "user-service", host, port,
        registry_url=registry_url,
        weight=weight,
        metadata={"version": "2.1", "team": "identity"},
    )

    svc.add_route("/users", lambda _: {"service": "user-service", "port": port, "users": USERS})
    svc.add_route("/users/count", lambda _: {"count": len(USERS)})
    return svc


# ─────────────────────────────────────────────
# Payment Service
# ─────────────────────────────────────────────

def build_payment_service(host: str, port: int, registry_url: str, weight: int = 1) -> MicroService:
    svc = MicroService(
        "payment-service", host, port,
        registry_url=registry_url,
        weight=weight,
        metadata={"version": "3.0", "team": "finance", "pci_compliant": True},
    )

    def process_payment(_req, body: dict):
        # Simulate payment processing
        success = random.random() > 0.1  # 90% success rate
        return {
            "service": "payment-service",
            "port": port,
            "transaction_id": f"TXN-{random.randint(10000, 99999)}",
            "status": "SUCCESS" if success else "FAILED",
            "amount": body.get("amount", 0),
        }

    svc.add_route("/payment/status", lambda _: {"status": "operational"})
    svc.add_post_route("/payment/process", process_payment)
    return svc


# ─────────────────────────────────────────────
# CLI entry point
# ─────────────────────────────────────────────

SERVICE_BUILDERS = {
    "order":   build_order_service,
    "user":    build_user_service,
    "payment": build_payment_service,
}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("service", choices=list(SERVICE_BUILDERS))
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--registry", default="http://127.0.0.1:8500")
    ap.add_argument("--weight", type=int, default=1)
    args = ap.parse_args()

    builder = SERVICE_BUILDERS[args.service]
    svc = builder(args.host, args.port, args.registry, args.weight)
    svc.start()
