# Distributed Service Discovery System

A fully-featured implementation covering every concept from the case study presentation.

---

## Project Structure

```
service-discovery/
├── registry/
│   └── registry_server.py      # Central registry + all LB strategies + circuit breaker
├── services/
│   ├── microservice_base.py    # MicroService base class (auto-register + heartbeat)
│   └── example_services.py    # Order, User, Payment services
├── client/
│   └── discovery_client.py    # Client SDK (discover, call, cache, retry)
├── monitoring/
│   └── monitor.py             # Live terminal dashboard
├── tests/
│   └── test_suite.py          # 22 unit + integration tests
└── demo.py                    # End-to-end walkthrough (no deps needed)
```

---

## Quick Start

### 1 — Run the demo (everything in one script)
```bash
python demo.py
```

### 2 — Start each component separately

**Terminal 1 — Registry:**
```bash
python registry/registry_server.py --port 8500 --lb round_robin
```

**Terminal 2 — Order Service (instance 1):**
```bash
python services/example_services.py order --port 9001 --weight 2
```

**Terminal 3 — Order Service (instance 2, load-balanced):**
```bash
python services/example_services.py order --port 9002 --weight 1
```

**Terminal 4 — User & Payment Services:**
```bash
python services/example_services.py user    --port 9010
python services/example_services.py payment --port 9020
```

**Terminal 5 — Live Monitor:**
```bash
python monitoring/monitor.py
```

### 3 — Run the test suite
```bash
python tests/test_suite.py
```

---

## REST API (Registry)

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/health` | Registry health check |
| POST | `/register` | Register a service instance |
| DELETE | `/deregister/<svc>/<id>` | Remove an instance |
| POST | `/heartbeat/<svc>/<id>` | Send heartbeat |
| GET | `/discover/<svc>?strategy=...` | Get a healthy instance |
| GET | `/services` | List all services |
| GET | `/stats` | Registry statistics |

### Register payload
```json
{
  "service_name": "order-service",
  "instance_id": "order-a",
  "host": "127.0.0.1",
  "port": 9001,
  "weight": 2,
  "metadata": {"version": "1.0"}
}
```

---

## Load Balancing Strategies

| Strategy | Flag | Best for |
|----------|------|----------|
| Round Robin | `round_robin` | Homogeneous services |
| Least Connections | `least_connections` | Variable-duration tasks |
| Weighted Round Robin | `weighted_round_robin` | Mixed-capacity nodes |

```bash
# Start registry with a specific strategy
python registry/registry_server.py --lb least_connections

# Discover with per-request strategy override
GET /discover/order-service?strategy=weighted_round_robin
```

---

## Writing Your Own Microservice

```python
from services.microservice_base import MicroService

svc = MicroService(
    service_name="my-service",
    host="127.0.0.1",
    port=9100,
    registry_url="http://127.0.0.1:8500",
    weight=1,
)

svc.add_route("/items", lambda req: {"items": ["a", "b", "c"]})
svc.start()   # auto-registers, sends heartbeats, deregisters on Ctrl+C
```

---

## Using the Client SDK

```python
from client.discovery_client import DiscoveryClient

client = DiscoveryClient("http://127.0.0.1:8500", lb_strategy="round_robin")

# Discover an instance
inst = client.discover("order-service")
print(inst["address"])   # 127.0.0.1:9001

# Make a call (discover + HTTP in one step, with retries)
result = client.call("order-service", "/orders")
print(result)

# Check all services
print(client.list_all())
print(client.get_stats())
```

---

## Features Implemented

- ✅ Auto-registration on startup
- ✅ Heartbeat mechanism (configurable interval)  
- ✅ Auto-deregistration on shutdown or missed heartbeat
- ✅ Round Robin, Least Connections, Weighted Round Robin
- ✅ Circuit Breaker (CLOSED → OPEN → HALF_OPEN → CLOSED)
- ✅ Health check background thread
- ✅ Thread-safe concurrent access (RLock)
- ✅ Client SDK with TTL cache and retry logic
- ✅ REST HTTP API (no external dependencies)
- ✅ Terminal monitoring dashboard
- ✅ 22 automated tests (unit + integration)
