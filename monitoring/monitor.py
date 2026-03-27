"""
Registry Monitor
================
A terminal dashboard that continuously polls the registry
and displays service health, instance counts, and request stats.

Usage:
    python monitoring/monitor.py
    python monitoring/monitor.py --registry http://127.0.0.1:8500 --interval 3
"""

import json
import os
import sys
import time
import argparse
import urllib.request
from datetime import datetime

# ANSI colors
RESET  = "\033[0m"
BOLD   = "\033[1m"
GREEN  = "\033[92m"
YELLOW = "\033[93m"
RED    = "\033[91m"
CYAN   = "\033[96m"
BLUE   = "\033[94m"
DIM    = "\033[2m"
MAGENTA = "\033[95m"


def fetch(url: str) -> dict:
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return json.loads(r.read())
    except Exception:
        return {}


def clear():
    os.system("clear" if os.name != "nt" else "cls")


def render(registry_url: str):
    services = fetch(f"{registry_url}/services")
    stats = fetch(f"{registry_url}/stats")

    clear()
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"{BOLD}{CYAN}{'═'*62}{RESET}")
    print(f"{BOLD}{CYAN}  🔍 Distributed Service Discovery — Live Monitor{RESET}")
    print(f"{BOLD}{CYAN}{'═'*62}{RESET}")
    print(f"  {DIM}Registry : {registry_url}{RESET}")
    print(f"  {DIM}Updated  : {now}{RESET}")
    print(f"  LB Strategy : {BOLD}{stats.get('lb_strategy', 'N/A')}{RESET}")
    print()

    if not services:
        print(f"  {RED}⚠ Registry unreachable or no services registered.{RESET}")
        print(f"  {DIM}Start the registry: python registry/registry_server.py{RESET}")
        print()
        return

    # ── Summary row ──────────────────────────
    total_svc = stats.get("total_services", 0)
    total_inst = stats.get("total_healthy_instances", 0)
    print(f"  {BOLD}Services: {GREEN}{total_svc}{RESET}  |  "
          f"Healthy Instances: {GREEN}{total_inst}{RESET}")
    print()

    # ── Per-service table ─────────────────────
    print(f"  {BOLD}{'SERVICE':<22}{'INSTANCE':<26}{'ADDRESS':<20}STATUS{RESET}")
    print(f"  {'─'*22}{'─'*26}{'─'*20}{'─'*10}")

    request_counts = stats.get("request_counts", {})
    circuit_breakers = stats.get("circuit_breakers", {})

    for svc_name, instances in sorted(services.items()):
        reqs = request_counts.get(svc_name, 0)
        cb_state = circuit_breakers.get(svc_name, "CLOSED")
        cb_color = RED if cb_state == "OPEN" else (YELLOW if cb_state == "HALF_OPEN" else GREEN)

        for i, inst in enumerate(instances):
            prefix = svc_name if i == 0 else ""
            status = inst.get("status", "?")
            s_color = GREEN if status == "HEALTHY" else RED
            hb_age = time.time() - inst.get("last_heartbeat", time.time())
            hb_str = f"{hb_age:.0f}s ago"
            print(
                f"  {BLUE}{prefix:<22}{RESET}"
                f"{DIM}{inst['instance_id']:<26}{RESET}"
                f"{inst['address']:<20}"
                f"{s_color}{status}{RESET}"
            )
            if i == len(instances) - 1:
                # Print service-level meta
                print(
                    f"  {' '*22}"
                    f"{DIM}{'Circuit Breaker:':<26}{RESET}"
                    f"{cb_color}{cb_state:<20}{RESET}"
                    f"{DIM}Requests: {reqs}{RESET}"
                )
        print()

    # ── Circuit Breakers ──────────────────────
    if circuit_breakers:
        print(f"  {BOLD}Circuit Breakers{RESET}")
        for name, state in circuit_breakers.items():
            color = GREEN if state == "CLOSED" else (YELLOW if state == "HALF_OPEN" else RED)
            print(f"    {name:<30} {color}{state}{RESET}")
        print()

    print(f"{DIM}  Press Ctrl+C to exit{RESET}")


def main():
    ap = argparse.ArgumentParser(description="Registry Monitor")
    ap.add_argument("--registry", default="http://127.0.0.1:8500")
    ap.add_argument("--interval", type=float, default=3.0)
    args = ap.parse_args()

    print(f"Starting monitor for {args.registry} (interval={args.interval}s) ...")
    time.sleep(1)

    try:
        while True:
            render(args.registry)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nMonitor stopped.")


if __name__ == "__main__":
    main()
