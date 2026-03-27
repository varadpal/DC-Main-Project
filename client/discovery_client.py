"""
Service Discovery Client SDK
=============================
Provides high-level helpers for:
  - Discovering services (with caching & TTL)
  - Making HTTP calls via discovered addresses
  - Circuit-breaker-aware retries
"""

import json
import logging
import time
import urllib.request
import urllib.error
from typing import Optional

logger = logging.getLogger("DiscoveryClient")


class DiscoveryClient:
    """
    Client SDK that services / API gateways use to discover other services.

    Features:
      - TTL-based local cache (avoids hammering registry on every call)
      - Circuit-breaker awareness (skips open breakers)
      - Automatic retries with fallback
    """

    CACHE_TTL = 10  # seconds

    def __init__(
        self,
        registry_url: str = "http://127.0.0.1:8500",
        lb_strategy: str = "round_robin",
    ):
        self.registry_url = registry_url.rstrip("/")
        self.lb_strategy = lb_strategy
        self._cache: dict[str, tuple[float, dict]] = {}   # svc → (ts, instance_dict)

    # ── Core Discovery ────────────────────────

    def discover(self, service_name: str, bypass_cache: bool = False) -> Optional[dict]:
        """Return one healthy instance for *service_name* (load-balanced)."""
        now = time.time()
        if not bypass_cache and service_name in self._cache:
            ts, inst = self._cache[service_name]
            if now - ts < self.CACHE_TTL:
                return inst

        url = f"{self.registry_url}/discover/{service_name}?strategy={self.lb_strategy}"
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                inst = json.loads(resp.read())
                self._cache[service_name] = (now, inst)
                return inst
        except urllib.error.HTTPError as e:
            if e.code == 404:
                logger.warning(f"No healthy instance for '{service_name}'")
            else:
                logger.error(f"Registry error: {e}")
        except Exception as e:
            logger.error(f"Discovery failed: {e}")
        return None

    def call(
        self,
        service_name: str,
        path: str,
        method: str = "GET",
        body: Optional[dict] = None,
        retries: int = 2,
    ) -> Optional[dict]:
        """
        Discover *service_name* and make an HTTP call to *path*.
        Retries on failure (bypasses cache on retry).
        """
        path = path if path.startswith("/") else f"/{path}"
        for attempt in range(retries + 1):
            bypass = attempt > 0
            inst = self.discover(service_name, bypass_cache=bypass)
            if not inst:
                logger.error(f"[{service_name}] No instance available (attempt {attempt+1})")
                continue

            url = f"http://{inst['address']}{path}"
            try:
                if method.upper() == "POST" and body:
                    data = json.dumps(body).encode()
                    req = urllib.request.Request(
                        url, data=data,
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                else:
                    req = urllib.request.Request(url, method=method.upper())

                with urllib.request.urlopen(req, timeout=5) as resp:
                    result = json.loads(resp.read())
                    logger.info(f"[{service_name}] {method} {path} → 200 (instance {inst['instance_id']})")
                    return result

            except Exception as e:
                logger.warning(f"[{service_name}] Attempt {attempt+1} failed: {e}")
                # Invalidate cache so next attempt re-discovers
                self._cache.pop(service_name, None)

        return None

    # ── Utility ───────────────────────────────

    def list_all(self) -> dict:
        """Fetch all registered services from the registry."""
        try:
            with urllib.request.urlopen(f"{self.registry_url}/services", timeout=5) as r:
                return json.loads(r.read())
        except Exception as e:
            logger.error(f"list_all failed: {e}")
            return {}

    def get_stats(self) -> dict:
        try:
            with urllib.request.urlopen(f"{self.registry_url}/stats", timeout=5) as r:
                return json.loads(r.read())
        except Exception as e:
            logger.error(f"get_stats failed: {e}")
            return {}

    def registry_healthy(self) -> bool:
        try:
            with urllib.request.urlopen(f"{self.registry_url}/health", timeout=3) as r:
                data = json.loads(r.read())
                return data.get("status") == "UP"
        except Exception:
            return False
