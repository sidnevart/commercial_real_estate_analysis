"""
Изолированные пулы прокси с универсальным парсингом форматов и ротацией.

Поддерживаемые форматы строк:
  - ip:port@user:pass
  - ip:port:user:pass
  - http://user:pass@ip:port
  - http://ip:port
  - ip:port

Публичный module-level API сохранён для legacy-кода. Новые потребители должны
использовать ``get_cian_pool()`` или ``get_torgi_pool()``: состояние used/banned
у этих маршрутов независимое.
"""
from __future__ import annotations

import logging
import os
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

log = logging.getLogger(__name__)


def _default_proxy_file() -> Path:
    env = os.getenv("PROXY_FILE")
    if env:
        return Path(env)
    return Path(os.path.dirname(os.path.dirname(__file__))) / "proxies.txt"


def _parse_line(line: str) -> Optional[Dict[str, Any]]:
    """Распарсить строку в канонический credential-free key + URL."""
    s = line.strip()
    if not s or s.startswith("#") or s.startswith("//"):
        return None

    if "://" in s:
        s = s.split("://", 1)[1]

    user: Optional[str] = None
    password: Optional[str] = None

    def _is_hostport(value: str) -> bool:
        if ":" not in value:
            return False
        host, port = value.rsplit(":", 1)
        return (
            port.isdigit()
            and 1 <= int(port) <= 65535
            and ("." in host or ":" in host or host == "localhost")
        )

    if "@" in s:
        left, right = s.split("@", 1)
        if _is_hostport(right):
            hostpart, creds = right, left
        elif _is_hostport(left):
            hostpart, creds = left, right
        else:
            return None
        if ":" in creds:
            user, password = creds.split(":", 1)
        else:
            user, password = creds, ""
    else:
        parts = s.split(":")
        if len(parts) >= 4:
            host, port = parts[0], parts[1]
            creds = ":".join(parts[2:])
            user, password = creds.split(":", 1) if ":" in creds else (creds, "")
            hostpart = f"{host}:{port}"
        elif len(parts) == 3:
            host, port, user = parts
            password = ""
            hostpart = f"{host}:{port}"
        elif len(parts) == 2:
            hostpart = s
        else:
            hostpart = s

    if ":" in hostpart:
        host, port_s = hostpart.rsplit(":", 1)
    else:
        host, port_s = hostpart, ""

    host = host.strip()
    if not host or "@" in host:
        return None
    try:
        port = int(port_s) if port_s else 0
    except ValueError:
        return None
    if port <= 0:
        return None

    url = f"http://{user}:{password}@{host}:{port}" if user else f"http://{host}:{port}"
    return {
        "host": host,
        "port": port,
        "user": user,
        "password": password,
        "url": url,
        "key": f"{host}:{port}",
    }


def _key_of(proxy: Any) -> Optional[str]:
    if proxy is None:
        return None
    if isinstance(proxy, dict):
        return proxy.get("key")
    if isinstance(proxy, str):
        value = proxy.split("://", 1)[-1]
        if "@" in value:
            value = value.split("@", 1)[1]
        return value.strip()
    return None


class ProxyPool:
    """Thread-safe proxy pool with independent ban state."""

    def __init__(
        self,
        path: Optional[str | Path] = None,
        *,
        env_var: Optional[str] = None,
        fallback_env: str = "PROXY_FILE",
        name: str = "proxy",
    ) -> None:
        self._path = Path(path) if path else None
        self._env_var = env_var
        self._fallback_env = fallback_env
        self.name = name
        self._lock = threading.RLock()
        self._used: set[str] = set()
        self._banned: set[str] = set()
        self._cache: List[Dict[str, Any]] = []
        self._cache_mtime = 0.0
        self._cache_path: Optional[Path] = None

    def _proxy_file(self) -> Path:
        if self._path:
            return self._path
        if self._env_var:
            value = os.getenv(self._env_var)
            if value:
                return Path(value)
        if self._fallback_env:
            value = os.getenv(self._fallback_env)
            if value:
                return Path(value)
        return _default_proxy_file()

    def _load(self) -> List[Dict[str, Any]]:
        path = self._proxy_file()
        try:
            mtime = path.stat().st_mtime if path.exists() else 0.0
        except OSError:
            mtime = 0.0

        with self._lock:
            cache_changed = path != self._cache_path or mtime != self._cache_mtime
            if cache_changed:
                self._used.clear()
                self._banned.clear()
            if path == self._cache_path and mtime == self._cache_mtime and self._cache:
                return self._cache
            if not path.exists() or mtime == 0.0:
                log.warning("Файл прокси %s не существует или пуст", path)
                self._cache, self._cache_path, self._cache_mtime = [], path, mtime
                return self._cache

            proxies: List[Dict[str, Any]] = []
            with path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    parsed = _parse_line(line)
                    if parsed:
                        proxies.append(parsed)

            seen: set[str] = set()
            deduped: List[Dict[str, Any]] = []
            for proxy in proxies:
                if proxy["key"] in seen:
                    continue
                seen.add(proxy["key"])
                deduped.append(proxy)
            self._cache = deduped
            self._cache_path, self._cache_mtime = path, mtime
            log.info("Загружено %s прокси для пула %s из %s", len(self._cache), self.name, path)
            return self._cache

    def _pick(self) -> Optional[Dict[str, Any]]:
        proxies = self._load()
        if not proxies:
            return None
        with self._lock:
            available = [
                p for p in proxies
                if p["key"] not in self._used and p["key"] not in self._banned
            ]
            if not available:
                self._used.clear()
                available = [p for p in proxies if p["key"] not in self._banned]
            if not available:
                return None
            proxy = available[0]
            self._used.add(proxy["key"])
            return proxy

    def get(self) -> Optional[str]:
        proxy = self._pick()
        return proxy["url"] if proxy else None

    def get_raw(self) -> Optional[Dict[str, Any]]:
        return self._pick()

    def drop(self, proxy: Any) -> None:
        key = _key_of(proxy)
        if key:
            with self._lock:
                self._used.discard(key)

    def mark_banned(self, proxy: Any) -> None:
        key = _key_of(proxy)
        if not key:
            return
        with self._lock:
            self._used.discard(key)
            self._banned.add(key)
            log.info(
                "Прокси %s добавлен в бан-лист пула %s (всего banned: %s)",
                key,
                self.name,
                len(self._banned),
            )

    def count(self) -> int:
        return len(self._load())

    def list_proxies(self) -> List[Dict[str, Any]]:
        return list(self._load())

    def reset(self) -> None:
        with self._lock:
            self._used.clear()
            self._banned.clear()
            self._cache.clear()
            self._cache_mtime = 0.0
            self._cache_path = None

    def used_keys(self) -> set[str]:
        with self._lock:
            return set(self._used)

    def banned_keys(self) -> set[str]:
        with self._lock:
            return set(self._banned)


_default_pool = ProxyPool(name="default")
_cian_pool = ProxyPool(env_var="CIAN_PROXY_FILE", name="cian")
_torgi_pool = ProxyPool(env_var="TORGI_PROXY_FILE", name="torgi")


def get_cian_pool() -> ProxyPool:
    return _cian_pool


def get_torgi_pool() -> ProxyPool:
    return _torgi_pool


# Legacy module-level API ---------------------------------------------------
def get() -> Optional[str]:
    return _default_pool.get()


def get_raw() -> Optional[Dict[str, Any]]:
    return _default_pool.get_raw()


def drop(proxy: Any) -> None:
    _default_pool.drop(proxy)


def mark_banned(proxy: Any) -> None:
    _default_pool.mark_banned(proxy)


def count() -> int:
    return _default_pool.count()


def list_proxies() -> List[Dict[str, Any]]:
    return _default_pool.list_proxies()


def reset() -> None:
    _default_pool.reset()


def used_keys() -> set[str]:
    return _default_pool.used_keys()


def banned_keys() -> set[str]:
    return _default_pool.banned_keys()


def get_working_proxy_count() -> int:
    return count()


def test_proxy_connectivity(max_test: int = 3) -> List[str]:
    return [p["url"] for p in _default_pool.list_proxies()[:max_test]]
