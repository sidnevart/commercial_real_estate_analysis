"""
Пул прокси с универсальным парсингом форматов и ротацией.

Поддерживаемые форматы строк в proxies.txt:
  - ip:port@user:pass        (proxy-market, новый формат)
  - ip:port:user:pass        (старый формат)
  - http://user:pass@ip:port
  - http://ip:port
  - ip:port                   (без авторизации)

API:
  - get()       -> str | None   — 'http://user:pass@ip:port' для requests/aiohttp
  - get_raw()   -> dict | None  — {host, port, user, password, url, key} для Chrome
  - drop(proxy) -> None         — освободить (принимает url-строку ИЛИ dict из get_raw)
  - mark_banned(proxy)          — пометить banned (не выдаётся до сброса)
  - count() / list_proxies()

Ротация thread-safe (Lock). Канонический ключ прокси — 'host:port'.
"""
import os
import logging
import threading
from pathlib import Path
from typing import List, Optional, Dict, Any

log = logging.getLogger(__name__)

_lock = threading.RLock()
_used: set = set()        # ключи 'host:port', выданные в работу
_banned: set = set()      # ключи 'host:port', в бане
_cache: List[Dict[str, Any]] = []
_cache_mtime: float = 0.0
_cache_path: Optional[Path] = None


def _proxy_file() -> Path:
    """Путь к файлу прокси: env PROXY_FILE или <root>/proxies.txt."""
    env = os.getenv("PROXY_FILE")
    if env:
        return Path(env)
    return Path(os.path.dirname(os.path.dirname(__file__))) / "proxies.txt"


def _parse_line(line: str) -> Optional[Dict[str, Any]]:
    """Распарсить одну строку прокси в канонический dict."""
    s = line.strip()
    if not s or s.startswith('#') or s.startswith('//'):
        return None

    # Убираем протокол
    if '://' in s:
        s = s.split('://', 1)[1]

    user: Optional[str] = None
    password: Optional[str] = None

    def _is_hostport(x: str) -> bool:
        if ':' not in x:
            return False
        h, p = x.rsplit(':', 1)
        # порт — число; хост — IPv4 ('.'), IPv6 (':'/скобки) или localhost.
        # 'user:pass' не подходит: нет '.', нет ':', не 'localhost'.
        return p.isdigit() and 1 <= int(p) <= 65535 and ('.' in h or ':' in h or h == 'localhost')

    if '@' in s:
        left, right = s.split('@', 1)
        # Два варианта: 'host:port@user:pass' (proxy-market) или 'user:pass@host:port' (url-стиль).
        # Предпочитаем URL-стиль (right=host:port); иначе host:port@user:pass (left=host:port).
        if _is_hostport(right):
            hostpart, creds = right, left
        elif _is_hostport(left):
            hostpart, creds = left, right
        else:
            return None
        if ':' in creds:
            user, password = creds.split(':', 1)
        else:
            user, password = creds, ''
    else:
        # Без '@': 'host:port', 'host:port:user', 'host:port:user:pass' (pass может содержать ':').
        parts = s.split(':')
        if len(parts) >= 4:
            host, port_s = parts[0], parts[1]
            creds = ':'.join(parts[2:])  # пароль может содержать ':'
            user, password = (creds.split(':', 1) if ':' in creds else (creds, ''))
            hostpart = f"{host}:{port_s}"
        elif len(parts) == 3:
            host, port_s, user = parts
            password = ''
            hostpart = f"{host}:{port_s}"
        elif len(parts) == 2:
            hostpart = s
        else:
            hostpart = s

    if ':' in hostpart:
        host, port_s = hostpart.rsplit(':', 1)
    else:
        host, port_s = hostpart, ''

    host = host.strip()
    # Защита от мусора/мальформата (напр. '@' внутри hostpart при пароле с '@')
    if '@' in host:
        return None
    try:
        port = int(port_s) if port_s else 0
    except ValueError:
        return None

    if not host or port <= 0:
        return None

    if user:
        url = f"http://{user}:{password}@{host}:{port}"
    else:
        url = f"http://{host}:{port}"

    return {
        "host": host,
        "port": port,
        "user": user,
        "password": password,
        "url": url,
        "key": f"{host}:{port}",
    }


def _load() -> List[Dict[str, Any]]:
    """Загрузить/закешировать список прокси (с проверкой mtime файла)."""
    global _cache, _cache_mtime, _cache_path
    path = _proxy_file()
    try:
        mtime = path.stat().st_mtime if path.exists() else 0.0
    except OSError:
        mtime = 0.0

    with _lock:
        if path == _cache_path and mtime == _cache_mtime and _cache:
            return _cache

        if not path.exists() or mtime == 0.0:
            log.warning(f"Файл прокси {path} не существует или пуст")
            _cache, _cache_path, _cache_mtime = [], path, mtime
            return _cache

        proxies: List[Dict[str, Any]] = []
        with open(path, 'r', encoding='utf-8') as f:
            for line in f:
                parsed = _parse_line(line)
                if parsed:
                    proxies.append(parsed)

        # Дедуп по ключу
        seen = set()
        deduped = []
        for p in proxies:
            if p["key"] not in seen:
                seen.add(p["key"])
                deduped.append(p)

        _cache, _cache_path, _cache_mtime = deduped, path, mtime
        log.info(f"Загружено {len(_cache)} прокси из {path}")
        return _cache


def _pick(rotate: bool = True) -> Optional[Dict[str, Any]]:
    """Выбрать прокси (с ротацией/без)."""
    proxies = _load()
    if not proxies:
        return None

    with _lock:
        available = [p for p in proxies if p["key"] not in _used and p["key"] not in _banned]
        if not available:
            if rotate:
                # Всё использовано — сбрасываем used, banned оставляем
                _used.clear()
                available = [p for p in proxies if p["key"] not in _banned]
            if not available:
                # И banned сбрасываем (лучше плохой прокси, чем никакого)
                _banned.clear()
                _used.clear()
                available = list(proxies)

        # Детерминированный круг, чтобы разные потребители брали разные прокси
        proxy = available[0]
        _used.add(proxy["key"])
        return proxy


def get() -> Optional[str]:
    """Для requests/aiohttp: 'http://user:pass@ip:port' (или 'http://ip:port')."""
    p = _pick()
    if not p:
        return None
    log.debug(f"Выдан прокси {p['key']}")
    return p["url"]


def get_raw() -> Optional[Dict[str, Any]]:
    """Для Chrome: dict {host, port, user, password, url, key}."""
    return _pick()


def _key_of(proxy: Any) -> Optional[str]:
    if proxy is None:
        return None
    if isinstance(proxy, dict):
        return proxy.get("key")
    if isinstance(proxy, str):
        s = proxy
        if '://' in s:
            s = s.split('://', 1)[1]
        if '@' in s:
            s = s.split('@', 1)[1]
        return s.strip()
    return None


def drop(proxy: Any) -> None:
    """Освободить прокси (принимает url-строку или dict из get_raw)."""
    key = _key_of(proxy)
    if not key:
        return
    with _lock:
        _used.discard(key)


def mark_banned(proxy: Any) -> None:
    """Пометить прокси как забаненный — не выдаётся до исчерпания пула."""
    key = _key_of(proxy)
    if not key:
        return
    with _lock:
        _used.discard(key)
        _banned.add(key)
        log.info(f"Прокси {key} добавлен в бан-лист (всего banned: {len(_banned)})")


def count() -> int:
    return len(_load())


def list_proxies() -> List[Dict[str, Any]]:
    return list(_load())


# --- Testability ----------------------------------------------------------
def reset() -> None:
    """Сбросить состояние ротации/банов и кэш (для тестов)."""
    with _lock:
        _used.clear()
        _banned.clear()
        _cache.clear()
        global _cache_mtime, _cache_path
        _cache_mtime = 0.0
        _cache_path = None


def used_keys() -> set:
    with _lock:
        return set(_used)


def banned_keys() -> set:
    with _lock:
        return set(_banned)


# --- Legacy/compat ---------------------------------------------------------
def get_working_proxy_count() -> int:
    return count()


def test_proxy_connectivity(max_test: int = 3) -> List[str]:
    """Выдать до max_test url-прокси (без пометки used). Только для диагностики."""
    proxies = _load()
    return [p["url"] for p in proxies[:max_test]]