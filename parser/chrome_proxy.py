"""
Прокидывание авторизованных HTTP-прокси в Chrome (undetected-chromedriver).

Chrome не принимает user:password в --proxy-server. Два рабочих способа:

  1) extension  — unpacked MV3-расширение (webRequest + webRequestAuthProvider,
                  host_permissions <all_urls>, onAuthRequired asyncBlocking),
                  перехватывает proxy 407 и подставляет authCredentials.
                  Работает на Chrome-for-Testing / unbranded Chromium (его
                  использует undetected-chromedriver) с --load-extension.
  2) forwarder  — локальный no-auth HTTP-прокси (pproxy) на 127.0.0.1,
                  форвардящий в авторизованный upstream. Chrome ходит на
                  127.0.0.1:PORT без auth. Самый надёжный fallback.

Режим: env CHROME_PROXY_MODE = 'auto' | 'extension' | 'forwarder' | 'none'.
По умолчанию 'auto' = forwarder primary, fallback на extension.

headless НЕ трогаем здесь — им управляет chrome_singleton через driver_kwargs
(headless='new'). В extension-режиме только срезаем --disable-extensions /
--disable-plugins, мешающие загрузке расширения.

API:
  apply_proxy_to_options(opts, proxy_dict, mode=None) -> (opts, cleanup)
    proxy_dict — из parser.proxy_pool.get_raw(): {host,port,user,password,url,key}
    cleanup    — callable() для освобождения ресурсов (rm temp dir / kill subprocess)
"""
import os
import json
import shutil
import logging
import socket
import subprocess
import tempfile
from typing import Any, Callable, Dict, Optional, Tuple

log = logging.getLogger(__name__)

_NOOP: Callable[[], None] = lambda: None


class ProxySetupError(RuntimeError):
    """Raised when an authenticated proxy cannot be attached to Chrome."""


def _mode() -> str:
    return os.getenv("CHROME_PROXY_MODE", "auto").lower()


def _strip_args(opts, names) -> None:
    """Удалить мешающие расширениям аргументы из opts._arguments (если есть)."""
    try:
        opts._arguments = [a for a in opts._arguments if a.split('=', 1)[0] not in names]
    except Exception:
        pass


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ---------------------------------------------------------------------------
# Extension mode (MV3) — webRequestAuthProvider (НЕ policy-only, см. research)
# ---------------------------------------------------------------------------
def _build_extension_dir(host: str, port: int, user: str, password: str) -> str:
    manifest = {
        "manifest_version": 3,
        "name": "Chrome Proxy Auth",
        "version": "1.0.0",
        "description": "Supplies HTTP proxy credentials via webRequest.onAuthRequired (MV3).",
        "permissions": ["webRequest", "webRequestAuthProvider"],
        "host_permissions": ["<all_urls>"],  # ОБЯЗАТЕЛЬНО <all_urls> — иначе 407 не перехватится
        "background": {"service_worker": "background.js"},
    }
    # asyncBlocking: MV3 service worker отдаёт authCredentials для proxy 407 (details.isProxy).
    background = (
        "const PROXY_USER = %(user)s;\n"
        "const PROXY_PASS = %(pass)s;\n"
        "function onAuthRequired(details, callback) {\n"
        "  try {\n"
        "    if (details && details.isProxy) {\n"
        "      callback({authCredentials: {username: PROXY_USER, password: PROXY_PASS}});\n"
        "      return;\n"
        "    }\n"
        "    callback({});\n"  # не proxy-челлендж — не вмешиваемся
        "  } catch (e) {\n"
        "    callback({cancel: true});\n"
        "  }\n"
        "}\n"
        "chrome.webRequest.onAuthRequired.addListener(\n"
        "  onAuthRequired,\n"
        "  {urls: ['<all_urls>']},\n"
        "  ['asyncBlocking']\n"
        ");\n"
    ) % {"user": json.dumps(user), "pass": json.dumps(password)}

    ext_dir = tempfile.mkdtemp(prefix="chrome_proxy_auth_")
    with open(os.path.join(ext_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f)
    with open(os.path.join(ext_dir, "background.js"), "w") as f:
        f.write(background)
    return ext_dir


def _apply_extension(opts, p: Dict[str, Any]) -> Tuple[Any, Callable[[], None]]:
    ext_dir = _build_extension_dir(p["host"], p["port"], p["user"], p["password"])
    try:
        # Расширениям мешают --disable-extensions / --disable-plugins.
        _strip_args(opts, {"--disable-extensions", "--disable-plugins"})
        opts.add_argument(f"--proxy-server=http://{p['host']}:{p['port']}")
        opts.add_argument(f"--load-extension={ext_dir}")
        opts.add_argument(f"--disable-extensions-except={ext_dir}")
    except Exception:
        # Не orphan'ить temp-папку расширения при ошибке аргументов
        shutil.rmtree(ext_dir, ignore_errors=True)
        raise
    log.info(f"🔌 [extension] прокси {p['key']} (ext: {ext_dir})")
    return opts, lambda: shutil.rmtree(ext_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Forwarder mode (pproxy)
# ---------------------------------------------------------------------------
def _pproxy_upstream(p: Dict[str, Any]) -> str:
    """URI upstream для pproxy: auth через '#', а не '@' (pproxy парсит '@' как cipher)."""
    if p.get("user"):
        return f"http://{p['host']}:{p['port']}#{p['user']}:{p['password']}"
    return f"http://{p['host']}:{p['port']}"


def _spawn_pproxy(upstream_url: str, local_port: int) -> Tuple[subprocess.Popen, str]:
    import sys
    cmd = [
        sys.executable, "-m", "parser.pproxy_runner",
        "-l", f"http://127.0.0.1:{local_port}",
        "-r", upstream_url,
    ]
    # stderr во временный файл — чтобы при падении показать причину (не PIPE: буфер может переполниться)
    stderr_f = tempfile.NamedTemporaryFile(prefix="pproxy_err_", suffix=".log", delete=False)
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=stderr_f)
    import time
    time.sleep(0.5)  # дать сокету подняться
    if proc.poll() is not None:
        stderr_f.close()
        err = ""
        try:
            with open(stderr_f.name) as fh:
                err = fh.read()
        except Exception:
            pass
        try:
            os.unlink(stderr_f.name)
        except Exception:
            pass
        raise RuntimeError(f"pproxy умер сразу (code={proc.returncode}): {err[:300] or 'нет вывода'}; проверьте pproxy")
    return proc, stderr_f.name


def _apply_forwarder(opts, p: Dict[str, Any]) -> Tuple[Any, Callable[[], None]]:
    local_port = _free_port()
    proc, stderr_path = _spawn_pproxy(_pproxy_upstream(p), local_port)
    opts.add_argument(f"--proxy-server=http://127.0.0.1:{local_port}")
    log.info(f"🔌 [forwarder] прокси {p['key']} -> 127.0.0.1:{local_port} (pid={proc.pid})")

    def cleanup():
        try:
            proc.terminate()
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        try:
            os.unlink(stderr_path)
        except Exception:
            pass
    return opts, cleanup


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
def apply_proxy_to_options(opts, proxy_dict: Optional[Dict[str, Any]],
                           mode: Optional[str] = None) -> Tuple[Any, Callable[[], None]]:
    """Вернуть (opts, cleanup). Если прокси нет — (opts, noop)."""
    mode = (mode or _mode()).lower()

    if mode == "none" or not proxy_dict:
        return opts, _NOOP

    # Без авторизации — просто --proxy-server
    if not proxy_dict.get("user"):
        opts.add_argument(f"--proxy-server=http://{proxy_dict['host']}:{proxy_dict['port']}")
        log.info(f"🔌 [no-auth] прокси {proxy_dict['key']}")
        return opts, _NOOP

    if mode == "extension":
        return _apply_extension(opts, proxy_dict)
    if mode == "forwarder":
        return _apply_forwarder(opts, proxy_dict)

    # 'auto': local forwarder is deterministic for authenticated proxies;
    # MV3 remains a fallback for environments where pproxy is unavailable.
    failures = []
    for applier in (_apply_forwarder, _apply_extension):
        try:
            return applier(opts, proxy_dict)
        except Exception as exc:
            failures.append(f"{applier.__name__}: {exc}")
            log.warning("⚠️ %s не сработал: %s", applier.__name__, exc)

    details = "; ".join(failures) or "неизвестная ошибка"
    raise ProxySetupError(f"Не удалось подключить авторизованный прокси: {details}")
