"""
Unit-тесты parser/proxy_pool.py — парсинг форматов и ротация прокси (без сети).

Покрывает:
  - ip:port@user:pass   (proxy-market, новый формат)
  - ip:port:user:pass   (старый формат)
  - ip:port             (без авторизации)
  - get() -> 'http://...' для requests/aiohttp
  - get_raw() -> dict для Chrome
  - ротация + сброс при исчерпании
  - drop() / mark_banned()
Без реальных сетевых запросов — временный файл + monkeypatch __file__.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import parser.proxy_pool as pp


def _setup_tmp_proxies(tmp_path: Path, lines: list[str]) -> Path:
    """Создаёт tmp_path/proxies.txt и tmp_path/parser/proxy_pool.py (для __file__ patch)."""
    proxy_file = tmp_path / "proxies.txt"
    proxy_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    # get() считает путь как dirname(dirname(__file__)) / "proxies.txt"
    fake_module_dir = tmp_path / "parser"
    fake_module_dir.mkdir(exist_ok=True)
    (fake_module_dir / "proxy_pool.py").write_text("", encoding="utf-8")
    return tmp_path / "parser" / "proxy_pool.py"


def test_get_formats_userpass(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, ["1.2.3.4:8080:uname:pw1"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() == "http://uname:pw1@1.2.3.4:8080"


def test_get_formats_at(monkeypatch, tmp_path):
    # Новый формат proxy-market: ip:port@user:pass
    fake = _setup_tmp_proxies(tmp_path, ["1.2.3.4:8080@uname:pw1"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() == "http://uname:pw1@1.2.3.4:8080"


def test_get_formats_url_style(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, ["http://uname:pw1@1.2.3.4:8080"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() == "http://uname:pw1@1.2.3.4:8080"


def test_get_formats_plain(monkeypatch, tmp_path):
    # ip:port без авторизации -> http://ip:port (aiohttp требует схему)
    fake = _setup_tmp_proxies(tmp_path, ["5.6.7.8:3128"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() == "http://5.6.7.8:3128"


def test_get_raw_returns_dict(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, ["1.2.3.4:8080@uname:pw1"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    raw = pp.get_raw()
    assert raw is not None
    assert raw["host"] == "1.2.3.4"
    assert raw["port"] == 8080
    assert raw["user"] == "uname"
    assert raw["password"] == "pw1"
    assert raw["url"] == "http://uname:pw1@1.2.3.4:8080"
    assert raw["key"] == "1.2.3.4:8080"


def test_get_rotates_and_resets(monkeypatch, tmp_path):
    lines = ["1.1.1.1:1:a:x", "2.2.2.2:2:b:y", "3.3.3.3:3:c:z"]
    fake = _setup_tmp_proxies(tmp_path, lines)
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    seen = {pp.get() for _ in range(3)}
    assert len(seen) == 3  # три разных
    # 4-й вызов: пул исчерпан → сброс used, снова возвращает что-то из трёх
    again = pp.get()
    assert again in seen


def test_get_empty_file(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, [])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() is None


def test_drop_releases_proxy(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, ["1.1.1.1:1:a:x"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    pp.get()  # кладёт ключ "1.1.1.1:1" в used
    assert "1.1.1.1:1" in pp.used_keys()
    pp.drop("http://a:x@1.1.1.1:1")  # drop принимает url-строку
    assert "1.1.1.1:1" not in pp.used_keys()


def test_drop_accepts_dict(monkeypatch, tmp_path):
    fake = _setup_tmp_proxies(tmp_path, ["1.1.1.1:1:a:x"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    raw = pp.get_raw()
    assert raw["key"] in pp.used_keys()
    pp.drop(raw)  # drop принимает dict из get_raw
    assert raw["key"] not in pp.used_keys()


def test_mark_banned(monkeypatch, tmp_path):
    lines = ["1.1.1.1:1:a:x", "2.2.2.2:2:b:y"]
    fake = _setup_tmp_proxies(tmp_path, lines)
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    first = pp.get_raw()
    pp.mark_banned(first)
    assert first["key"] in pp.banned_keys()
    # banned не выдаётся, пока есть другие
    second = pp.get_raw()
    assert second["key"] != first["key"]


def test_get_formats_localhost(monkeypatch, tmp_path):
    # dotless host 'localhost' с auth через '@' (url-стиль) — не должен дропаться
    fake = _setup_tmp_proxies(tmp_path, ["u:p@localhost:3128"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    assert pp.get() == "http://u:p@localhost:3128"


def test_password_with_colon_at_format(monkeypatch, tmp_path):
    # пароль содержит ':' в '@'-формате: 1.2.3.4:8080@u:p:ass
    fake = _setup_tmp_proxies(tmp_path, ["1.2.3.4:8080@u:p:ass"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    raw = pp.get_raw()
    assert raw["user"] == "u"
    assert raw["password"] == "p:ass"
    assert raw["host"] == "1.2.3.4" and raw["port"] == 8080


def test_3part_user_no_pass(monkeypatch, tmp_path):
    # ip:port:user (без пароля) — не должен дропаться
    fake = _setup_tmp_proxies(tmp_path, ["1.2.3.4:8080:uname"])
    monkeypatch.setattr(pp, "__file__", str(fake))
    pp.reset()
    raw = pp.get_raw()
    assert raw["user"] == "uname" and raw["password"] == ""
    assert raw["host"] == "1.2.3.4" and raw["port"] == 8080


def test_cian_and_torgi_pools_keep_bans_isolated(monkeypatch, tmp_path):
    cian_file = tmp_path / "cian.txt"
    torgi_file = tmp_path / "torgi.txt"
    cian_file.write_text("1.1.1.1:8080@cian:pw\n", encoding="utf-8")
    torgi_file.write_text("2.2.2.2:8080@torgi:pw\n", encoding="utf-8")
    monkeypatch.setenv("CIAN_PROXY_FILE", str(cian_file))
    monkeypatch.setenv("TORGI_PROXY_FILE", str(torgi_file))

    cian = pp.get_cian_pool()
    torgi = pp.get_torgi_pool()
    cian.reset()
    torgi.reset()

    cian_proxy = cian.get_raw()
    assert cian_proxy["key"] == "1.1.1.1:8080"
    cian.mark_banned(cian_proxy)

    assert cian.get_raw() is None
    assert torgi.get_raw()["key"] == "2.2.2.2:8080"


def test_pool_clears_bans_when_proxy_file_changes(tmp_path):
    proxy_file = tmp_path / "proxies.txt"
    proxy_file.write_text("1.1.1.1:8080@user:old\n", encoding="utf-8")
    pool = pp.ProxyPool(path=proxy_file, name="test")

    first = pool.get_raw()
    pool.mark_banned(first)
    assert pool.get_raw() is None

    proxy_file.write_text("1.1.1.1:8080@user:new\n", encoding="utf-8")
    assert pool.get_raw()["password"] == "new"
