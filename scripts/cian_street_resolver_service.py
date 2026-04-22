#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""HTTP сервис для резолва CIAN street_id.

Сервис лучше запускать на отдельной ноде с residential/mobile proxy
или с рабочей браузерной сессией (Selenium/Xvfb).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path
from typing import Any, Dict

from aiohttp import web

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from parser.cian_parser_v2 import CianParserV2
from parser.cian_street_registry import normalize_city_name, normalize_street_name

log = logging.getLogger("cian_street_resolver_service")


class ResolverApp:
    def __init__(self, use_selenium: bool, auth_token: str = "") -> None:
        self.auth_token = auth_token.strip()
        self.parser = CianParserV2(skip_driver_init=not use_selenium)

    def _check_auth(self, request: web.Request) -> bool:
        if not self.auth_token:
            return True
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header.split(" ", 1)[1].strip()
        else:
            token = ""
        return token == self.auth_token

    async def health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def resolve(self, request: web.Request) -> web.Response:
        if not self._check_auth(request):
            return web.json_response({"error": "unauthorized"}, status=401)

        payload: Dict[str, Any] = {}
        if request.can_read_body:
            try:
                payload = await request.json()
            except Exception:
                payload = {}

        street = (payload.get("street") or request.query.get("street") or "").strip()
        city = (payload.get("city") or request.query.get("city") or "").strip()

        if not street:
            return web.json_response({"error": "street is required"}, status=400)

        street_norm = normalize_street_name(street)
        city_norm = normalize_city_name(city)
        street_id = await asyncio.to_thread(self.parser.find_street_id, street_norm, city_norm)

        response = {
            "street": street_norm,
            "city": city_norm,
            "street_id": street_id,
            "source": "local_or_cian_resolver",
        }
        return web.json_response(response)

    async def close(self, _: web.Application) -> None:
        try:
            self.parser.close_driver()
        except Exception:
            pass


def build_app(use_selenium: bool, auth_token: str) -> web.Application:
    resolver = ResolverApp(use_selenium=use_selenium, auth_token=auth_token)
    app = web.Application()
    app.router.add_get("/health", resolver.health)
    app.router.add_post("/resolve", resolver.resolve)
    app.router.add_get("/resolve", resolver.resolve)
    app.on_cleanup.append(resolver.close)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="CIAN street_id resolver service")
    parser.add_argument("--host", default="0.0.0.0", help="host to bind")
    parser.add_argument("--port", type=int, default=8093, help="port to bind")
    parser.add_argument(
        "--selenium",
        action="store_true",
        help="use Selenium fallback (requires GUI/Xvfb and stable session)",
    )
    parser.add_argument(
        "--token",
        default="",
        help="optional bearer token for /resolve",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    app = build_app(use_selenium=args.selenium, auth_token=args.token)
    log.info(
        "Starting resolver service on %s:%s (selenium=%s)",
        args.host,
        args.port,
        args.selenium,
    )
    web.run_app(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
