"""
Парсинг CIAN через Map API — получает офферы с картой координатами.

Преимущество перед cat.php:
- Каждый оффер сразу имеет lat/lon (не нужно геокодировать адрес)
- Нет ограничений bbox/пагинации списка
- Результат совпадает с тем что видно на карте CIAN

Метод: загружаем map URL в существующий Chrome, инжектируем JS-перехватчик
XHR/fetch ДО навигации, ждём network idle, забираем ответ с пинами.
"""

import json
import logging
import time
import math
from typing import List, Optional, Tuple
from urllib.parse import urlencode

from core.models import Offer
from parser.cian_parser_v2 import SEGMENT_QUERY_SPECS

log = logging.getLogger(__name__)

CIAN_MAP_URL = "https://www.cian.ru/map/"

# Сегменты → region_id для МО-городов (дублируем минимально нужное)
MO_CITY_REGION_IDS = {
    "балашиха": 1752, "люберцы": 1753, "красногорск": 1754,
    "одинцово": 1755, "королёв": 1756, "мытищи": 1757,
    "химки": 1758, "подольск": 1759, "домодедово": 1760,
}

MOSCOW_REGION_ID = 1
MOSCOW_OBLAST_REGION_ID = 4593

_XHR_INTERCEPTOR_JS = """
(function() {
    if (window.__cian_map_interceptor_installed) return;
    window.__cian_map_interceptor_installed = true;
    window.__cian_map_responses = [];

    function _isCianOfferApi(u) {
        return u.indexOf('clusters') !== -1
            || u.indexOf('search-offers') !== -1
            || u.indexOf('map-search') !== -1
            || u.indexOf('offers/map') !== -1;
    }

    // XHR interceptor
    var _origOpen = XMLHttpRequest.prototype.open;
    XMLHttpRequest.prototype.open = function(method, url) {
        this.__cian_url = url;
        return _origOpen.apply(this, arguments);
    };
    var _origSend = XMLHttpRequest.prototype.send;
    XMLHttpRequest.prototype.send = function() {
        var xhr = this;
        xhr.addEventListener('load', function() {
            try {
                var u = xhr.__cian_url || '';
                if (_isCianOfferApi(u)) {
                    var data = JSON.parse(xhr.responseText);
                    window.__cian_map_responses.push({url: u, body: data});
                }
            } catch(e) {}
        });
        return _origSend.apply(this, arguments);
    };

    // fetch interceptor
    var _origFetch = window.fetch;
    window.fetch = function(input, init) {
        var url = (typeof input === 'string') ? input : (input && input.url) || '';
        return _origFetch.apply(this, arguments).then(function(resp) {
            if (_isCianOfferApi(url)) {
                resp.clone().json().then(function(d) {
                    window.__cian_map_responses.push({url: url, body: d});
                }).catch(function(){});
            }
            return resp;
        });
    };
})();
"""


def _haversine(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = math.sin(d_lat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _build_map_url(
    lat: float,
    lon: float,
    deal_type: str,
    segment_key: str,
    region_id: int,
    zoom: int = 15,
    min_area: Optional[int] = None,
    max_area: Optional[int] = None,
) -> str:
    spec = SEGMENT_QUERY_SPECS.get(segment_key, SEGMENT_QUERY_SPECS["office"])
    params = {
        "deal_type": deal_type,
        "engine_version": "2",
        "offer_type": spec["offer_type"],
        "region": str(region_id),
        "zoom": str(zoom),
        "center": f"{lat},{lon}",
    }
    params.update(spec.get("params", {}))
    params.update(spec.get("params_by_deal", {}).get(deal_type, {}))
    if min_area is not None:
        params["minarea"] = str(min_area)
    if max_area is not None:
        params["maxarea"] = str(max_area)
    return CIAN_MAP_URL + "?" + urlencode(params)


def _extract_pins_from_responses(responses: list) -> List[dict]:
    """Извлекает пины из перехваченных XHR-ответов."""
    pins = []
    for resp in responses:
        body = resp.get("body", {})
        url = resp.get("url", "")
        log.debug("🗺️ Map API response from: %s", url)

        # Пробуем разные пути к списку офферов в ответе
        candidates = []

        # Путь 1: {"data": {"offersSerialized": [...]}}
        data = body.get("data") or {}
        if isinstance(data, dict):
            candidates += data.get("offersSerialized") or []
            candidates += data.get("offers") or []
            candidates += data.get("pins") or []
            candidates += data.get("items") or []

        # Путь 2: прямо в корне
        candidates += body.get("offersSerialized") or []
        candidates += body.get("offers") or []
        candidates += body.get("pins") or []
        candidates += body.get("items") or []
        candidates += body.get("results") or []

        # Путь 3: {"data": [...])} — массив напрямую
        if isinstance(data, list):
            candidates += data

        for item in candidates:
            if not isinstance(item, dict):
                continue
            # Ищем координаты в разных форматах
            lat = (
                item.get("lat") or item.get("latitude") or
                (item.get("geo") or {}).get("lat") or
                (item.get("coordinates") or {}).get("lat")
            )
            lon = (
                item.get("lng") or item.get("lon") or item.get("longitude") or
                (item.get("geo") or {}).get("lng") or
                (item.get("coordinates") or {}).get("lng")
            )
            offer_id = item.get("id") or item.get("offerId") or item.get("cianId")

            if lat and lon and offer_id:
                pins.append({
                    "id": str(offer_id),
                    "lat": float(lat),
                    "lon": float(lon),
                    "price": item.get("priceRur") or item.get("price") or 0,
                    "area": item.get("totalArea") or item.get("area") or 0,
                    "address": item.get("address") or item.get("fullAddress") or "",
                    "url": item.get("fullUrl") or item.get("url") or "",
                    "_raw": item,
                })

    seen_ids = set()
    unique = []
    for p in pins:
        if p["id"] not in seen_ids:
            seen_ids.add(p["id"])
            unique.append(p)
    return unique


def _pin_to_offer(pin: dict, deal_type: str, segment_key: str, search_url: str, lot_lat: float, lot_lon: float) -> Offer:
    offer_id = pin["id"]
    # Строим URL оффера если не пришёл
    url = pin.get("url") or ""
    if not url and offer_id:
        url = f"https://www.cian.ru/{deal_type}/commercial/{offer_id}"

    dist = _haversine(lot_lat, lot_lon, pin["lat"], pin["lon"])
    return Offer(
        id=offer_id,
        title=pin.get("address", ""),
        address=pin.get("address", ""),
        area=float(pin.get("area") or 0),
        price=float(pin.get("price") or 0),
        url=url,
        type=deal_type,
        lot_uuid="",
        source="map_api",
        segment_key=segment_key,
        search_url=search_url,
        search_map_url=search_url,
        lat=pin["lat"],
        lon=pin["lon"],
        distance_to_lot=round(dist, 2),
    )


class CianMapSearcher:
    """Парсинг офферов через CIAN map API (XHR-перехват в Selenium)."""

    def __init__(self, driver):
        self.driver = driver

    def probe(self, lat: float, lon: float, deal_type: str = "rent", segment_key: str = "office") -> dict:
        """
        Разовый дамп структуры XHR-ответа карты для отладки.
        Запусти один раз чтобы увидеть реальную структуру API.

        Возвращает dict: {url: response_body} для каждого перехваченного вызова.
        """
        map_url = _build_map_url(lat, lon, deal_type, segment_key, MOSCOW_REGION_ID)
        log.info("🗺️ PROBE: загружаем %s", map_url)
        self.driver.execute_script(_XHR_INTERCEPTOR_JS)
        self.driver.get(map_url)
        time.sleep(8)
        responses = self.driver.execute_script("return window.__cian_map_responses || []")
        log.info("🗺️ PROBE: перехвачено %d ответов", len(responses))
        result = {}
        for r in responses:
            u = r.get("url", "")
            body = r.get("body", {})
            log.info("  URL: %s", u)
            log.info("  keys: %s", list(body.keys()) if isinstance(body, dict) else type(body))
            result[u] = body
        return result

    def search_by_coords(
        self,
        lat: float,
        lon: float,
        *,
        deal_type: str,
        segment_key: str,
        area: float,
        radius_km: float = 2.0,
        region_id: int = MOSCOW_REGION_ID,
        zoom: int = 15,
        wait_sec: float = 10.0,
    ) -> List[Offer]:
        """
        Ищет офферы на карте CIAN вокруг (lat, lon) в радиусе radius_km.

        Использует CDP Network.responseReceived + Network.getResponseBody для перехвата
        всех HTTP-ответов на уровне DevTools (не зависит от JS-патчей/Service Worker).

        Возвращает список Offer с заполненными lat/lon/distance_to_lot.
        При любой ошибке возвращает [] — вызывающий код использует fallback.
        """
        try:
            min_area = int(area * 0.5)
            max_area = int(area * 2.0)
            map_url = _build_map_url(
                lat, lon, deal_type, segment_key, region_id,
                zoom=zoom, min_area=min_area, max_area=max_area,
            )
            log.info("🗺️ Map search: %s", map_url)

            # Включаем CDP Network logging — перехватываем ВСЕ сетевые ответы
            # Это работает независимо от JS/Service Worker/CORS
            network_enabled = False
            try:
                self.driver.execute_cdp_cmd("Network.enable", {})
                network_enabled = True
                log.info("🗺️ CDP Network.enable ✓")
            except Exception as e:
                log.warning("🗺️ CDP Network.enable недоступен: %s — fallback к JS interceptor", e)

            if network_enabled:
                return self._search_by_coords_cdp_network(
                    lat, lon, map_url, deal_type, segment_key, radius_km, wait_sec
                )
            else:
                return self._search_by_coords_js_interceptor(
                    lat, lon, map_url, deal_type, segment_key, radius_km, wait_sec
                )

        except Exception as exc:
            log.error("🗺️ Map search error: %s", exc, exc_info=True)
            return []

    def _search_by_coords_cdp_network(
        self,
        lat: float, lon: float,
        map_url: str,
        deal_type: str, segment_key: str,
        radius_km: float, wait_sec: float,
    ) -> List[Offer]:
        """Перехват через CDP Network events — самый надёжный метод."""
        import threading

        captured_responses: List[dict] = []
        request_map: dict = {}  # requestId → url
        lock = threading.Lock()

        def _is_cian_offer_url(url: str) -> bool:
            return (
                "clusters" in url
                or "search-offers" in url
                or "map-search" in url
                or "offers/map" in url
            )

        # Selenium CDP event listeners (Selenium 4.x)
        def on_response_received(event):
            try:
                req_id = event.get("requestId", "")
                url = event.get("response", {}).get("url", "")
                if _is_cian_offer_url(url):
                    with lock:
                        request_map[req_id] = url
                    log.debug("🗺️ CDP captured response from: %s", url)
            except Exception:
                pass

        def on_loading_finished(event):
            req_id = event.get("requestId", "")
            with lock:
                url = request_map.get(req_id)
            if not url:
                return
            try:
                body_result = self.driver.execute_cdp_cmd(
                    "Network.getResponseBody", {"requestId": req_id}
                )
                body_str = body_result.get("body", "")
                if body_result.get("base64Encoded"):
                    import base64
                    body_str = base64.b64decode(body_str).decode("utf-8", errors="replace")
                data = json.loads(body_str)
                with lock:
                    captured_responses.append({"url": url, "body": data})
                log.info("🗺️ CDP body captured: %s (keys=%s)", url, list(data.keys()) if isinstance(data, dict) else type(data).__name__)
            except Exception as e:
                log.debug("🗺️ CDP body fetch failed for %s: %s", url, e)

        # Регистрируем CDP listeners через Selenium 4
        try:
            self.driver.execute_cdp_cmd("Network.enable", {})
            # Selenium 4 поддерживает add_cdp_listener
            self.driver.add_cdp_listener("Network.responseReceived", on_response_received)
            self.driver.add_cdp_listener("Network.loadingFinished", on_loading_finished)
            listeners_added = True
            log.info("🗺️ CDP listeners зарегистрированы")
        except AttributeError:
            # Selenium 3 или undetected_chromedriver без add_cdp_listener
            listeners_added = False
            log.warning("🗺️ add_cdp_listener недоступен — fallback к JS interceptor")

        if not listeners_added:
            return self._search_by_coords_js_interceptor(
                lat, lon, map_url, deal_type, segment_key, radius_km, wait_sec
            )

        try:
            self.driver.get(map_url)
            time.sleep(wait_sec)

            with lock:
                responses = list(captured_responses)
            log.info("🗺️ CDP Network: перехвачено %d ответов", len(responses))

            if not responses:
                log.warning("🗺️ CDP Network: ответов нет — fallback к JS interceptor")
                return self._search_by_coords_js_interceptor(
                    lat, lon, map_url, deal_type, segment_key, radius_km, wait_sec
                )

            pins = _extract_pins_from_responses(responses)
            log.info("🗺️ Извлечено пинов: %d", len(pins))

            offers = []
            for pin in pins:
                dist = _haversine(lat, lon, pin["lat"], pin["lon"])
                if dist <= radius_km:
                    offer = _pin_to_offer(pin, deal_type, segment_key, map_url, lat, lon)
                    offers.append(offer)

            log.info("🗺️ В радиусе %.1f км: %d офферов", radius_km, len(offers))
            offers.sort(key=lambda o: o.distance_to_lot)
            return offers
        finally:
            # Убираем listeners
            try:
                self.driver.remove_cdp_listener("Network.responseReceived", on_response_received)
                self.driver.remove_cdp_listener("Network.loadingFinished", on_loading_finished)
            except Exception:
                pass
            try:
                self.driver.execute_cdp_cmd("Network.disable", {})
            except Exception:
                pass

    def _search_by_coords_js_interceptor(
        self,
        lat: float, lon: float,
        map_url: str,
        deal_type: str, segment_key: str,
        radius_km: float, wait_sec: float,
    ) -> List[Offer]:
        """Fallback: JS XHR/fetch interceptor через CDP addScriptToEvaluateOnNewDocument."""
        script_id = None
        try:
            result = self.driver.execute_cdp_cmd(
                "Page.addScriptToEvaluateOnNewDocument",
                {"source": _XHR_INTERCEPTOR_JS},
            )
            script_id = result.get("identifier")
            log.info("🗺️ JS interceptor script_id=%s", script_id)
        except Exception as e:
            log.warning("🗺️ Page.addScriptToEvaluateOnNewDocument failed: %s", e)

        self.driver.get(map_url)
        time.sleep(wait_sec)

        # Диагностика
        try:
            diag = self.driver.execute_script(
                "return {installed: window.__cian_map_interceptor_installed, "
                "responses: (window.__cian_map_responses || []).length, "
                "url: window.location.href}"
            )
            log.info("🗺️ JS interceptor диагностика: %s", diag)
        except Exception as de:
            log.warning("🗺️ JS диагностика упала: %s", de)

        if script_id:
            try:
                self.driver.execute_cdp_cmd(
                    "Page.removeScriptToEvaluateOnNewDocument",
                    {"identifier": script_id},
                )
            except Exception:
                pass

        responses = self.driver.execute_script("return window.__cian_map_responses || []")
        log.info("🗺️ JS interceptor: перехвачено XHR-ответов: %d", len(responses))

        if not responses:
            log.warning("🗺️ JS interceptor: нет ответов")
            return []

        pins = _extract_pins_from_responses(responses)
        log.info("🗺️ Извлечено пинов: %d", len(pins))

        offers = []
        for pin in pins:
            dist = _haversine(lat, lon, pin["lat"], pin["lon"])
            if dist <= radius_km:
                offer = _pin_to_offer(pin, deal_type, segment_key, map_url, lat, lon)
                offers.append(offer)

        log.info("🗺️ В радиусе %.1f км: %d офферов", radius_km, len(offers))
        offers.sort(key=lambda o: o.distance_to_lot)
        return offers
