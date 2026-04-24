"""
Парсер эталонных CIAN URL для верификации результатов бота.

Поддерживает две формы:
  /map/?center=lat,lon&zoom=N&...  — карта с центром
  /cat.php?bbox=lat1,lon1,lat2,lon2&...  — списочное представление по bbox
"""
import math
from dataclasses import dataclass
from typing import Literal, Optional
from urllib.parse import urlparse, parse_qsl

# zoom → приблизительный радиус отображения в км (Москва, lat≈55.7°)
_ZOOM_TO_RADIUS_KM: dict[int, float] = {
    10: 25.0,
    11: 13.0,
    12: 6.5,
    13: 3.2,
    14: 1.6,
    15: 0.8,
    16: 0.4,
    17: 0.2,
}
_DEFAULT_RADIUS_KM = 1.0


@dataclass
class VerificationTarget:
    kind: Literal["map", "list"]
    center_lat: float
    center_lon: float
    radius_km: float
    region: Optional[int]
    deal_type: str
    offer_type: str
    office_type: Optional[str]
    minarea: Optional[int]
    maxarea: Optional[int]
    street_id: Optional[int]


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0088
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = phi2 - phi1
    d_lam = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lam / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def parse_reference_url(url: str) -> VerificationTarget:
    """
    Парсит эталонную CIAN URL в VerificationTarget.

    Поддерживает:
    - /map/?center=lat,lon&zoom=15&region=1&...
    - /cat.php?bbox=lat1,lon1,lat2,lon2&street[0]=ID&...

    Raises:
        ValueError: если URL не распознан или отсутствуют обязательные параметры.
    """
    parsed = urlparse(url)
    # decode query: parse_qsl автоматически URL-декодирует ключи/значения
    query: dict[str, str] = dict(parse_qsl(parsed.query, keep_blank_values=True))

    if parsed.path == "/map/":
        center_str = query.get("center", "")
        if not center_str:
            raise ValueError(f"map URL missing 'center' param: {url}")
        parts = center_str.split(",", 1)
        if len(parts) != 2:
            raise ValueError(f"'center' must be 'lat,lon', got: {center_str!r}")
        center_lat = float(parts[0])
        center_lon = float(parts[1])
        zoom = int(query.get("zoom", "15"))
        radius_km = _ZOOM_TO_RADIUS_KM.get(zoom, _DEFAULT_RADIUS_KM)
        kind: Literal["map", "list"] = "map"
        street_id = None

    elif "bbox" in query:
        bbox_str = query["bbox"]
        bbox_parts = bbox_str.split(",")
        if len(bbox_parts) != 4:
            raise ValueError(f"'bbox' must be 'lat1,lon1,lat2,lon2', got: {bbox_str!r}")
        lat1, lon1, lat2, lon2 = (float(x) for x in bbox_parts)
        center_lat = (lat1 + lat2) / 2
        center_lon = (lon1 + lon2) / 2
        radius_km = _haversine_km(lat1, lon1, lat2, lon2) / 2
        kind = "list"
        street_id_str = query.get("street[0]")
        street_id = int(street_id_str) if street_id_str and street_id_str.isdigit() else None

    else:
        raise ValueError(
            f"Cannot determine URL kind: no 'center' (map) or 'bbox' (list) param. URL: {url}"
        )

    region_str = query.get("region")
    region = int(region_str) if region_str and region_str.isdigit() else None

    minarea_str = query.get("minarea")
    maxarea_str = query.get("maxarea")

    return VerificationTarget(
        kind=kind,
        center_lat=center_lat,
        center_lon=center_lon,
        radius_km=radius_km,
        region=region,
        deal_type=query.get("deal_type", ""),
        offer_type=query.get("offer_type", ""),
        office_type=query.get("office_type[0]") or None,
        minarea=int(minarea_str) if minarea_str and minarea_str.isdigit() else None,
        maxarea=int(maxarea_str) if maxarea_str and maxarea_str.isdigit() else None,
        street_id=street_id,
    )
