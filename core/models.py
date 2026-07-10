from __future__ import annotations
from dataclasses import dataclass, field
from uuid import UUID, uuid4
from datetime import datetime
from typing import Optional, Dict, List

@dataclass(slots=True)
class PropertyClassification:
    category: str = ""  
    size_category: str = ""  
    has_basement: bool = False
    is_top_floor: bool = False

@dataclass(slots=True)
class Lot:
    id: str
    name: str
    address: str
    coords: Optional[tuple[float, float]]
    area: float
    price: float
    notice_number: str
    lot_number: int
    auction_type: str
    sale_type: str
    law_reference: str
    application_start: datetime
    application_end: datetime
    auction_start: datetime
    cadastral_number: dict[str, str] | str
    property_category: str
    ownership_type: str
    auction_step: float
    deposit: float
    recipient: str
    recipient_inn: str
    recipient_kpp: str
    bank_name: str
    bank_bic: str
    bank_account: str
    correspondent_account: str
    auction_url: str
    uuid: UUID = field(default_factory=uuid4)
    district: str = ""  
    median_market_price: float = 0.0  
    profitability: float = 0.0  
    classification: PropertyClassification = field(default_factory=PropertyClassification)
    sale_offers_count: int = 0
    rent_offers_count: int = 0
    
    market_price_per_sqm: float = 0.0
    current_price_per_sqm: float = 0.0
    market_value: float = 0.0
    capitalization_rub: float = 0.0
    capitalization_percent: float = 0.0
    monthly_gap: float = 0.0
    annual_yield_percent: float = 0.0
    annual_income: float = 0.0
    average_rent_price_per_sqm: float = 0.0
    market_deviation_percent: float = 0.0
    has_rent_data: bool = False
    market_value_method: str = "unknown"

    sale_data: List[float] = field(default_factory=list)
    rent_data: List[float] = field(default_factory=list)

    filtered_sale_offers_count: int = 0
    filtered_rent_offers_count: int = 0
    plus_rental: int = 0
    plus_sale: int = 0
    plus_count: int = 0
    status: str = "unknown"
    source: Optional[str] = None
    daily_lot_number: Optional[int] = None
    lot_date: Optional[str] = None
    category: Optional[str] = None
    components: Dict[str, Any] = field(default_factory=dict)
    capitalization_with_offices: float = 0.0
    capitalization_without_offices: float = 0.0
    capitalization_with_offices_percent: float = 0.0
    capitalization_without_offices_percent: float = 0.0
    segment_key: str = ""

@dataclass
class Offer:
    id: str
    title: str
    address: str
    area: float
    price: float
    url: str
    type: str
    lot_uuid: str  
    
    district: str = ""
    distance_to_lot: float = 0.0
    distance_is_known: bool = False
    price_per_sqm: float = 0.0
    segment_key: str = ""
    source: str = ""
    source_snapshot_date: str = ""
    search_url: str = ""
    search_map_url: str = ""
    lat: float = 0.0   # координаты оффера (из map API или геокодирования)
    lon: float = 0.0
    fallback_strategy: str = ""   # имя fallback-стратегии (city_wide, street_only, …)
    cache_key: str = ""           # MD5-ключ SQLite-кэша, из которого восстановлен оффер
    original_source: str = ""     # источник до попадания в кэш (live / map_api / csv)


@dataclass
class ParsedAddress:
    """Структурированный разбор адреса (regex-only, без сетевых вызовов).

    Используется v2-ветвью нормализации МО (mo_address_normalization_v2=True).
    """
    raw: str
    region: str = ""        # "москва" | "московская область" | ""
    city: str = ""          # "москва" | "балашиха" | ""
    district: str = ""      # "тверской" | "балашиха" | "" (fallback = city для МО)
    locality: str = ""      # "деревня пуршево" | "снт маяк" | "" (конкретный населённый пункт)
    street: str = ""
    house: str = ""
    coords: Optional[tuple[float, float]] = None
    is_moscow: bool = False
    is_mo: bool = False
