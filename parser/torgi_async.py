from __future__ import annotations
import asyncio
import json
import logging
import os
import random
import time
from datetime import datetime, timezone
from typing import Any, Dict, List
from urllib.parse import urlsplit

import aiohttp
from aiohttp.client_exceptions import ClientHttpProxyError, ContentTypeError

from dateutil.parser import isoparse
from parser.proxy_pool import get_torgi_pool
from parser.config import PAGELOAD_TIMEOUT, USE_PROXIES
from parser.retry import retry
from core.models import Lot

logger = logging.getLogger(__name__)
_torgi_proxy_pool = get_torgi_pool()
TORGI_MIN_AREA_SQM = float(os.getenv("TORGI_MIN_AREA_SQM", "20"))


class TorgiFetchError(RuntimeError):
    """Raised when no Torgi search page could be fetched."""

BASE = (
    "https://torgi.gov.ru/new/api/public/lotcards/search"
    "?dynSubjRF=78,53&biddType=178FZ,1041PP,229FZ,701PP,ZKPT,KGU"
    "&catCode=7&lotStatus=PUBLISHED,APPLICATIONS_SUBMISSION&ownForm=12,13,14"
    "&withFacets=false&page={}&sort=firstVersionPublicationDate,desc"
)
LOT = "https://torgi.gov.ru/new/api/public/lotcards/{}"
PUBLIC = "https://torgi.gov.ru/new/public/lots/lot/{}"

UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17 Safari/605.1.15",
]


def _proxy_label(proxy: str | None) -> str:
    """Return a credential-free proxy label for logs."""
    if not proxy:
        return "direct"
    try:
        parsed = urlsplit(proxy)
        if parsed.hostname and parsed.port:
            return f"{parsed.hostname}:{parsed.port}"
    except ValueError:
        pass
    return "proxy"

async def _attempt(session: aiohttp.ClientSession, url: str, proxy: str | None) -> Dict[str, Any]:
    """Попытка запроса с обработкой ошибок"""
    try:
        async with session.get(url, proxy=proxy, ssl=False) as resp:
            if resp.status in (403, 407):
                raise ClientHttpProxyError(req_info=resp.request_info, history=(), code=resp.status, message="proxy block!")
            if resp.status != 200:
                raise ValueError(f"HTTP {resp.status}")
            try:
                data = await resp.json(content_type=None)
            except (ContentTypeError, json.JSONDecodeError) as e:
                raise ValueError(f"Non-JSON response: {e}") from e
            if not isinstance(data, dict):
                raise ValueError("JSON root is not an object")
            return data
    except aiohttp.ClientConnectorError as e:
        raise ValueError(f"Connection error: {e}") from e

@retry()
async def _fetch_json(url: str) -> Dict[str, Any]:
    """Fetch Torgi JSON using its own direct/proxy routing policy."""
    headers = {
        "User-Agent": random.choice(UAS),
        "Accept": "application/json",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    }
    timeout = aiohttp.ClientTimeout(total=5)

    async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
        configured_route = os.getenv("TORGI_ROUTE", "").strip().lower()
        route = configured_route or ("auto" if USE_PROXIES else "direct")
        if route not in {"auto", "direct", "proxy"}:
            raise ValueError(f"Unsupported TORGI_ROUTE={route!r}")

        direct_error: Exception | None = None
        if route in {"auto", "direct"}:
            try:
                data = await _attempt(session, url, None)
                logger.info("Torgi direct route works")
                return data
            except Exception as exc:
                direct_error = exc
                if route == "direct":
                    raise
                logger.warning(
                    "Torgi direct route failed (%s); trying configured proxies",
                    type(exc).__name__,
                )

        if route == "direct":
            return await _attempt(session, url, None)

        # Try at most three target-specific proxies. Credentials are never logged.
        tried: set[str] = set()
        proxy_error: Exception | None = None
        for _ in range(3):
            proxy = _torgi_proxy_pool.get()
            if not proxy or proxy in tried:
                break
            tried.add(proxy)
            try:
                data = await _attempt(session, url, proxy)
                logger.info("Torgi route через прокси %s работает", _proxy_label(proxy))
                return data
            except ClientHttpProxyError as e:
                logger.warning("Прокси %s заблокирован → удаляем", _proxy_label(proxy))
                _torgi_proxy_pool.mark_banned(proxy)
                proxy_error = e
            except Exception as e:
                logger.warning("Прокси %s ошибка %s: %s → удаляем", _proxy_label(proxy), type(e).__name__, e)
                _torgi_proxy_pool.mark_banned(proxy)
                proxy_error = e

        if proxy_error is not None:
            raise proxy_error
        if direct_error is not None:
            raise direct_error
        raise TorgiFetchError("TORGI_ROUTE=proxy but no proxy is configured")

def _char(chars: list[dict[str, Any]], code: str, default: Any = "") -> Any:
    return next((c["characteristicValue"] for c in chars if c.get("code") == code), default)


def _cadastral_number(chars: list[dict[str, Any]]) -> str:
    """Read the current plural API field, with legacy compatibility."""
    value = _char(
        chars,
        "cadastralNumbersRealty",
        _char(chars, "cadastralNumberRealty", ""),
    )
    if isinstance(value, list):
        return ", ".join(str(item).strip() for item in value if str(item).strip())
    return str(value or "").strip()


async def fetch_lot_by_id(lot_id: str) -> Lot | None:
    """
    Получение лота по ID с torgi.gov.ru
    
    API требует полный ID с суффиксом (_1, _2 и т.д.).
    Если пользователь ввёл ID без суффикса — пробуем добавить _1.
    
    Args:
        lot_id: ID лота (например, '21000005000000029439_1' или '21000005000000029439')
    
    Returns:
        Lot или None если лот не найден
    """
    # Формируем список вариантов ID для попытки
    candidates = []
    if '_' in lot_id:
        # Полный ID с суффиксом — пробуем как есть
        candidates.append(lot_id)
    else:
        # Голый ID без суффикса — пробуем с _1 (самый частый), затем без
        candidates.append(f"{lot_id}_1")
        candidates.append(lot_id)
    
    logger.info(f"Получение лота по ID: {lot_id} (варианты: {candidates})")
    
    for cid in candidates:
        try:
            detail_url = LOT.format(cid)
            detail = await _fetch_json(detail_url)
            
            if not detail:
                logger.warning(f"Лот {cid} — пустой ответ")
                continue
            
            lot = _to_lot_full(detail)
            logger.info(f"Получен лот: {lot.address[:50]}... ({lot.area}м², {lot.price:,.0f}₽)")
            return lot
            
        except Exception as e:
            logger.warning(f"Попытка {cid}: {e}")
            continue
    
    logger.error(f"Лот {lot_id} не найден (все варианты исчерпаны)")
    return None


def _to_lot_full(d: dict[str, Any]) -> Lot:
    """Преобразование JSON в Lot (без фильтрации по площади)"""
    chars = d.get("characteristics", [])
    area = float(_char(chars, "totalAreaRealty", 0))
    
    dt = lambda k: isoparse(d[k]).astimezone(timezone.utc) if d.get(k) else datetime.now(timezone.utc)
    return Lot(
        id=str(d["id"]),
        name=d.get("lotName", ""),
        address=d.get("estateAddress", ""),
        coords=None,
        area=area,
        price=d.get("priceMin", 0.0),
        notice_number=d.get("noticeNumber", ""),
        lot_number=d.get("lotNumber", 0),
        auction_type=d.get("biddForm", {}).get("name", ""),
        sale_type=d.get("biddType", {}).get("name", ""),
        law_reference=d.get("npaHintCode", ""),
        application_start=dt("biddStartTime"),
        application_end=dt("biddEndTime"),
        auction_start=dt("auctionStartDate"),
        cadastral_number=_cadastral_number(chars),
        property_category=d.get("category", {}).get("name", ""),
        ownership_type=d.get("ownershipForm", {}).get("name", ""),
        auction_step=d.get("priceStep", 0.0),
        deposit=d.get("deposit", 0.0),
        recipient=d.get("depositRecipientName", ""),
        recipient_inn=d.get("depositRecipientINN", ""),
        recipient_kpp=d.get("depositRecipientKPP", ""),
        bank_name=d.get("depositBankName", ""),
        bank_bic=d.get("depositBIK", ""),
        bank_account=d.get("depositPayAccount", ""),
        correspondent_account=d.get("depositCorAccount", ""),
        auction_url=PUBLIC.format(d["id"]),
    )


def _to_lot(d: dict[str, Any]) -> Lot:
    chars = d.get("characteristics", [])
    area = float(_char(chars, "totalAreaRealty", 0))
    if area >= TORGI_MIN_AREA_SQM:
        
        dt = lambda k: isoparse(d[k]).astimezone(timezone.utc) if d.get(k) else datetime.now(timezone.utc)
        return Lot(
            id=str(d["id"]),
            name=d.get("lotName", ""),
            address=d.get("estateAddress", ""),
            coords=None,
            area=area,
            price=d.get("priceMin", 0.0),
            notice_number=d.get("noticeNumber", ""),
            lot_number=d.get("lotNumber", 0),
            auction_type=d.get("biddForm", {}).get("name", ""),
            sale_type=d.get("biddType", {}).get("name", ""),
            law_reference=d.get("npaHintCode", ""),
            application_start=dt("biddStartTime"),
            application_end=dt("biddEndTime"),
            auction_start=dt("auctionStartDate"),
            cadastral_number=_cadastral_number(chars),
            property_category=d.get("category", {}).get("name", ""),
            ownership_type=d.get("ownershipForm", {}).get("name", ""),
            auction_step=d.get("priceStep", 0.0),
            deposit=d.get("deposit", 0.0),
            recipient=d.get("depositRecipientName", ""),
            recipient_inn=d.get("depositRecipientINN", ""),
            recipient_kpp=d.get("depositRecipientKPP", ""),
            bank_name=d.get("depositBankName", ""),
            bank_bic=d.get("depositBIK", ""),
            bank_account=d.get("depositPayAccount", ""),
            correspondent_account=d.get("depositCorAccount", ""),
            auction_url=PUBLIC.format(d["id"]),
        )
    else:
        logger.info(
            "Пропуск лота с площадью %sм² (меньше %sм²)",
            area,
            TORGI_MIN_AREA_SQM,
        )

async def fetch_lots(max_pages: int = 10, strict: bool = False) -> List[Lot]:
    logger.info(f"Запуск получения лотов (максимум {max_pages} страниц)")
    
    lots: List[Lot] = []
    current_page = 0
    has_more_pages = True
    total_pages = 0
    successful_pages = 0
    page_errors: List[str] = []
    
    while has_more_pages and current_page < max_pages:
        url = BASE.format(current_page)
        logger.info(f"Запрос страницы {current_page+1}: {url}")
        
        try:
            page_json = await _fetch_json(url)
            successful_pages += 1
            
            if page_json.get("empty", True):
                logger.info(f"Страница {current_page+1} пуста, завершаем загрузку")
                break
            
            has_more_pages = not page_json.get("last", True)
            total_pages = page_json.get("totalPages", 0)
            total_elements = page_json.get("totalElements", 0)
            
            logger.info(f"Информация о пагинации: текущая страница {current_page+1}/{total_pages}, "
                         f"всего элементов: {total_elements}, есть еще страницы: {has_more_pages}")
            
            lot_items = page_json.get("content", [])
            logger.info(f"Получено {len(lot_items)} лотов на странице {current_page+1}")
            
            for item in lot_items:
                try:
                    lot_id = item.get("id")
                    if not lot_id:
                        continue
                    
                    detail_url = LOT.format(lot_id)
                    logger.info(f"Получение деталей лота {lot_id}")
                    
                    detail = await _fetch_json(detail_url)
                    if not detail:
                        logger.warning(f"Нет данных для лота {lot_id}")
                        continue
                    subject_code = str(
                        detail.get("subjectRFCode") or item.get("subjectRFCode") or ""
                    ).strip()
                    if subject_code and subject_code not in {"77", "50"}:
                        logger.info(
                            "Пропуск лота %s: subjectRFCode=%s не Москва/МО",
                            lot_id,
                            subject_code,
                        )
                        continue
                    valid_torgi_categories = [
                        "нежилые помещения", "иной объект недвижимости", 
                        "право размещения нестационарного объекта", "имущественные комплексы",
                        "единый недвижимый комплекс", "сооружения", "здания", "земельные участки",
                        "комплексное развитие территорий", "земли сельскохозяйственного назначения",
                        "земли населенных пунктов", "земельные участки"
                    ]
                    chars = detail.get("characteristics", [])
                    area = float(_char(chars, "totalAreaRealty", 0))
        
                    if area < TORGI_MIN_AREA_SQM:
                        logger.info(
                            "Пропуск лота %s с площадью %sм² (меньше %sм²)",
                            lot_id,
                            area,
                            TORGI_MIN_AREA_SQM,
                        )
                        continue
                    property_category = detail.get("category", {}).get("name", "").lower()
                    if not any(category.lower() in property_category for category in valid_torgi_categories):
                        logger.info(f"Пропуск лота категории '{property_category}' (не соответствует критериям)")
                        continue
                    parking_keywords = ["парковк", "паркинг", "машиноместо", "машино-место", "парковочное место"]
                    if any(keyword in property_category.lower() or 
                        keyword in detail.get("lotName", "").lower() for keyword in parking_keywords):
                        logger.info(f"Пропуск лота {lot_id}: обнаружены ключевые слова парковки/машиноместа")
                        continue

                    cadastral_number = _cadastral_number(chars)
                    if cadastral_number and not (cadastral_number.startswith('50:') or cadastral_number.startswith('77:')):
                        logger.info(f"Пропуск лота {lot_id}: кадастровый номер {cadastral_number} не относится к Москве/МО")
                        continue
                    lot = _to_lot(detail)
                    lots.append(lot)
                    logger.info(f"Добавлен лот {lot.id}: {lot.name[:30]}...")
                    
                except Exception as e:
                    logger.error(f"Ошибка при обработке лота: {e}")
                    continue
            
            current_page += 1
            
            if has_more_pages and current_page < max_pages:
                pause_time = random.uniform(1.5, 3.0)
                logger.info(f"Пауза {pause_time:.2f} секунд перед следующей страницей")
                await asyncio.sleep(pause_time)
        
        except Exception as e:
            error_text = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            page_errors.append(f"page={current_page + 1} {error_text}")
            logger.error(f"Ошибка при загрузке страницы {current_page+1}: {error_text}")
            if strict and successful_pages == 0:
                raise TorgiFetchError(
                    "Torgi search endpoint unavailable; no pages fetched: "
                    + "; ".join(page_errors[:3])
                ) from e
            await asyncio.sleep(5)

            current_page += 1
    
    logger.info(f"Всего загружено {len(lots)} лотов со {current_page} страниц (из {total_pages} доступных)")
    if strict and page_errors and successful_pages == 0:
        raise TorgiFetchError(
            "Torgi search endpoint unavailable; no pages fetched: "
            + "; ".join(page_errors[:3])
        )
    return lots
