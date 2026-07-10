"""
Запись on-demand результатов /market и /evaluate в тот же Google Sheets
spreadsheet, куда утренний парсинг пишет «лотами».

Утренний парсинг (parser/main_v2.py) пишет:
  - аналоги (офферы CIAN)  → cian_sale_all / cian_rent_all  (через push_offers)
  - лоты торгов            → lots_all                       (через push_lots)

On-demand мы пишем:
  - аналоги из /market и /evaluate → cian_sale_all / cian_rent_all (ТЕ ЖЕ листы)
  - сводную/аудит-строку запроса   → on_demand_results (новый лист того же spreadsheet)

ВНИМАНИЕ: мы НЕ пишем on-demand строки в lots_all, потому что
bot_service.send_todays_lots() → find_lots_by_date() читает именно lots_all и
отправляет каждую строку в группу как лот. Фиктивные /market /evaluate строки
заспамили бы группу. Поэтому аналоги → в cian_*_all (их группа не рассылает),
а сводка → в отдельный лист on_demand_results.

Все функции устойчивы: ошибка записи в таблицу логируется и НЕ пробрасывается
наружу, чтобы никогда не сломать пользовательский ответ.
"""
import asyncio
import logging
import uuid
from datetime import datetime
from typing import List, Any, Optional

from core.models import Offer

logger = logging.getLogger(__name__)

SALE_SHEET = "cian_sale_all"
RENT_SHEET = "cian_rent_all"
ON_DEMAND_SHEET = "on_demand_results"

# Шапка листа on_demand_results
ON_DEMAND_HEADERS: List[str] = [
    "Дата/время", "Команда", "Адрес", "Сегмент", "Тип сделки", "Площадь, м²",
    "Цена, ₽", "Цена за м², ₽", "Рыночная за м², ₽", "Отклонение, %",
    "Доходность, %", "Капитализация, %", "Окупаемость, лет", "ГАП годовой, ₽",
    "Вердикт/статус", "Аналогов всего", "Продажа", "Аренда",
    "lot_uuid", "user_id",
]


def _split_by_type(offers: List[Offer]) -> tuple:
    """Разделяет офферы на (sale, rent) по полю type. Нейтрален к None."""
    sale, rent = [], []
    for o in offers or []:
        if getattr(o, "type", "sale") == "rent":
            rent.append(o)
        else:
            sale.append(o)
    return sale, rent


def persist_on_demand_analogs(offers: List[Offer], source: str) -> str:
    """Ставит свежий lot_uuid на каждый оффер и пишет sale→cian_sale_all,
    rent→cian_rent_all (через тот же push_offers, что и утренний парсинг).

    Returns: сгенерированный lot_uuid (пустая строка при неудаче).
    """
    lot_uuid = str(uuid.uuid4())
    current_offers = [
        offer
        for offer in (offers or [])
        if (getattr(offer, "source", "") or "") != "historical_csv"
    ]
    skipped_historical = len(offers or []) - len(current_offers)
    if skipped_historical:
        logger.info(
            "On-demand persist (%s): skipped %d historical CSV offers",
            source,
            skipped_historical,
        )
    sale, rent = _split_by_type(current_offers)
    for o in sale + rent:
        try:
            o.lot_uuid = lot_uuid
        except Exception:
            pass  # frozen/странный объект — не страшно, push_offers просто пропустит
    try:
        from parser.google_sheets import push_offers
        if sale:
            push_offers(SALE_SHEET, sale)
        if rent:
            push_offers(RENT_SHEET, rent)
        logger.info(
            "On-demand persist (%s): %d sale → %s, %d rent → %s (lot_uuid=%s)",
            source, len(sale), SALE_SHEET, len(rent), RENT_SHEET, lot_uuid[:8],
        )
    except Exception as e:
        logger.error("On-demand persist offers (%s) failed: %s", source, e)
        return ""
    return lot_uuid


def persist_on_demand_summary(row: List[Any]) -> None:
    """Добавляет сводную строку в лист on_demand_results.
    При первой записи создаёт лист и пишет шапку. Никогда не пробрасывает исключения.
    """
    try:
        from parser.google_sheets import _svc, _append
        from parser.config import GSHEET_ID

        # Проверяем, есть ли уже шапка (чтобы не дублировать). Если первая строка
        # существует и непустая — считаем шапку присутствующей и не пишём вторую
        # (даже если её содержимое отличается от нашего).
        needs_header = True
        try:
            res = _svc.spreadsheets().values().get(
                spreadsheetId=GSHEET_ID, range=f"{ON_DEMAND_SHEET}!A1:Z1"
            ).execute()
            vals = res.get("values") or []
            if vals and any(str(c).strip() for c in vals[0]):
                needs_header = False
        except Exception:
            needs_header = True  # лист мог не существовать — _append создаст его

        if needs_header:
            _append(ON_DEMAND_SHEET, [ON_DEMAND_HEADERS])
        _append(ON_DEMAND_SHEET, [row])
        logger.info("On-demand summary row appended to %s", ON_DEMAND_SHEET)
    except Exception as e:
        logger.error("On-demand summary persist failed: %s", e)


def _now_str() -> str:
    return datetime.now().strftime("%d.%m.%Y %H:%M")


def persist_market_analysis(result, input_data, user_id: int = 0) -> None:
    """Записывает результат /market: аналоги в cian_sale_all/cian_rent_all
    + сводную строку в on_demand_results. Никогда не пробрасывает исключения.
    """
    try:
        analogs = getattr(result, "all_analogs", None) or getattr(result, "analogs", []) or []
        lot_uuid = persist_on_demand_analogs(analogs, "/market")
        sale_n, rent_n = _split_by_type(analogs)
        row = [
            _now_str(), "/market",
            getattr(result, "address", "") or getattr(input_data, "normalized_address", ""),
            getattr(result, "segment", ""),
            getattr(result, "deal_type", ""),
            getattr(result, "area", 0) or getattr(input_data, "area", 0),
            0,   # цена лота — неприменимо для /market
            0,   # текущая цена за м² — неприменимо
            getattr(result, "median_price_per_sqm", 0),
            0,   # отклонение — неприменимо
            0, 0, 0,  # доходность / капитализация / окупаемость — неприменимы для /market
            getattr(result, "gap_yearly", 0),
            "market",
            getattr(result, "analogs_count", len(analogs)),
            len(sale_n), len(rent_n),
            lot_uuid, user_id,
        ]
        persist_on_demand_summary(row)
    except Exception as e:
        logger.error("persist_market_analysis failed: %s", e)


def persist_lot_evaluation(result, input_data, user_id: int = 0) -> None:
    """Записывает результат /evaluate: аналоги (sale+rent через all_analogs)
    в cian_sale_all/cian_rent_all + сводную строку с KPI в on_demand_results.
    Никогда не пробрасывает исключения.
    """
    try:
        analogs = getattr(result, "all_analogs", None) or getattr(result, "analogs", []) or []
        lot_uuid = persist_on_demand_analogs(analogs, "/evaluate")
        sale, rent = _split_by_type(analogs)
        verdict = getattr(result, "verdict", None)
        verdict_str = verdict.value if verdict is not None and hasattr(verdict, "value") else str(verdict or "")
        row = [
            _now_str(), "/evaluate",
            getattr(result, "address", ""),
            getattr(result, "segment", ""),
            getattr(result, "deal_type", ""),
            getattr(result, "area", 0),
            getattr(result, "price", 0),
            getattr(result, "price_per_sqm", 0),
            getattr(result, "market_price_per_sqm", 0),
            getattr(result, "market_deviation_percent", 0),
            getattr(result, "annual_yield_percent", 0),
            getattr(result, "capitalization_percent", 0),
            getattr(result, "payback_years", 0),
            getattr(result, "gap_yearly", 0),
            verdict_str,
            getattr(result, "analogs_count", len(analogs)),
            len(sale), len(rent),
            lot_uuid, user_id,
        ]
        persist_on_demand_summary(row)
    except Exception as e:
        logger.error("persist_lot_evaluation failed: %s", e)


# Удерживаем ссылки на фоновые задачи персиста, чтобы asyncio GC не отменил их
# до завершения (документированный футган fire-and-forget create_task).
_persist_tasks: set = set()


def fire_and_forget(func, *args) -> Optional[Any]:
    """Запустить sync-функцию персиста в фоне через asyncio.to_thread, удерживая
    ссылку на задачу. Сама func должна глушить свои исключения (наши persist_*
    делают это). Безопасно вызывать только внутри работающего event loop (из хендлера).
    """
    try:
        task = asyncio.create_task(asyncio.to_thread(func, *args))
        _persist_tasks.add(task)
        task.add_done_callback(_persist_tasks.discard)
        return task
    except RuntimeError:
        # Нет запущенного loop — выполним синхронно как fallback (не должно случаться в хендлере)
        try:
            func(*args)
        except Exception:
            logger.exception("fire_and_forget sync fallback failed")
        return None
