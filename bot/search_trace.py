"""
Search Trace — структурированная трассировка пути поиска аналогов.

Собирает события пайплайна (геокод, кэш, live-поиск, fallback-стратегии,
MAP API, фильтры воронки) и рендерит их как Telegram-спойлер с:
  (а) воронкой пайплайна — сколько офферов осталось на каждом шаге;
  (б) списком конкретных ссылок на CIAN-объявления с атрибуцией источника.

Использование:
    trace = SearchTrace()
    # … передаётся по цепочке вызовов …
    trace.add("cache", "📦", "Кэш: промах")
    trace.final_offers = final_analogs
    spoiler_text = trace.render_telegram()
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, List, Optional

if TYPE_CHECKING:
    from core.models import Offer

# Максимальное кол-во офферов в листинге спойлера (Telegram limit ~4096 chars)
MAX_OFFERS_IN_TRACE = 20

# Бюджет символов на тело спойлера до упаковки в <tg-spoiler> (Telegram hard limit
# на сообщение ~4096; оставляем запас под теги-обёртки и остальной текст результата).
_TRACE_BODY_MAX_CHARS = 3900


@dataclass
class TraceEvent:
    """Одно событие в трассировке поиска."""

    stage: str          # "geocode" | "cache" | "live_search" | "map_api" | "filter" | "market"
    emoji: str
    label: str          # человеческая строка на русском
    count_in: int = 0
    count_out: int = 0
    detail: str = ""    # fallback name, URL snippet, cache key, error reason
    ts: float = field(default_factory=time.monotonic)


@dataclass
class SearchTrace:
    """Коллектор трассировки поиска аналогов."""

    events: List[TraceEvent] = field(default_factory=list)
    started_at: float = field(default_factory=time.monotonic)

    # Режим поиска: "both" | "list_only" | "map_only" | "" (неизвестен)
    search_mode: str = ""

    # Агрегированные флаги — для быстрого рендера
    map_api_used: bool = False
    map_offer_count: int = 0
    map_zero_response: bool = False
    cache_hit: bool = False
    captcha_detected: bool = False
    fallback_strategy: str = ""

    # Финальный список офферов — для per-offer листинга
    final_offers: List["Offer"] = field(default_factory=list)

    def add(
        self,
        stage: str,
        emoji: str,
        label: str,
        count_in: int = 0,
        count_out: int = 0,
        detail: str = "",
    ) -> None:
        """Добавить событие в трассу."""
        self.events.append(
            TraceEvent(
                stage=stage,
                emoji=emoji,
                label=label,
                count_in=count_in,
                count_out=count_out,
                detail=detail,
            )
        )

    def elapsed_seconds(self) -> float:
        """Время от начала трассировки до момента вызова, в секундах."""
        return time.monotonic() - self.started_at

    # ── Рендеры ──────────────────────────────────────────────────────────

    def render_telegram(self) -> str:
        """
        Вернуть HTML-строку для Telegram (parse_mode=HTML).
        Обёрнуто в <tg-spoiler> — коллапсируется по умолчанию.
        Пустая трасса → пустая строка (спойлер не добавляется).
        """
        if not self.events and not self.final_offers:
            return ""

        elapsed = int(self.elapsed_seconds())
        lines: List[str] = []

        _mode_labels = {
            "both": "🔀 Оба источника",
            "list_only": "📋 Только cat.php",
            "map_only": "🗺️ Только карта",
        }
        mode_str = _mode_labels.get(self.search_mode, "")
        mode_suffix = f" · {mode_str}" if mode_str else ""
        lines.append(f"🔍 <b>Трассировка поиска</b> ({elapsed}с){mode_suffix}")
        lines.append("")

        # ── Воронка пайплайна ─────────────────────────────────────────
        for ev in self.events:
            if ev.count_in > 0 and ev.count_out > 0 and ev.count_in != ev.count_out:
                counter = f" {ev.count_in}→{ev.count_out}"
            elif ev.count_out > 0:
                counter = f" {ev.count_out}"
            elif ev.count_in > 0:
                counter = f" {ev.count_in}"
            else:
                counter = ""

            detail_str = f" <i>({ev.detail})</i>" if ev.detail else ""
            lines.append(f"{ev.emoji} {ev.label}{counter}{detail_str}")

        # ── Per-offer листинг ─────────────────────────────────────────
        if self.final_offers:
            lines.append("")
            lines.append(f"📋 <b>Найденные аналоги</b> ({len(self.final_offers)}):")
            shown = self.final_offers[:MAX_OFFERS_IN_TRACE]
            for i, offer in enumerate(shown, 1):
                via = _offer_via_label(offer)
                dist = getattr(offer, "distance_to_lot", 0.0) or 0.0
                area = getattr(offer, "area", 0.0) or 0.0
                ppm = getattr(offer, "price_per_sqm", 0.0) or 0.0
                url = getattr(offer, "url", "") or ""
                search_url = getattr(offer, "search_url", "") or ""
                offer_id = getattr(offer, "id", "") or ""
                is_historical = (
                    (getattr(offer, "source", "") or "") == "historical_csv"
                )

                # Строка с расстоянием и площадью
                meta_parts = []
                if dist > 0:
                    meta_parts.append(f"{dist:.1f}км")
                if area > 0:
                    meta_parts.append(f"{area:,.0f}м²")
                if ppm > 0:
                    meta_parts.append(f"{ppm:,.0f}₽/м²")
                meta = " · ".join(meta_parts)

                if url and not is_historical:
                    link = f'<a href="{url}">№{offer_id}</a>'
                else:
                    link = f"№{offer_id}"

                # Ссылка на страницу поиска (откуда взялось объявление)
                src_link = (
                    f' · <a href="{search_url}">📄 поиск</a>'
                    if search_url and not is_historical
                    else ""
                )

                lines.append(f"{i}. {link}")
                lines.append(f"   via {via}{src_link}" + (f" · {meta}" if meta else ""))

            leftover = len(self.final_offers) - MAX_OFFERS_IN_TRACE
            if leftover > 0:
                lines.append(f"   … ещё {leftover}")

        body = "\n".join(lines)

        # Telegram 4096 char hard limit — обрезаем тело перед упаковкой.
        # Режем ТОЛЬКО по границам строк: каждая строка содержит свой <a>…</a>
        # целиком, поэтому отбрасывание целых строк не может разорвать HTML-тег.
        # Посимвольная обрезка (body[:N]) расщепляла бы <a href=…> и Telegram
        # отвечал "can't parse entities: Unclosed start tag".
        if len(body) > _TRACE_BODY_MAX_CHARS:
            marker = "\n…(обрезано)"
            budget = _TRACE_BODY_MAX_CHARS - len(marker)
            kept: List[str] = []
            used = 0
            for line in lines:
                add = len(line) + (1 if kept else 0)  # +1 за перевод строки
                if used + add > budget:
                    break
                kept.append(line)
                used += add
            body = "\n".join(kept) + marker

        return f"<tg-spoiler>{body}</tg-spoiler>"


# ── Вспомогательные функции ───────────────────────────────────────────────────


def _offer_via_label(offer: "Offer") -> str:
    """Человеческий ярлык источника оффера."""
    source = getattr(offer, "source", "") or ""
    fallback = getattr(offer, "fallback_strategy", "") or ""
    orig = getattr(offer, "original_source", "") or ""

    if source == "map_api":
        return "🗺️ map_api"
    if source == "offers_cache":
        orig_label = orig if orig else "?"
        return f"📦 кэш (orig: {orig_label})"
    if source == "csv":
        return "📂 CSV"
    if source == "historical_csv":
        snapshot_date = getattr(offer, "source_snapshot_date", "") or "?"
        return f"🗄️ архив ({snapshot_date})"
    if source == "live":
        if fallback:
            return f"🔄 cat.php ({fallback})"
        return "🔄 cat.php"
    return source or "?"
