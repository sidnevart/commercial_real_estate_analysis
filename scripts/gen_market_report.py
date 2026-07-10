#!/usr/bin/env python3
"""Generate MARKET_FLOW_TEST_REPORT.md from logs/market_batch_results.ndjson."""
import os
import re
import json

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NDJSON = os.path.join(PROJ, "logs", "market_batch_results.ndjson")
OUT = os.path.join(PROJ, "MARKET_FLOW_TEST_REPORT.md")

import sys
sys.path.insert(0, PROJ)
from dotenv import load_dotenv
load_dotenv(os.path.join(PROJ, ".env"))
from core.config import CONFIG

ADDR_TITLE = {
    "A1": "Балашиха, Шоссе Энтузиастов, 9/2",
    "A2": "Академика Северина, 4 (Томилино)",
    "A3": "Балашиха, деревня Полтево",
    "A4": "Балашиха, деревня Пуршево",
    "A5": "Балашиха, Разинское шоссе, 69",
    "A6": "Балашиха, мкр Николо-Архангельский, производственно-складская зона, вл. 2А",
}
ADDR_ORDER = ["A1", "A2", "A3", "A4", "A5", "A6"]


def num(s):
    if s is None:
        return None
    return int(re.sub(r"[^\d]", "", s)) if re.search(r"\d", s) else None


def parse_final(text):
    """Parse a success market message into a dict."""
    d = {"median": None, "unit": "", "low": None, "high": None, "estimate": None,
         "gap_year": None, "gap_month": None, "count": None, "comment": "", "analogs": [],
         "src_search": ""}
    if not text:
        return d
    # cut trace spoiler if present
    cut = text.split("🔍 Трассировка поиска")[0]
    m = re.search(r"Медианная цена за м²:\s*([\d\s,]+)\s*(₽/м²(?:/год)?)", cut)
    if m:
        d["median"] = num(m.group(1)); d["unit"] = m.group(2)
    m = re.search(r"Диапазон:\s*([\d\s,]+)\s*—\s*([\d\s,]+)", cut)
    if m:
        d["low"] = num(m.group(1)); d["high"] = num(m.group(2))
    m = re.search(r"Оценка [^:]+:\s*([\d\s,]+)\s*₽", cut)
    if m:
        d["estimate"] = num(m.group(1))
    m = re.search(r"ГАП \(годовой\):\s*([\d\s,]+)", cut)
    if m:
        d["gap_year"] = num(m.group(1))
    m = re.search(r"ГАП \(месячный\):\s*([\d\s,]+)", cut)
    if m:
        d["gap_month"] = num(m.group(1))
    m = re.search(r"Найдено аналогов:\s*(\d+)", cut)
    if m:
        d["count"] = int(m.group(1))
    m = re.search(r"СИТУАЦИЯ НА РЫНКЕ\s*\n+\s*(.+?)(?:\n\n|━)", cut, re.S)
    if m:
        d["comment"] = m.group(1).strip().replace("\n", " ")
    m = re.search(r"Источники поиска:\s*(.+)", cut)
    if m:
        d["src_search"] = m.group(1).strip()
    # analog blocks
    seg = cut.split("ТОП АНАЛОГИ")
    if len(seg) > 1:
        body = seg[1]
        blocks = re.split(r"\n(?=\s*\d+\.\s)", body)
        for b in blocks:
            mm = re.match(r"\s*(\d+)\.\s*(.+)", b)
            if not mm:
                continue
            addr = mm.group(2).strip().rstrip(".").strip()
            am = re.search(r"([\d\s,]+)\s*м²,\s*([\d\s,]+)\s*₽/м²", b)
            area = num(am.group(1)) if am else None
            ppm = num(am.group(2)) if am else None
            dm = re.search(r"📏\s*([\d.,]+)\s*км", b)
            dist = dm.group(1) if dm else None
            sm = re.search(r"(из списка \([^)]+\)|из карты|из CSV)", b)
            src = sm.group(1) if sm else ""
            rm = re.search(r"raw source:\s*(.+)", b)
            raw = rm.group(1).strip() if rm else ""
            d["analogs"].append({"addr": addr, "area": area, "ppm": ppm,
                                 "dist": dist, "src": src, "raw": raw})
    return d


def parse_no_analogs(text):
    if not text:
        return ""
    m = re.search(r"не удался\s*\n+\s*(.+?)(?:\n\n|$)", text, re.S)
    return m.group(1).strip().replace("\n", " ") if m else text[:200]


def fmt(n):
    return f"{n:,}".replace(",", " ") if isinstance(n, int) else "—"


def main():
    recs = [json.loads(l) for l in open(NDJSON, encoding="utf-8") if l.strip()]
    for r in recs:
        if r["status"] == "success":
            r["p"] = parse_final(r.get("final_text") or "")
        elif r["status"] == "no_analogs":
            r["reason"] = parse_no_analogs(r.get("final_text") or "")
    by_addr = {k: [] for k in ADDR_ORDER}
    for r in recs:
        by_addr.setdefault(r["key"], []).append(r)

    # status counts
    from collections import Counter
    cnt = Counter(r["status"] for r in recs)

    L = []
    A = L.append
    A("# Отчёт о тестировании сценария `/market` (live, через Telegram)\n")
    A("**Что тестировалось.** Полный диалог `/market` бота "
      "`@nedvizhka_analys_with_ai_bot` для списка адресов в Балашихе / Томилино — "
      "так, как его проходит живой пользователь в Telegram. Каждый прогон — это "
      "реальный live-поиск аналогов на ЦИАН (Selenium/Chrome), а не мок.\n")
    A("**Как тестировалось.** Локальный инстанс бота (`run_bot_local.py`, "
      "`LOCAL_MODE`, тестовый токен того же бота) + userbot-сессия Telethon "
      "(`@sidnevart`), которая автоматически проходит FSM: адрес → подтверждение "
      "геометки → сегмент → площадь → тип сделки → ожидание результата. Ожидание "
      "результата шло **без искусственного лимита** — до фактического ответа бота "
      "(📊) или ошибки (❌).\n")
    A(f"**Матрица прогонов: {len(recs)}.** Адреса 1–2 (Шоссе Энтузиастов, Ак. "
      "Северина) прогнаны в трёх сегментах — `Склад`, `Производство`, "
      "`Стрит-ритейл`; адреса 3–6 (складская зона) — в сегменте `Склад`. "
      "Площади: для адресов 1–2 — 100 и 200 м²; для складов — 500 / 1000 / 2000 м². "
      "Каждая комбинация прогнана в двух типах сделки — `Покупка` и `Аренда`.\n")

    A("## 1. Итоги\n")
    A(f"- ✅ Успешно (есть рыночная оценка): **{cnt.get('success',0)}**")
    A(f"- ⚪ Без аналогов (валидный исход, см. ниже): **{cnt.get('no_analogs',0)}**")
    A(f"- ❌ Ошибки после ретраев: **{cnt.get('error',0)+cnt.get('timeout',0)+cnt.get('exception',0)}**")
    A("")
    A("**Главные наблюдения:**")
    A("1. Геокодирование всех 6 адресов прошло корректно (включая сложный "
      "«…производственно-складская зона, вл. 2А» и деревни Полтево/Пуршево).")
    A("2. По сегменту `Склад` для крупных площадей (500–2000 м²) аналоги стабильно "
      "находятся; по `Аренда` для **малых** складов (100–200 м²) аналогов на ЦИАН "
      "практически нет — отсюда часть исходов «без аналогов».")
    A("3. Район «Балашиха» отсутствует в статическом маппинге ЦИАН, поэтому поиск "
      "уходит в fallback по улице, а затем по всему городу/региону (радиус live-"
      "поиска расширяется до 20 км). Это влияет на состав аналогов — см. §2.")
    A("")

    # selection criteria
    rad = CONFIG.get("area_search_radius")
    rmin = CONFIG.get("analogs_area_min_ratio"); rmax = CONFIG.get("analogs_area_max_ratio")
    rhard = CONFIG.get("analogs_area_hard_max_ratio")
    mo_km = CONFIG.get("mo_sparse_radius_fallback_km")
    A("## 2. Почему конкретный объект попадает в ответ (критерии отбора)\n")
    A("Аналог проходит в выдачу, только если выполнены ВСЕ условия ниже. Это и есть "
      "ответ на вопрос «почему эти результаты»:\n")
    A("1. **Источник.** Tier-1 (CSV) отключён (`analog_search_live_only=true`) — все "
      "аналоги добыты **live с ЦИАН**: список `cat.php` и/или карта ЦИАН, плюс "
      "повторное использование SQLite-кэша офферов (TTL). В отчёте источник каждого "
      "аналога подписан: `из списка (район/микрорайон/вся МО)`, `из карты`, а в "
      "raw — `CIAN live` / `SQLite-кэш` / `map_api`.")
    A("2. **Воронка поиска.** Сначала пробуется район из адреса; если он не найден в "
      "маппинге ЦИАН (как «Балашиха») — улица; если и там пусто — весь город/регион. "
      f"На разреженных сегментах радиус live-поиска расширяется до {mo_km} км.")
    A(f"3. **Тип сделки.** Продажа и аренда никогда не смешиваются: для `Покупка` "
      "берутся только sale-офферы, для `Аренда` — только rent. Если после фильтра "
      "по типу сделки офферов не осталось — исход «без аналогов».")
    A(f"4. **Радиус.** Финальный фильтр оставляет аналоги в пределах "
      f"**{rad} км** от объекта (live-поиск собирает шире, до {mo_km} км, затем "
      "идёт обрезка по расстоянию; объекты без координат отбрасываются).")
    A(f"5. **Площадь.** Аналог должен попадать в коридор **{rmin}×–{rmax}×** площади "
      f"объекта (для 1000 м² это 500–1500 м²); при нехватке коридор расширяется до "
      f"жёсткого максимума **{rhard}×**.")
    A("6. **Дедупликация.** Дубли по адресу/площади/цене схлопываются "
      f"(±{CONFIG.get('analog_dedupe_area_tolerance_m2')} м², "
      f"±{int(float(CONFIG.get('analog_dedupe_price_tolerance_ratio'))*100)}% цены).")
    A(f"7. **Фильтр ценовых выбросов (IQR).** При ≥{CONFIG.get('market_outlier_min_analogs')} "
      "аналогах из расчёта медианы выкидываются ценовые выбросы "
      f"(границы по IQR×{CONFIG.get('market_outlier_iqr_multiplier')} и по "
      f"{CONFIG.get('market_outlier_low_ratio')}×–{CONFIG.get('market_outlier_high_ratio')}× "
      "медианы), но не более чем до "
      f"{CONFIG.get('market_outlier_min_keep')} оставшихся.")
    A("8. **Локалити-фильтр МО** (`strict_mo_locality_filter=true`) и пошаговая "
      "валидация финальных офферов (открытие карточки; при капче ЦИАН проверка "
      "конкретного оффера пропускается, но он остаётся в выдаче).")
    A("")
    A("**Медиана и единицы.** Оценка = медианная цена за м² × площадь. Для аренды "
      "медиана показывается в **₽/м²/год**, а в списке аналогов цена за м² — "
      "**помесячная** (₽/м²/мес). Это не ошибка, а разные единицы; ГАП считается из "
      "годовой ставки.\n")

    # problems
    A("## 3. Найденные проблемы и поведение под нагрузкой\n")
    A("- **(БАГ, латентный) Спойлер-трассировка ломает HTML.** При включённом "
      "`SHOW_SEARCH_TRACE` длинное сообщение-результат обрезается в "
      "`search_trace.render_telegram()` по 3900 символам без учёта тегов → может "
      "разрезать `<a href>` → Telegram отвечает `can't parse entities: Unclosed "
      "start tag` → бот показывает «❌ Ошибка анализа» вместо результата. На "
      "прод-конфиге трасса выключена, поэтому клиентов это не задевает, но риск "
      "латентный (3 прогона из первой партии упали именно так; после отключения "
      "трассы те же кейсы прошли успешно). Рекомендация: делать обрезку трассы "
      "по границам тегов или резать список ссылок, а не строку.")
    A("- **(транзиентное) Падение вкладки Chrome** (`tab crashed`) — "
      "`ChromeSingleton` сам перезапускает драйвер; прогоны восстанавливаются.")
    A("- **(транзиентное) Обрыв связи с Telegram API** "
      "(`Connection reset by peer` к `api.telegram.org`) — один прогон "
      "(`A5 / Склад / 2000 / Покупка`) упал на отправке готового результата; "
      "повторный прогон прошёл успешно.")
    A("- **(внешнее) Капча ЦИАН** появляется только на этапе пошаговой валидации "
      "карточек (`/rent/commercial/…`) — обрабатывается, проверка оффера "
      "пропускается, поиск не блокируется.")
    A("")

    # client summary table
    A("## 4. Сводка для заказчика\n")
    A("Цена/диапазон — за м². Для аренды — ₽/м²/**год**. «—» = показатель не "
      "применим (например, ГАП только для аренды).\n")
    A("| Адрес | Сегмент | S, м² | Сделка | Медиана | Диапазон | Оценка, ₽ | ГАП/год, ₽ | Аналогов | Статус |")
    A("|---|---|---:|---|---:|---|---:|---:|---:|---|")
    for k in ADDR_ORDER:
        for r in sorted(by_addr.get(k, []), key=lambda x: (x["segment"], x["area"], x["deal"])):
            short = ADDR_TITLE[k].split(",")[1].strip() if "," in ADDR_TITLE[k] else ADDR_TITLE[k]
            short = {"A1": "Ш. Энтузиастов 9/2", "A2": "Ак. Северина 4",
                     "A3": "д. Полтево", "A4": "д. Пуршево", "A5": "Разинское ш. 69",
                     "A6": "Николо-Архангельский 2А"}[k]
            if r["status"] == "success":
                p = r["p"]
                rng = f"{fmt(p['low'])}–{fmt(p['high'])}" if p["low"] else "—"
                A(f"| {short} | {r['segment']} | {fmt(r['area'])} | {r['deal']} | "
                  f"{fmt(p['median'])} | {rng} | {fmt(p['estimate'])} | "
                  f"{fmt(p['gap_year']) if p['gap_year'] else '—'} | {p['count']} | ✅ |")
            else:
                tag = "⚪ без аналогов" if r["status"] == "no_analogs" else "❌ " + r["status"]
                A(f"| {short} | {r['segment']} | {fmt(r['area'])} | {r['deal']} | — | — | — | — | 0 | {tag} |")
    A("")

    # per-address detail
    A("## 5. Детально по адресам — что нашлось и почему\n")
    for k in ADDR_ORDER:
        rs = by_addr.get(k, [])
        norm = next((r.get("normalized_address") for r in rs if r.get("normalized_address")), None)
        A(f"### {k}. {ADDR_TITLE[k]}\n")
        if norm:
            A(f"**Геокодинг:** `{norm}`\n")
        for r in sorted(rs, key=lambda x: (x["segment"], x["area"], x["deal"])):
            head = f"**{r['segment']} · {fmt(r['area'])} м² · {r['deal']}**"
            if r["status"] == "success":
                p = r["p"]
                line = (f"{head} — медиана **{fmt(p['median'])} {p['unit']}**, "
                        f"диапазон {fmt(p['low'])}–{fmt(p['high'])}, оценка "
                        f"**{fmt(p['estimate'])} ₽**")
                if p["gap_year"]:
                    line += f", ГАП/год {fmt(p['gap_year'])} ₽ (мес {fmt(p['gap_month'])} ₽)"
                line += f", аналогов {p['count']}."
                A(line)
                if p["src_search"]:
                    A(f"  - Источник списка: {p['src_search']}")
                for i, a in enumerate(p["analogs"], 1):
                    seg_unit = "₽/м²/мес" if "год" in p["unit"] else "₽/м²"
                    meta = []
                    if a["area"]:
                        meta.append(f"{fmt(a['area'])} м²")
                    if a["ppm"]:
                        meta.append(f"{fmt(a['ppm'])} {seg_unit}")
                    if a["dist"]:
                        meta.append(f"{a['dist']} км")
                    src = a["src"] or a["raw"]
                    A(f"  - {a['addr']} — {', '.join(meta)} · {src}")
                A("")
            elif r["status"] == "no_analogs":
                A(f"{head} — ⚪ **без аналогов.** Причина: {r.get('reason','')}")
                A("")
            else:
                A(f"{head} — ❌ {r['status']}: {r.get('error_detail') or (r.get('final_text') or '')[:120]}")
                A("")

    A("## 6. Как это воспроизвести / приложения\n")
    A("- Драйвер: `scripts/market_flow_batch_test.py` (Telethon, гоняет FSM, ждёт "
      "результат без лимита; резюмируемый — пишет `logs/market_batch_results.ndjson`).")
    A("- Запуск бота для теста: `scripts/_run_local_bot_traced.py` → "
      "`run_bot_local.py` (прод-конфиг, трасса выключена).")
    A("- Сырые результаты: `logs/market_batch_results.ndjson`, "
      "`logs/market_batch_summary.json`.")
    A("- Логи пайплайна бота: `logs/local_bot_run.log` (без трассы), "
      "`logs/local_bot_run.trace.log` (первая партия, с трассой-воронкой).")
    A("")

    with open(OUT, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print("wrote", OUT, "| records:", len(recs), "| statuses:", dict(cnt))


if __name__ == "__main__":
    main()
