"""
Локальный реестр CIAN street ID (SQLite + JSON экспорт).

Назначение:
1) быстрый lookup street_id без обращения к CIAN API;
2) накопление базы из любых источников (ручной ввод, внешний сервис, Selenium);
3) хранение в SQLite для массовой работы + JSON для совместимости.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from pathlib import Path
from typing import List, Optional, Tuple

from fuzzywuzzy import fuzz, process

log = logging.getLogger(__name__)

DEFAULT_DB_PATH = Path("data/cian_streets.db")
DEFAULT_SIMPLE_JSON_PATH = Path("parser/data/cian_street_ids_simple.json")
DEFAULT_DETAILED_JSON_PATH = Path("parser/data/cian_streets_database.json")

_STREET_REPLACEMENTS = [
    (r"\bул\.?\b", "улица"),
    (r"\bпр[-\s]?кт\.?\b", "проспект"),
    (r"\bпр-т\b", "проспект"),
    (r"\bпер\.?\b", "переулок"),
    (r"\bб-р\b", "бульвар"),
    (r"\bнаб\.?\b", "набережная"),
    (r"\bш\.?\b", "шоссе"),
    (r"\bпр-д\b", "проезд"),
    (r"\bпл\.?\b", "площадь"),
]

_CITY_ALIASES = {
    "г москва": "москва",
    "город москва": "москва",
    "мск": "москва",
    "мо": "московская область",
    "м.о.": "московская область",
    "московская обл": "московская область",
    "московская обл.": "московская область",
}


def normalize_city_name(city: str) -> str:
    if not city:
        return ""
    city_norm = city.strip().lower().replace("ё", "е")
    city_norm = re.sub(r"[^\w\s-]", " ", city_norm)
    city_norm = re.sub(r"\s+", " ", city_norm).strip()
    return _CITY_ALIASES.get(city_norm, city_norm)


def normalize_street_name(street_name: str) -> str:
    if not street_name:
        return ""

    value = street_name.strip().lower().replace("ё", "е")
    value = value.replace("—", "-").replace("–", "-")

    # Убираем хвосты вида ", дом 10" / ", д. 10" / " 10с1".
    value = re.sub(r",?\s*(дом|д\.?)\s*\d+[а-яa-z0-9/\\-]*.*$", "", value)
    value = re.sub(r",?\s*\d+[а-яa-z0-9/\\-]*\s*$", "", value)

    for pattern, replacement in _STREET_REPLACEMENTS:
        value = re.sub(pattern, replacement, value)

    value = re.sub(r"[^\w\s-]", " ", value)
    value = re.sub(r"\s+", " ", value).strip()
    return value


class CianStreetRegistry:
    """SQLite-реестр street_id с fuzzy-поиском и JSON-экспортом."""

    def __init__(
        self,
        db_path: Path | str = DEFAULT_DB_PATH,
        simple_json_path: Path | str = DEFAULT_SIMPLE_JSON_PATH,
        detailed_json_path: Path | str = DEFAULT_DETAILED_JSON_PATH,
    ) -> None:
        self.db_path = Path(db_path)
        self.simple_json_path = Path(simple_json_path)
        self.detailed_json_path = Path(detailed_json_path)

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.simple_json_path.parent.mkdir(parents=True, exist_ok=True)
        self.detailed_json_path.parent.mkdir(parents=True, exist_ok=True)

        self._ensure_schema()
        self._bootstrap_from_legacy_json_if_empty()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS streets (
                    normalized_name TEXT NOT NULL,
                    city TEXT NOT NULL,
                    street_id INTEGER NOT NULL,
                    original_name TEXT NOT NULL,
                    source TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (datetime('now')),
                    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                    PRIMARY KEY (normalized_name, city)
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_streets_city
                ON streets(city)
                """
            )
            conn.commit()

    def _is_empty(self) -> bool:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM streets").fetchone()
            return not row or int(row["cnt"]) == 0

    def _bootstrap_from_legacy_json_if_empty(self) -> None:
        if not self._is_empty():
            return

        loaded = 0
        loaded += self._import_simple_json(self.simple_json_path)
        loaded += self._import_detailed_json(self.detailed_json_path)

        if loaded:
            log.info("✅ Инициализирован реестр street_id: %s записей", loaded)
        else:
            log.info("ℹ️ Реестр street_id пуст (ожидаемо для нового проекта)")

    def _import_simple_json(self, file_path: Path) -> int:
        if not file_path.exists():
            return 0
        try:
            data = json.loads(file_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return 0
        except Exception as e:
            log.warning("Не удалось прочитать %s: %s", file_path, e)
            return 0

        imported = 0
        for key, value in data.items():
            if not isinstance(key, str):
                continue
            try:
                street_id = int(value)
            except Exception:
                continue

            street_name, city = self._parse_legacy_key(key)
            if not street_name:
                continue
            if self.upsert(street_name, street_id, city=city, source="legacy_simple"):
                imported += 1
        return imported

    def _import_detailed_json(self, file_path: Path) -> int:
        if not file_path.exists():
            return 0
        try:
            data = json.loads(file_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return 0
        except Exception as e:
            log.warning("Не удалось прочитать %s: %s", file_path, e)
            return 0

        imported = 0
        for region_key, default_city in (("moscow", "москва"), ("mo", "московская область")):
            region_data = data.get(region_key, {})
            if not isinstance(region_data, dict):
                continue
            streets = region_data.get("streets", {})
            if not isinstance(streets, dict):
                continue
            for street_name, street_id in streets.items():
                if not isinstance(street_name, str):
                    continue
                try:
                    sid = int(street_id)
                except Exception:
                    continue
                if self.upsert(street_name, sid, city=default_city, source="legacy_detailed"):
                    imported += 1
        return imported

    @staticmethod
    def _parse_legacy_key(key: str) -> Tuple[str, str]:
        # Формат legacy: "улица Тверская (Москва)" / "(МО)"
        if "(" not in key or ")" not in key:
            return key.strip(), ""
        name_part = key.split("(", 1)[0].strip()
        city_part = key.split("(", 1)[1].split(")", 1)[0].strip().lower()
        if city_part in {"москва", "msk"}:
            city = "москва"
        elif city_part in {"мо", "московская область"}:
            city = "московская область"
        else:
            city = city_part
        return name_part, city

    def upsert(
        self,
        street_name: str,
        street_id: int,
        city: str = "",
        source: str = "unknown",
        original_name: Optional[str] = None,
    ) -> bool:
        normalized_name = normalize_street_name(street_name)
        normalized_city = normalize_city_name(city)
        if not normalized_name:
            return False

        original = (original_name or street_name).strip() or street_name
        try:
            sid = int(street_id)
        except Exception:
            return False

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO streets (normalized_name, city, street_id, original_name, source, updated_at)
                VALUES (?, ?, ?, ?, ?, datetime('now'))
                ON CONFLICT(normalized_name, city) DO UPDATE SET
                    street_id = excluded.street_id,
                    original_name = excluded.original_name,
                    source = excluded.source,
                    updated_at = datetime('now')
                """,
                (normalized_name, normalized_city, sid, original, source),
            )
            conn.commit()
        return True

    def find(
        self,
        street_name: str,
        city: str = "",
        enable_fuzzy: bool = True,
        fuzzy_threshold: int = 94,
    ) -> Optional[int]:
        normalized_name = normalize_street_name(street_name)
        normalized_city = normalize_city_name(city)
        if not normalized_name:
            return None

        # 1) exact in the exact city
        exact = self._find_exact(normalized_name, normalized_city)
        if exact is not None:
            return exact

        # 2) exact in generic bucket (city="")
        if normalized_city:
            exact_generic = self._find_exact(normalized_name, "")
            if exact_generic is not None:
                return exact_generic

        if not enable_fuzzy:
            return None

        # 3) fuzzy in city bucket (or all if city not set)
        return self._find_fuzzy(normalized_name, normalized_city, threshold=fuzzy_threshold)

    def _find_exact(self, normalized_name: str, normalized_city: str) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT street_id
                FROM streets
                WHERE normalized_name = ? AND city = ?
                LIMIT 1
                """,
                (normalized_name, normalized_city),
            ).fetchone()
            if row:
                return int(row["street_id"])
        return None

    def _find_fuzzy(self, normalized_name: str, normalized_city: str, threshold: int) -> Optional[int]:
        with self._connect() as conn:
            if normalized_city:
                rows = conn.execute(
                    """
                    SELECT normalized_name, street_id
                    FROM streets
                    WHERE city = ? OR city = ''
                    """,
                    (normalized_city,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT normalized_name, street_id
                    FROM streets
                    """
                ).fetchall()

        if not rows:
            return None

        names = [r["normalized_name"] for r in rows]
        best = process.extractOne(
            normalized_name,
            names,
            scorer=fuzz.token_sort_ratio,
            score_cutoff=threshold,
        )
        if not best:
            return None

        best_name = best[0]
        for row in rows:
            if row["normalized_name"] == best_name:
                return int(row["street_id"])
        return None

    def count(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM streets").fetchone()
            return int(row["cnt"]) if row else 0

    def export_json(self) -> Tuple[Path, Path]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT normalized_name, city, street_id
                FROM streets
                ORDER BY city, normalized_name
                """
            ).fetchall()

        simple_map = {}
        detailed = {
            "moscow": {"streets": {}},
            "mo": {"streets": {}},
            "other": {"streets": {}},
            "metadata": {"streets_count": len(rows)},
        }

        for row in rows:
            street_name = row["normalized_name"]
            city = row["city"]
            sid = int(row["street_id"])
            city_label = city or "unknown"
            simple_map[f"{street_name} ({city_label})"] = sid

            if city == "москва":
                detailed["moscow"]["streets"][street_name] = sid
            elif city in {"московская область"}:
                detailed["mo"]["streets"][street_name] = sid
            else:
                detailed["other"]["streets"][f"{street_name} ({city_label})"] = sid

        self.simple_json_path.write_text(
            json.dumps(simple_map, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        self.detailed_json_path.write_text(
            json.dumps(detailed, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return self.simple_json_path, self.detailed_json_path

    def top_missing_candidates(self, items: List[Tuple[str, str]], limit: int = 50) -> List[Tuple[str, str]]:
        missing: List[Tuple[str, str]] = []
        seen = set()
        for street_name, city in items:
            key = (normalize_street_name(street_name), normalize_city_name(city))
            if not key[0] or key in seen:
                continue
            seen.add(key)
            if self.find(street_name, city, enable_fuzzy=False) is None:
                missing.append((street_name, city))
            if len(missing) >= limit:
                break
        return missing
