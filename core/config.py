import os
import yaml
from pathlib import Path
from typing import Dict, Any

from dotenv import load_dotenv

load_dotenv()

CONFIG_FILE_PATH = Path(os.path.dirname(os.path.dirname(__file__))) / "config.yaml"

DEFAULT_CONFIG = {
    "search_area_granularity": "район",
    "area_search_radius": 2,
    # Расписание парсинга/отправки (см. core/schedule_utils.py):
    # parse_time = send_time - parse_send_offset_hours
    "send_time": "10:00",
    "parse_send_offset_hours": 7,
    # Stage 4: рассылка подписчикам «парсинг не работает» (включить ПОСЛЕ стабилизации парсинга)
    "subscriber_failure_alerts_enabled": False,
    "parse_failure_alert_threshold": 2,
    "daily_check_enabled": True,
    "gpt_analysis_enabled": True,
    "advantage_price_threshold": -30,
    "market_yield_threshold": 10,
    "live_search_timeout_sec": 420,
    "live_search_cache_hours": 6,
    "live_timeout_cache_wait_sec": 120,
    "live_timeout_cache_poll_sec": 3,
    "live_search_max_offers": 50,
    "live_search_max_pages": 5,
    "live_search_min_csv_threshold": 3,
    "live_search_page1_links_enough": 20,
    "live_search_mo_fallback_page1_only": True,
    "cian_page_load_timeout_sec": 45,
    "cian_search_links_wait_sec": 30,
    "cian_search_links_sparse_wait_sec": 18,
    "max_offers_to_geocode": 50,
    "radius_drop_unknown_distance": True,
    "strict_mo_locality_filter": True,
    "analog_dedupe_area_tolerance_m2": 1.0,
    "analog_dedupe_price_tolerance_ratio": 0.03,
    "analog_regression_registry_path": "data/analog_regressions.jsonl",
    "mo_sparse_radius_fallback_enabled": True,
    "mo_sparse_radius_fallback_km": 20.0,
    "mo_sparse_radius_fallback_limit": 3,
    "analogs_area_min_ratio": 0.5,
    "analogs_area_max_ratio": 1.5,
    "analogs_area_hard_max_ratio": 2.0,
    "analogs_area_fallback_limit": 3,
    # ВАЖНО: не храним реальные токены в коде/репозитории
    # Значение будет подхватываться из переменных окружения или config.yaml
    "telegram_bot_token": None,
    "telegram_notifications_enabled": True,
    "market_deviation_threshold": -15,
    "market_outlier_filter_enabled": True,
    "market_outlier_min_analogs": 5,
    "market_outlier_min_keep": 3,
    "market_outlier_low_ratio": 0.35,
    "market_outlier_high_ratio": 2.5,
    "market_outlier_iqr_multiplier": 1.5,
    "analog_search_live_only": False,
    "final_offer_validation_enabled": True,
    "final_offer_validation_max_checks": 12,
    "analog_source_debug_enabled": False,
    "min_capitalization_threshold": 500000,
    "yandex_geocoder_api_key": None,
    "gpt_prompt_template": """
You are a real estate classification expert. Based on the property description and details, classify it into one of these categories:

1. Street retail (with entrance from street):
   - 70-120 m²
   - 120-250 m²
   - 250-500 m²
   - 500-1000 m²
   - 1000-1500 m²
   - 1500+ m²

2. Offices:
   - 1000-3500 m²

3. Standalone building:
   - Any size

4. Industrial premises:
   - Up to 1000 m²
   - 1000-3000 m²
   - 3000-5000 m²

5. Commercial land:
   - 1+ hectare

Additionally, indicate:
- If there's any mention of basement or semi-basement
- If there's any indication this is the top floor (keywords: "last floor", "top floor", "mansard")

Property details:
- Name: {name}
- Description: {description}
- Area: {area} m²
- Property category: {category}

Format your answer as JSON:
{{"category": "category_name", "size_category": "size_range", "has_basement": true/false, "is_top_floor": true/false}}
"""
}


def load_config() -> Dict[str, Any]:
    """Load configuration from YAML file or create with defaults if it doesn't exist.

    Приоритет источников:
    1. config.yaml (если существует)
    2. Значения по умолчанию из DEFAULT_CONFIG
    3. Переменные окружения (TELEGRAM_BOT_TOKEN, YANDEX_GEOCODER_API_KEY)
    """
    config: Dict[str, Any] = DEFAULT_CONFIG.copy()

    if CONFIG_FILE_PATH.exists():
        with open(CONFIG_FILE_PATH, "r") as f:
            try:
                file_config = yaml.safe_load(f) or {}
                if isinstance(file_config, dict):
                    config.update(file_config)
            except yaml.YAMLError as e:
                print(f"Error parsing config file: {e}")

    # Перекрываем чувствительные значения из переменных окружения
    # Telegram токены
    telegram_token = os.getenv("TELEGRAM_BOT_TOKEN")
    if telegram_token:
        config["telegram_bot_token"] = telegram_token

    test_bot_token = os.getenv("TEST_BOT_TOKEN")
    if test_bot_token:
        config["test_bot_token"] = test_bot_token

    # Yandex Geocoder
    yandex_api_key = os.getenv("YANDEX_GEOCODER_API_KEY")
    if yandex_api_key:
        config["yandex_geocoder_api_key"] = yandex_api_key

    # Telegram API для E2E тестов
    telegram_api_id = os.getenv("TELEGRAM_API_ID")
    if telegram_api_id:
        config["telegram_api_id"] = int(telegram_api_id)

    telegram_api_hash = os.getenv("TELEGRAM_API_HASH")
    if telegram_api_hash:
        config["telegram_api_hash"] = telegram_api_hash

    telegram_group_id = os.getenv("TELEGRAM_GROUP_ID")
    if telegram_group_id:
        try:
            config["telegram_group_id"] = int(telegram_group_id)
        except ValueError:
            config["telegram_group_id"] = None

    admin_user_ids = os.getenv("ADMIN_USER_IDS") or os.getenv("ADMIN_IDS")
    if admin_user_ids is not None:
        parsed_admin_ids = []
        for raw_id in admin_user_ids.split(","):
            try:
                parsed_admin_ids.append(int(raw_id.strip()))
            except ValueError:
                continue
        config["admin_user_ids"] = parsed_admin_ids

    # GPT Tunnel (также читается напрямую в gpt_tunnel_client.py)
    gpt_tunnel_key = os.getenv("GPT_TUNNEL_API_KEY")
    if gpt_tunnel_key:
        config["gpt_tunnel_api_key"] = gpt_tunnel_key

    analog_source_debug = os.getenv("ANALOG_SOURCE_DEBUG_ENABLED")
    if analog_source_debug is not None:
        config["analog_source_debug_enabled"] = analog_source_debug.strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }

    analog_live_only = os.getenv("ANALOG_SEARCH_LIVE_ONLY")
    if analog_live_only is not None:
        config["analog_search_live_only"] = analog_live_only.strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }

    return config


def save_config(config: Dict[str, Any]) -> None:
    """Сохраняем конфиг на диск без чувствительных значений из окружения."""
    safe_config = config.copy()

    # Список всех секретных ключей - НЕ сохраняем их в файл
    sensitive_keys = (
        "telegram_bot_token",
        "test_bot_token",
        "yandex_geocoder_api_key",
        "telegram_api_id",
        "telegram_api_hash",
        "gpt_tunnel_api_key",
        "telegram_group_id",
        "admin_user_ids",
    )
    
    # Не сохраняем секреты обратно в файл, чтобы не утекли в репозиторий
    for sensitive_key in sensitive_keys:
        if sensitive_key in safe_config:
            safe_config[sensitive_key] = None

    with open(CONFIG_FILE_PATH, "w") as f:
        yaml.dump(safe_config, f, default_flow_style=False, allow_unicode=True)


def update_config(key: str, value: Any) -> Dict[str, Any]:
    config = load_config()
    config[key] = value
    save_config(config)
    return config


CONFIG = load_config()
