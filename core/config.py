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
    "daily_check_enabled": True,
    "gpt_analysis_enabled": True,
    "advantage_price_threshold": -30,
    "market_yield_threshold": 10,
    # ВАЖНО: не храним реальные токены в коде/репозитории
    # Значение будет подхватываться из переменных окружения или config.yaml
    "telegram_bot_token": None,
    "telegram_notifications_enabled": True,
    "market_deviation_threshold": -15,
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
    telegram_token = os.getenv("TELEGRAM_BOT_TOKEN")
    if telegram_token:
        config["telegram_bot_token"] = telegram_token

    yandex_api_key = os.getenv("YANDEX_GEOCODER_API_KEY")
    if yandex_api_key:
        config["yandex_geocoder_api_key"] = yandex_api_key

    return config


def save_config(config: Dict[str, Any]) -> None:
    """Сохраняем конфиг на диск без чувствительных значений из окружения."""
    safe_config = config.copy()

    # Не сохраняем токены обратно в файл, чтобы не утекли в репозиторий
    for sensitive_key in ("telegram_bot_token", "yandex_geocoder_api_key"):
        if sensitive_key in safe_config and os.getenv(sensitive_key.upper()):
            safe_config[sensitive_key] = None

    with open(CONFIG_FILE_PATH, "w") as f:
        yaml.dump(safe_config, f, default_flow_style=False, allow_unicode=True)


def update_config(key: str, value: Any) -> Dict[str, Any]:
    config = load_config()
    config[key] = value
    save_config(config)
    return config


CONFIG = load_config()