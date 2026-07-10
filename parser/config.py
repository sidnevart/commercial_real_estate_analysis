import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

GSHEET_ID = "1muzPL0qEBhLuxwP6FyqNxOMP7c6HywmjSHILbiKN_jA"
GSHEET_CREDS_PATH = Path(os.getenv("GSHEET_CREDS_PATH", "google-auth/sa_gsheet.json"))

PROXY_FILE = Path(os.getenv("PROXY_FILE", "proxies.txt"))
CIAN_PROXY_FILE = Path(os.getenv("CIAN_PROXY_FILE", str(PROXY_FILE)))
TORGI_PROXY_FILE = Path(os.getenv("TORGI_PROXY_FILE", str(PROXY_FILE)))

PAGELOAD_TIMEOUT = int(os.getenv("PAGELOAD_TIMEOUT", 120))

# Глобальный переключатель прокси: USE_PROXIES=0 отключает прокси везде
# (ChromeSingleton + torgi_async). По умолчанию включено — куплены proxy-market.
USE_PROXIES = os.getenv("USE_PROXIES", "1").lower() in ("1", "true", "yes", "on")


CONFIG = {
    "area_search_radius": 2,
    "debug_search_radius": 2,

    "lot_save_interval": 5,
    "browser_refresh_interval": 20,

    "cian": {
        "use_proxies": USE_PROXIES,
        "proxy_file": str(CIAN_PROXY_FILE),
        "rotate_proxies": USE_PROXIES,
        "stealth_mode": True,
        "max_retries": 5,
        "cooldown_after_block": 45,
        "session_limit": 15,
        "save_cookies": True,
        "debug_save_html": True,
        "requests_interval": [5, 12]
    },
    "torgi": {
        "proxy_file": str(TORGI_PROXY_FILE),
    },
}
