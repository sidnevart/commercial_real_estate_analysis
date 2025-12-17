import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

GSHEET_ID = "1muzPL0qEBhLuxwP6FyqNxOMP7c6HywmjSHILbiKN_jA"
GSHEET_CREDS_PATH = Path(os.getenv("GSHEET_CREDS_PATH", "google-auth/sa_gsheet.json"))

PROXY_FILE = Path(os.getenv("PROXY_FILE", "proxies.txt"))

PAGELOAD_TIMEOUT = int(os.getenv("PAGELOAD_TIMEOUT", 120))


CONFIG = {
    "area_search_radius": 2,
    "debug_search_radius": 2,
    
    "lot_save_interval": 5,          
    "browser_refresh_interval": 20, 
    
    "cian": {
        "use_proxies": False,              
        "rotate_proxies": False,           
        "stealth_mode": True,              
        "max_retries": 5,                  
        "cooldown_after_block": 45,        
        "session_limit": 15,               
        "save_cookies": True,              
        "debug_save_html": True,           
        "requests_interval": [5, 12]       
    }
}