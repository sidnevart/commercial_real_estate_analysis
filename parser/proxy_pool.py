

import os
import random
import logging
from pathlib import Path
from typing import List

log = logging.getLogger(__name__)
used_proxies = set()  

def get():
    global used_proxies
    
    proxy_file = Path(os.path.dirname(os.path.dirname(__file__))) / "proxies.txt"
    
    if not proxy_file.exists() or proxy_file.stat().st_size == 0:
        log.warning(f"Файл прокси {proxy_file} не существует или пуст")
        return None
        
    with open(proxy_file, 'r') as f:
        proxies = [line.strip() for line in f if line.strip() and not line.startswith('//') and not line.startswith('#')]
    
    if not proxies:
        log.warning("Нет доступных прокси")
        return None
    
    available_proxies = [p for p in proxies if p not in used_proxies]
    
    if not available_proxies:
        used_proxies.clear()
        available_proxies = proxies
    
    proxy = random.choice(available_proxies)
    used_proxies.add(proxy)
    
    if len(proxy.split(':')) == 2:  
        return proxy
    elif len(proxy.split(':')) == 4: 
        ip, port, username, password = proxy.split(':')
        formatted = f"http://{username}:{password}@{ip}:{port}"
        return formatted
    else:
        log.warning(f"Неправильный формат прокси: {proxy}")
        return None

def drop(proxy):
    if proxy in used_proxies:
        used_proxies.remove(proxy)


def get_working_proxy_count() -> int:
    global _proxies
    return len(_proxies)

def test_proxy_connectivity(max_test: int = 3) -> List[str]:
    working_proxies = []
    tested = 0
    
    while tested < max_test:
        proxy = get()
        if not proxy:
            break
            
        working_proxies.append(proxy)
        tested += 1
    
    return working_proxies