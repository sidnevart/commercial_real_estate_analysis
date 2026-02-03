#!/usr/bin/env python3
"""
Скрипт для тестирования прокси и доступности torgi.gov.ru
"""
import asyncio
import aiohttp
import sys
from pathlib import Path

# Добавляем корень проекта
sys.path.insert(0, str(Path(__file__).parent))


async def test_single_proxy(proxy_line: str) -> dict:
    """Тестирует один прокси"""
    parts = proxy_line.strip().split(':')
    if len(parts) != 4:
        return {"proxy": proxy_line, "status": "invalid_format"}
    
    ip, port, user, pwd = parts
    proxy_url = f"http://{user}:{pwd}@{ip}:{port}"
    
    result = {
        "proxy": f"{ip}:{port}",
        "httpbin": None,
        "torgi": None,
    }
    
    timeout = aiohttp.ClientTimeout(total=15, connect=10)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    
    async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
        # Тест 1: httpbin
        try:
            async with session.get("https://httpbin.org/ip", proxy=proxy_url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    result["httpbin"] = f"OK (IP: {data.get('origin', 'unknown')})"
                else:
                    result["httpbin"] = f"HTTP {resp.status}"
        except asyncio.TimeoutError:
            result["httpbin"] = "TIMEOUT"
        except Exception as e:
            result["httpbin"] = f"ERROR: {type(e).__name__}"
        
        # Тест 2: torgi.gov.ru
        try:
            url = "https://torgi.gov.ru/new/api/public/lotcards/search?page=0&size=1"
            async with session.get(url, proxy=proxy_url, ssl=False) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    total = data.get("totalElements", 0)
                    result["torgi"] = f"OK ({total} lots)"
                else:
                    result["torgi"] = f"HTTP {resp.status}"
        except asyncio.TimeoutError:
            result["torgi"] = "TIMEOUT"
        except Exception as e:
            result["torgi"] = f"ERROR: {type(e).__name__}"
    
    return result


async def test_direct_connection() -> dict:
    """Тестирует прямое соединение без прокси"""
    result = {"proxy": "DIRECT", "httpbin": None, "torgi": None}
    
    timeout = aiohttp.ClientTimeout(total=15, connect=10)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    
    async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
        # Тест httpbin
        try:
            async with session.get("https://httpbin.org/ip") as resp:
                if resp.status == 200:
                    data = await resp.json()
                    result["httpbin"] = f"OK (IP: {data.get('origin', 'unknown')})"
                else:
                    result["httpbin"] = f"HTTP {resp.status}"
        except asyncio.TimeoutError:
            result["httpbin"] = "TIMEOUT"
        except Exception as e:
            result["httpbin"] = f"ERROR: {type(e).__name__}"
        
        # Тест torgi.gov.ru
        try:
            url = "https://torgi.gov.ru/new/api/public/lotcards/search?page=0&size=1"
            async with session.get(url, ssl=False) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    total = data.get("totalElements", 0)
                    result["torgi"] = f"OK ({total} lots)"
                else:
                    result["torgi"] = f"HTTP {resp.status}"
        except asyncio.TimeoutError:
            result["torgi"] = "TIMEOUT"
        except Exception as e:
            result["torgi"] = f"ERROR: {type(e).__name__}"
    
    return result


async def main():
    print("=" * 60)
    print("🔍 ТЕСТ ПРОКСИ И ДОСТУПНОСТИ torgi.gov.ru")
    print("=" * 60)
    
    # Тест прямого соединения
    print("\n📡 Тест прямого соединения (без прокси)...")
    direct = await test_direct_connection()
    print(f"  httpbin: {direct['httpbin']}")
    print(f"  torgi:   {direct['torgi']}")
    
    # Загрузка прокси
    proxy_file = Path(__file__).parent / "proxies.txt"
    if not proxy_file.exists():
        print("\n❌ Файл proxies.txt не найден!")
        return
    
    with open(proxy_file) as f:
        proxies = [line.strip() for line in f if line.strip() and not line.startswith('#')]
    
    print(f"\n📋 Найдено {len(proxies)} прокси в файле")
    print("\n🔄 Тестирование прокси...")
    
    working_proxies = []
    
    for i, proxy_line in enumerate(proxies, 1):
        print(f"\n[{i}/{len(proxies)}] Тест прокси...")
        result = await test_single_proxy(proxy_line)
        
        httpbin_ok = result["httpbin"] and result["httpbin"].startswith("OK")
        torgi_ok = result["torgi"] and result["torgi"].startswith("OK")
        
        status = "✅" if httpbin_ok and torgi_ok else ("⚠️" if httpbin_ok or torgi_ok else "❌")
        print(f"  {status} {result['proxy']}")
        print(f"     httpbin: {result['httpbin']}")
        print(f"     torgi:   {result['torgi']}")
        
        if torgi_ok:
            working_proxies.append(result["proxy"])
    
    print("\n" + "=" * 60)
    print("📊 ИТОГИ")
    print("=" * 60)
    print(f"Всего прокси: {len(proxies)}")
    print(f"Рабочих (torgi.gov.ru): {len(working_proxies)}")
    
    if working_proxies:
        print("\n✅ Рабочие прокси для torgi.gov.ru:")
        for p in working_proxies:
            print(f"   • {p}")
    else:
        print("\n❌ Нет рабочих прокси для torgi.gov.ru!")
        print("   Возможные причины:")
        print("   1. Прокси устарели/недоступны")
        print("   2. torgi.gov.ru блокирует эти IP")
        print("   3. Требуется российский IP")


if __name__ == "__main__":
    asyncio.run(main())
