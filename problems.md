# External Problems

Проверено: 2026-07-10, локальный запуск проекта, Chrome 149, Python 3.14.

## Torgi.gov.ru

Источник не отвечает из текущего окружения. Прямой `curl` к `torgi.gov.ru` не установил соединение за 30 секунд. Ежедневный smoke с `USE_PROXIES=0` и `USE_PROXIES=1` завершился `TorgiFetchError: no pages fetched: page=1 TimeoutError`.

Все 10 прокси проходят TCP и `api.ipify.org` (10/10 live), но ни один не достигает Torgi (`torgi: 0/10`). Нужен разрешённый маршрут до Torgi: рабочий proxy для этой площадки, allowlist/firewall fix или официальная выгрузка/API. После изменения проверить:

```bash
PROXY_FILE="/path/to/proxies.txt" ./ci-venv/bin/python scripts/check_proxies.py --targets --jobs 1
```

Ожидаемый результат для рабочего источника: `torgi: 10/10` либо подтверждённый процент доступных прокси.

## CIAN

Текущие 10 IP не пригодны для браузерного CIAN-парсинга, хотя сами прокси живые. Отчёт: `reports/proxy_2026-07-10_10-03-04.md`.

- proxy liveness: 10/10;
- CIAN usable route: 0/10, все ответы содержат WAF/captcha (`cian_waf_block`, `подозрительный трафик` или `Вы не робот?`);
- Chrome без proxy и Chrome через forwarder дают тот же блок;
- CIAN map API также не вернул сетевых ответов через proxy.

Нужно заменить пул на разрешённые для CIAN residential/mobile/clean IP либо предоставить разрешённую сессию/доступ. Код намеренно не обходит CAPTCHA. После замены повторить proxy report и live Telegram smoke `/market` + `/evaluate`.

## Что уже защищено кодом

- Нерабочий Torgi больше не считается успешным пустым дневным запуском и не запускает обработку/запись пустых лотов.
- Google Sheets доступ проверен: заголовки `lots_all`, `cian_sale_all`, `cian_rent_all` успешно обновились в текущей таблице.
- CIAN WAF теперь выдаётся пользователю как ошибка источника, а не как «0 аналогов».
- Логирование proxy в новых запусках маскирует credentials и оставляет только `host:port`.

## Осталось выполнить на окружении

- Production deploy пока не выполнен: SSH к `192.168.10.122:22` из текущего окружения завершился timeout. Поэтому наличие server-side secrets, Xvfb и состояние systemd не подтверждены.
- Подменить текущий пул на trial static ISP + sticky mobile и прогнать `scripts/check_proxies.py --targets --jobs 1` отдельно для CIAN и Torgi.
- Применить обновлённые systemd-юниты: `cre-xvfb.service` должен быть active, а `cre-bot.service` — работать с `DISPLAY=:99` и `CIAN_HEADLESS=false`.
- Если новый чистый IP всё ещё получает challenge, один раз пройти CAPTCHA вручную в постоянном Chrome profile через защищённый удалённый дисплей; автоматический обход CAPTCHA не реализуется.

## Новый trial-пул — 2026-07-10

- Все 5 IP живы и геолокируются в России.
- Torgi API работает через 3/5 IP; в `proxies_torgi.txt` оставлены только рабочие маршруты.
- CIAN не работает через 5/5: urllib-check и настоящий windowed Chrome получают WAF/captcha. Для CIAN нужен другой ISP/mobile пул.
- Отчёт target-check: `reports/proxy_2026-07-10_12-05-00.md`.
