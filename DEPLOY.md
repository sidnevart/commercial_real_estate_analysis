# Деплой Commercial Real Estate Bot

Production работает в Docker Compose. Канонический путь приложения:
`/home/n8n/bots/commercial_real_estate_analysis`. Старые инструкции для
`/opt`, systemd и Xvfb больше не являются production-путём.

## Перед первым деплоем

На сервере должны существовать и быть непустыми:

- `.env` с `TELEGRAM_BOT_TOKEN`, `YANDEX_GEOCODER_API_KEY` и
  `GPT_TUNNEL_API_KEY`;
- `google-auth/sa_gsheet.json`;
- `cian_sale_all.csv` и `cian_rent_all.csv`, соответствующие SHA-256 из
  `historical_cian_snapshots.json`.

Архивные CSV — только исторический ориентир от 27.07.2025. Они не считаются
активными объявлениями, не публикуют ссылки и не записываются обратно в листы
актуальных офферов.

## Ручной деплой

Нужен SSH-ключ с доступом к Docker-хосту:

```bash
export DEPLOY_HOST="production-host"
export DEPLOY_USER="production-user"
export DEPLOY_SSH_PORT="22"
export DEPLOY_SSH_KEY="$HOME/.ssh/production_key"
export APP_DIR="/home/n8n/bots/commercial_real_estate_analysis"
bash scripts/deploy.sh
```

Совместимый entrypoint `deploy/deploy_local.sh` делегирует в тот же скрипт и
принимает старые имена `SSH_HOST`, `SSH_USER`, `SSH_PORT`, `DEPLOY_PATH`.

## Обязательные ворота

`scripts/deploy.sh` останавливается до замены production-контейнера, если не
выполнено хотя бы одно условие:

1. полный локальный non-E2E pytest не зелёный;
2. exact-address прогон после удаления только `data/offers_cache.db` не дал ни
   одного live-derived CIAN аналога;
3. runtime secrets, Google credentials или архивные CSV отсутствуют;
4. SHA-256 архивных CSV не совпадает с manifest;
5. на сервере меньше 4 GiB свободного места;
6. новый Docker image не проходит healthcheck, runtime check, ограниченный
   Chrome/CIAN probe или серверный exact-address прогон.

Новый image собирается и проверяется до `docker compose up`. Команда обновляет
только сервис `bot`; несвязанные контейнеры не останавливаются. При нездоровом
новом контейнере скрипт пытается вернуть предыдущий image и завершает deploy с
ошибкой.

## Сохраняемое состояние

Синхронизация кода не удаляет и не перезаписывает:

- `.env`, `google-auth/`, proxy-файлы;
- `data/*.db`, включая `offers_cache.db`, `deduplication.db` и
  `cian_streets.db`;
- `data/daily_counter.json`;
- `bot_data/` с подписчиками, геокэшами и Telegram sessions;
- `cian_sale_all.csv`, `cian_rent_all.csv`;
- `logs/`.

`bot_data`, `data`, логи, credentials и архивные CSV подключаются в контейнер
через bind mounts. Для CSV запрещено автоматическое создание отсутствующего
host-path.

## После деплоя

Выполнить реальные Telegram flows `/market` и `/evaluate`. Пока в логах есть
прогресс парсинга, ждать до 15 минут и не останавливать сервис. Проверять:

```bash
cd /home/n8n/bots/commercial_real_estate_analysis
docker compose ps
docker compose logs -f --since=15m bot
```

В логах не должно быть restart loop, live timeout без классификации, выхода за
радиус, снятых CIAN-офферов или повторяющихся ссылок. Если live CIAN возвращает
классифицированный block/timeout/startup error, ответ может использовать только
явно маркированный исторический ориентир.

## GitHub Actions

Workflow `.github/workflows/deploy.yml` запускается вручную. Он атомарно
устанавливает `.env` и Google credentials, после чего вызывает тот же
`scripts/deploy.sh`. Cutover нельзя отменить параллельным запуском workflow.
