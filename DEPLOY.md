# Изолированный production deploy

Production-контур этого репозитория не использует и не исследует уже существующие
проекты на сервере. Единственная область владения — namespace
`sidnevart-cre-prod`:

- runtime: `~/.local/share/sidnevart-cre-prod`;
- secrets: `~/.config/sidnevart-cre-prod`;
- Docker Compose project: `sidnevart-cre-prod`;
- image: `ghcr.io/sidnevart/commercial_real_estate_analysis@sha256:<digest>`.

Gateway проверяет sentinel namespace и отказывается принимать каталоги, shell-команды
или произвольные images. Разрешены только `deploy sha256:<digest>`, `rollback` и
`status`. Production compose не публикует порты, не монтирует Docker socket и содержит
только сервис `bot`.

## Подготовка один раз

Используйте отдельного Linux-пользователя, если он доступен. Если это невозможно,
используйте отдельный SSH key с forced command. От deployment account:

```bash
bash deploy/bootstrap_isolated_namespace.sh
```

Bootstrap создаёт только фиксированный namespace и завершается ошибкой, если каталог
уже существует без правильного sentinel. Затем вручную установите с mode `600`:

```text
~/.config/sidnevart-cre-prod/runtime.env
~/.config/sidnevart-cre-prod/google-auth/sa_gsheet.json
```

В `runtime.env` нужны новые, ротированные значения из `.env.example`, включая bot,
admin/group, Google Sheet и parser flags. Старые значения, обнаруженные в публичной
Git-истории, использовать нельзя. Для private GHCR package заранее выполните
`docker login ghcr.io` под deployment account с read-only package token.

Добавьте отдельный public key в `authorized_keys` с forced-command строкой, которую
печатает bootstrap. Не выдавайте этому ключу обычный shell.

## GitHub environment

Создайте environment `production` и задайте:

- `SSH_HOST`, `SSH_PORT`, `SSH_USER` — restricted gateway endpoint;
- `SSH_PRIVATE_KEY_B64` — private half отдельного forced-command key;
- `SSH_HOST_KEY` — заранее проверенная строка known_hosts, без `ssh-keyscan` в CI.

После merge в `main` workflow выполняет non-live pytest и tracked-secret scan, собирает
image, публикует его в GHCR, а затем передаёт gateway только digest. Исходники, `.env`,
Google credentials, proxy-файлы и Telegram sessions в build context не попадают.

## Обязательные ворота до первого deploy

До bootstrap/cutover должны быть зелёными:

1. полный локальный non-E2E pytest;
2. exact-address CIAN regressions на чистом `data/offers_cache.db`;
3. Telegram `getMe` identity и Google Sheet smoke;
4. bounded утренний parser smoke без persistence/notifications;
5. проверка ротированных secrets в новом runtime.

После deploy выполните реальные `/market` и `/evaluate` flows и наблюдайте только логи
контейнера проекта `sidnevart-cre-prod` до 15 минут, пока есть прогресс. Не запускайте
`docker compose down`, не перечисляйте и не меняйте чужие compose projects.

## Ручной вызов того же gateway

```bash
export DEPLOY_GATEWAY_HOST=production-host
export DEPLOY_GATEWAY_USER=isolated-deploy-user
export DEPLOY_GATEWAY_PORT=22
export DEPLOY_SSH_KEY="$HOME/.ssh/sidnevart-cre-prod"
bash scripts/deploy.sh sha256:<64-lowercase-hex-chars>
```

Rollback и status выполняются через restricted key командами `rollback` и `status`;
они не принимают paths или имена чужих сервисов.
