# Production deployment

Актуальная безопасная инструкция находится в [DEPLOY.md](DEPLOY.md).

Старый root/systemd/tar/rsync процесс удалён намеренно: он мог попасть в каталог
существующего чужого проекта. Используйте только immutable GHCR digest и restricted
gateway namespace `sidnevart-cre-prod`.
