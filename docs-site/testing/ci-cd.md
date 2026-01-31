# CI/CD

Руководство по непрерывной интеграции и деплою.

## GitHub Actions

### Базовый workflow

```yaml
# .github/workflows/test.yml
name: Tests

on:
  push:
    branches: [main, develop]
  pull_request:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v4
    
    - name: Set up Python
      uses: actions/setup-python@v5
      with:
        python-version: '3.11'
        cache: 'pip'
    
    - name: Install dependencies
      run: |
        python -m pip install --upgrade pip
        pip install -r requirements.txt
        pip install pytest pytest-asyncio pytest-cov
    
    - name: Run tests
      run: |
        pytest tests/ \
          --ignore=tests/e2e \
          --ignore=tests/test_main_v2_e2e.py \
          -v \
          --cov=bot --cov=core \
          --cov-report=xml
    
    - name: Upload coverage
      uses: codecov/codecov-action@v3
      with:
        file: ./coverage.xml
```

### Полный workflow

```yaml
# .github/workflows/ci.yml
name: CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v4
    
    - name: Set up Python
      uses: actions/setup-python@v5
      with:
        python-version: '3.11'
    
    - name: Install linters
      run: pip install black isort flake8
    
    - name: Check formatting (black)
      run: black --check .
    
    - name: Check imports (isort)
      run: isort --check-only .
    
    - name: Lint (flake8)
      run: flake8 bot/ core/ parser/

  test:
    runs-on: ubuntu-latest
    needs: lint
    
    steps:
    - uses: actions/checkout@v4
    
    - name: Set up Python
      uses: actions/setup-python@v5
      with:
        python-version: '3.11'
        cache: 'pip'
    
    - name: Install dependencies
      run: |
        pip install -r requirements.txt
        pip install pytest pytest-asyncio pytest-cov
    
    - name: Run unit tests
      run: |
        pytest tests/test_*.py \
          --ignore=tests/test_handlers_*.py \
          --ignore=tests/e2e \
          -v
    
    - name: Run handler tests
      run: |
        pytest tests/test_handlers_*.py \
          -v \
          --cov=bot/handlers \
          --cov-fail-under=80
    
    - name: Upload coverage
      uses: codecov/codecov-action@v3

  build:
    runs-on: ubuntu-latest
    needs: test
    
    steps:
    - uses: actions/checkout@v4
    
    - name: Build Docker image
      run: docker build -t cre-bot .
    
    - name: Test Docker image
      run: |
        docker run --rm cre-bot python -c "import bot; print('OK')"
```

### E2E тесты (отдельный workflow)

```yaml
# .github/workflows/e2e.yml
name: E2E Tests

on:
  workflow_dispatch:  # Ручной запуск
  schedule:
    - cron: '0 6 * * 1'  # Каждый понедельник в 6:00

jobs:
  e2e:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v4
    
    - name: Set up Python
      uses: actions/setup-python@v5
      with:
        python-version: '3.11'
    
    - name: Install dependencies
      run: |
        pip install -r requirements.txt
        pip install telethon
    
    - name: Run E2E tests
      env:
        TELEGRAM_API_ID: ${{ secrets.TELEGRAM_API_ID }}
        TELEGRAM_API_HASH: ${{ secrets.TELEGRAM_API_HASH }}
        TELEGRAM_SESSION_STRING: ${{ secrets.TELEGRAM_SESSION_STRING }}
      run: |
        pytest tests/e2e/ -v -m e2e
```

## Secrets

Настройте в GitHub → Settings → Secrets:

| Secret | Описание |
|--------|----------|
| `TELEGRAM_BOT_TOKEN` | Production токен бота |
| `TELEGRAM_API_ID` | Telegram API ID |
| `TELEGRAM_API_HASH` | Telegram API Hash |
| `TELEGRAM_SESSION_STRING` | Session для E2E |
| `YANDEX_GEOCODER_API_KEY` | Yandex API ключ |
| `CODECOV_TOKEN` | Токен Codecov |

## Deploy workflow

```yaml
# .github/workflows/deploy.yml
name: Deploy

on:
  push:
    tags:
      - 'v*'

jobs:
  deploy:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v4
    
    - name: Build and push Docker image
      run: |
        docker build -t ghcr.io/${{ github.repository }}:${{ github.ref_name }} .
        echo ${{ secrets.GITHUB_TOKEN }} | docker login ghcr.io -u ${{ github.actor }} --password-stdin
        docker push ghcr.io/${{ github.repository }}:${{ github.ref_name }}
    
    - name: Deploy to server
      uses: appleboy/ssh-action@master
      with:
        host: ${{ secrets.SERVER_HOST }}
        username: ${{ secrets.SERVER_USER }}
        key: ${{ secrets.SERVER_SSH_KEY }}
        script: |
          cd /app/commercial_real_estate_analysis
          docker pull ghcr.io/${{ github.repository }}:${{ github.ref_name }}
          docker-compose up -d
```

## Pre-commit hooks

### Установка

```bash
pip install pre-commit
pre-commit install
```

### .pre-commit-config.yaml

```yaml
repos:
  - repo: https://github.com/psf/black
    rev: 23.9.1
    hooks:
      - id: black
        language_version: python3.11

  - repo: https://github.com/pycqa/isort
    rev: 5.12.0
    hooks:
      - id: isort
        args: ["--profile", "black"]

  - repo: https://github.com/pycqa/flake8
    rev: 6.1.0
    hooks:
      - id: flake8
        args: ["--max-line-length", "100"]

  - repo: local
    hooks:
      - id: pytest
        name: pytest
        entry: pytest tests/ --ignore=tests/e2e -x -q
        language: system
        pass_filenames: false
        always_run: true
```

## Локальный CI

### Makefile

```makefile
.PHONY: lint test coverage e2e

lint:
	black --check .
	isort --check-only .
	flake8 bot/ core/ parser/

test:
	pytest tests/ --ignore=tests/e2e -v

coverage:
	pytest tests/test_handlers_*.py \
		--cov=bot/handlers \
		--cov-report=html
	open htmlcov/index.html

e2e:
	pytest tests/e2e/ -v -m e2e

ci: lint test
	@echo "CI passed!"
```

### Использование

```bash
make lint     # Проверка стиля
make test     # Запуск тестов
make coverage # Отчёт покрытия
make ci       # Полный CI локально
```

## Badges

```markdown
# README.md

[![Tests](https://github.com/user/repo/actions/workflows/test.yml/badge.svg)](https://github.com/user/repo/actions)
[![codecov](https://codecov.io/gh/user/repo/branch/main/graph/badge.svg)](https://codecov.io/gh/user/repo)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
```

## Рекомендации

### Что запускать на каждый PR

- ✅ Lint (black, isort, flake8)
- ✅ Unit тесты
- ✅ Handler тесты
- ✅ Coverage check (≥80%)
- ✅ Docker build

### Что запускать по расписанию

- 📅 E2E тесты (раз в неделю)
- 📅 Security scan (раз в неделю)
- 📅 Dependency updates (dependabot)

### Что запускать при релизе

- 🚀 Full test suite
- 🚀 Docker build & push
- 🚀 Deploy to staging
- 🚀 Smoke tests
- 🚀 Deploy to production
