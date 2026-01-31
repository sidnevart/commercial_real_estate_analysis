---
layout: home

hero:
  name: Commercial Real Estate
  text: Analysis Platform
  tagline: Платформа для анализа коммерческой недвижимости с Telegram-ботом
  image:
    src: /hero-image.svg
    alt: Commercial Real Estate Analysis
  actions:
    - theme: brand
      text: Быстрый старт
      link: /guides/getting-started
    - theme: alt
      text: Архитектура
      link: /architecture/overview
    - theme: alt
      text: Тестирование
      link: /testing/overview

features:
  - icon: 🤖
    title: Telegram Bot
    details: Полнофункциональный бот для анализа рынка и оценки лотов коммерческой недвижимости
    link: /architecture/bot
  - icon: 📊
    title: Анализ рынка
    details: Автоматический сбор данных с CIAN и торговых площадок, расчёт метрик доходности
    link: /api/market-analysis
  - icon: 🔍
    title: Оценка лотов
    details: Оценка инвестиционной привлекательности объектов по KPI с рекомендациями
    link: /api/lot-evaluation
  - icon: ⚙️
    title: Админ-панель
    details: Управление настройками, парсером и feature flags через бота
    link: /api/admin
  - icon: 🧪
    title: Тестирование
    details: 98 тестов с покрытием 84% для handlers, pytest fixtures, моки
    link: /testing/overview
  - icon: 🚀
    title: Docker Deploy
    details: Простой деплой на VPS через Docker с автоматической настройкой
    link: /guides/deployment
---

## Основные возможности

### Бот-команды

| Команда | Описание |
|---------|----------|
| `/start` | Приветствие и информация о боте |
| `/market` | Анализ рынка по адресу |
| `/evaluate` | Оценка инвестиционного лота |
| `/admin` | Панель администратора |
| `/cancel` | Отмена текущей операции |

### Технологии

- **Backend:** Python 3.10+, aiogram 3.x
- **Parsing:** Selenium, undetected-chromedriver
- **Database:** SQLite (deduplication)
- **API:** Yandex Geocoder, Google Sheets
- **Deploy:** Docker, docker-compose
- **Testing:** pytest, pytest-asyncio, pytest-cov
