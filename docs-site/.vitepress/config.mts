import { defineConfig } from 'vitepress'
import { withMermaid } from 'vitepress-plugin-mermaid'

export default withMermaid(defineConfig({
  title: 'Commercial Real Estate Analysis',
  description: 'Платформа анализа коммерческой недвижимости',
  
  lang: 'ru-RU',
  
  head: [
    ['link', { rel: 'icon', href: '/favicon.ico' }]
  ],

  themeConfig: {
    logo: '/logo.svg',
    
    nav: [
      { text: 'Главная', link: '/' },
      { text: 'Гайды', link: '/guides/getting-started' },
      { text: 'Архитектура', link: '/architecture/overview' },
      { text: 'API', link: '/api/handlers' },
      { text: 'Тестирование', link: '/testing/overview' }
    ],

    sidebar: {
      '/guides/': [
        {
          text: 'Начало работы',
          items: [
            { text: 'Быстрый старт', link: '/guides/getting-started' },
            { text: 'Запуск проекта', link: '/guides/running' },
            { text: 'Установка', link: '/guides/installation' },
            { text: 'Конфигурация', link: '/guides/configuration' },
            { text: 'Деплой', link: '/guides/deployment' }
          ]
        },
        {
          text: 'Разработка',
          items: [
            { text: 'Структура проекта', link: '/guides/project-structure' },
            { text: 'Добавление хэндлера', link: '/guides/adding-handler' },
            { text: 'Feature Flags', link: '/guides/feature-flags' },
            { text: 'Code Style', link: '/guides/code-style' }
          ]
        }
      ],
      
      '/architecture/': [
        {
          text: 'Архитектура',
          items: [
            { text: 'Обзор системы', link: '/architecture/overview' },
            { text: 'Telegram бот', link: '/architecture/bot' },
            { text: 'Парсер данных', link: '/architecture/parser' },
            { text: 'Бизнес-логика', link: '/architecture/core' },
            { text: 'База данных', link: '/architecture/database' }
          ]
        },
        {
          text: 'Диаграммы',
          items: [
            { text: 'Компоненты', link: '/architecture/diagrams/components' },
            { text: 'FSM States', link: '/architecture/diagrams/fsm' },
            { text: 'Data Flow', link: '/architecture/diagrams/dataflow' }
          ]
        }
      ],
      
      '/api/': [
        {
          text: 'Bot Handlers',
          items: [
            { text: 'Обзор', link: '/api/handlers' },
            { text: 'Market Analysis', link: '/api/market-analysis' },
            { text: 'Lot Evaluation', link: '/api/lot-evaluation' },
            { text: 'Admin Panel', link: '/api/admin' }
          ]
        },
        {
          text: 'Core',
          items: [
            { text: 'Config', link: '/api/config' },
            { text: 'Feature Flags', link: '/api/feature-flags' },
            { text: 'Geocoder', link: '/api/geocoder' },
            { text: 'Market Analyzer', link: '/api/market-analyzer' },
            { text: 'Lot Evaluator', link: '/api/lot-evaluator' }
          ]
        }
      ],
      
      '/testing/': [
        {
          text: 'Тестирование',
          items: [
            { text: 'Обзор', link: '/testing/overview' },
            { text: 'Unit тесты', link: '/testing/unit-tests' },
            { text: 'Handler тесты', link: '/testing/handler-tests' },
            { text: 'E2E тесты', link: '/testing/e2e-tests' },
            { text: 'Покрытие кода', link: '/testing/coverage' }
          ]
        },
        {
          text: 'Инфраструктура',
          items: [
            { text: 'Pytest фикстуры', link: '/testing/fixtures' },
            { text: 'Моки и стабы', link: '/testing/mocks' },
            { text: 'CI/CD', link: '/testing/ci-cd' }
          ]
        }
      ]
    },

    socialLinks: [
      { icon: 'github', link: 'https://github.com/yourusername/commercial_real_estate' }
    ],
    
    search: {
      provider: 'local'
    },
    
    footer: {
      message: 'Commercial Real Estate Analysis Platform',
      copyright: 'Copyright © 2025'
    },
    
    outline: {
      level: [2, 3],
      label: 'На этой странице'
    },
    
    lastUpdated: {
      text: 'Обновлено',
      formatOptions: {
        dateStyle: 'short',
        timeStyle: 'short'
      }
    }
  },
  
  markdown: {
    lineNumbers: true
  },
  
  mermaid: {
    // Mermaid configuration
    theme: 'default'
  },
  
  mermaidPlugin: {
    class: 'mermaid'
  }
}))
