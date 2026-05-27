# Задание 3. API Gateway для DSP-интеграции

## Маршрутизация запросов

Gateway различает два типа трафика с разными требованиями:

```
Входящий трафик
       │
       ├── POST /v1/bid          ──► Ad Server (hot path, timeout 75ms)
       │   (bid requests от DSP)
       │
       └── POST /v1/win          ──► Stats Service (async, win notice)
           GET  /v1/status       ──► Health endpoint
           POST /v1/nurl         ──► Stats Service (impression tracking)
```

Bid requests маршрутизируются с жёстким таймаутом 75 ms — оставляем 5 ms на накладные расходы Gateway из бюджета 80 ms. Win notice и tracking — некритичные пути, таймаут 500 ms.

## Аутентификация

Каждый DSP-партнёр получает уникальный API-ключ при onboarding. Gateway проверяет ключ до передачи запроса в Ad Server — невалидный ключ возвращает 401 немедленно, не нагружая внутренние сервисы.

```
Входящий запрос
    │
    ▼
Проверка заголовка x-adscale-key
    │
    ├── Ключ не найден → 401 Unauthorized (немедленно)
    │
    ├── Ключ найден, партнёр активен
    │       │
    │       ▼
    │   Обогащение запроса: добавить partner_id в заголовок
    │   (Ad Server знает кто прислал запрос без повторной проверки)
    │       │
    │       ▼
    │   Передача в Ad Server
    │
    └── Ключ найден, партнёр заблокирован → 403 Forbidden
```

Ключи хранятся в Redis на стороне Gateway — проверка занимает ≤1 ms и не требует обращения к основной БД.

## Rate Limiting

Два уровня защиты:

**По партнёру** — каждый DSP получает лимит согласно SLA-договору:
```
partner:{partner_id}:rps → sliding window counter, TTL 1s

Алгоритм: Token Bucket
- DSP A (основной партнёр): 15 000 req/s
- DSP B (новый партнёр):    5 000 req/s
- Превышение → 429 Too Many Requests
```

**Глобальный** — защита от перегрузки всей системы:
```
global:rps → 20 000 req/s (с запасом над 18 000 RPS)
Превышение → 503 Service Unavailable
```

Почему два уровня: партнёрский лимит защищает от одного агрессивного клиента, глобальный — от совокупной перегрузки при нескольких партнёрах одновременно.

## Circuit Breaker

Gateway реализует circuit breaker перед Ad Server — это защита от каскадного сбоя:

```
Состояния:

CLOSED (штатная работа)
  │  Считаем ошибки в скользящем окне 10 секунд
  │  Если error rate > 50% или P95 latency > 70ms
  ▼
OPEN (размыкание)
  │  Все запросы возвращают 503 немедленно
  │  DSP получает быстрый отказ, не ждёт таймаута
  │  Через 30 секунд → HALF-OPEN
  ▼
HALF-OPEN (проверка)
  │  Пропускаем 5% запросов как пробные
  │  Если пробные успешны → CLOSED
  │  Если пробные падают → OPEN снова
  ▼
CLOSED
```

## Мониторинг времени отклика

Gateway экспортирует метрики в Prometheus на каждый запрос:

```
# Латентность по партнёру и эндпоинту
http_request_duration_ms{partner_id, endpoint, status_code}

# Счётчики для circuit breaker
http_requests_total{partner_id, result}  # result: success/error/timeout/circuit_open

# Rate limiting
rate_limit_hits_total{partner_id, limit_type}  # limit_type: partner/global
```

Grafana алерты:
- P95 latency > 70 ms → Warning (риск нарушения SLA)
- P95 latency > 80 ms → Critical (нарушение SLA, штраф)
- Circuit breaker OPEN > 60s → Critical (немедленное расследование)
- Error rate > 1% → Warning
