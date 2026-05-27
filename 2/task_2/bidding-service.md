Когда говорим про:
AS-IS архитектуру и диаграммы → Auction Engine
Проектирование нового выделенного сервиса → Bidding Service

## 1. Границы сервиса ставок

Bidding Service отвечает за получение списка кандидатов и возвращение победителя с ценой.

**Входит в Bidding Service:**
- Приём bid request от Ad Server
- Применение бизнес-правил взвешивания
- Расчёт итоговой ставки
- Возврат победителя и цены

**Не входит (чужая ответственность):**
- Подбор кандидатов — это Ad Server
- Формирование HTML/JS баннера — это Delivery Service
- Списание средств — это Financial Service
- Запись события показа — это Stats Service

## 2. API сервиса ставок

Протокол — **gRPC**, потому что:
- Бинарная сериализация (Protocol Buffers) быстрее JSON на 3–5x
- HTTP/2 мультиплексирование — меньше накладных расходов на соединение
- Строгая типизация контракта — меньше ошибок интеграции
- Модель unary RPC (запрос-ответ)

```protobuf
syntax = "proto3";

package bidding.v1;

service BiddingService {
  // Основной метод: принять кандидатов, вернуть победителя
  rpc SelectWinner (BidRequest) returns (BidResponse);

  // Healthcheck для circuit breaker на стороне Ad Server
  rpc Health (HealthRequest) returns (HealthResponse);
}

// ─── Запрос ───────────────────────────────────────────

message BidRequest {
  string  request_id      = 1; // уникальный ID аукциона, для трассировки
  string  user_id         = 2; // ID пользователя
  string  placement_id    = 3; // ID рекламного места
  Context context         = 4; // контекст показа
  repeated Candidate candidates = 5; // список кандидатов от Ad Server
  int64   deadline_ms     = 6; // timestamp дедлайна — когда ответ уже не нужен
}

message Context {
  string  site_url        = 1;
  string  user_country    = 2;
  string  device_type     = 3; // mobile / desktop / tablet
  float   floor_price     = 4; // минимальная цена из DSP bid request
}

message Candidate {
  string  ad_id           = 1;
  string  campaign_id     = 2;
  string  advertiser_id   = 3;
  float   bid_price       = 4; // максимальная ставка рекламодателя
  float   targeting_score = 5; // score релевантности от Ad Server
  int32   frequency_count = 6; // сколько раз показан этому пользователю
}

// ─── Ответ ────────────────────────────────────────────

message BidResponse {
  string  request_id      = 1; // echo запроса для корреляции
  Result  result          = 2;
  Winner  winner          = 3; // заполнен только если result = WIN
  int64   processing_ms   = 4; // время обработки для мониторинга
}

enum Result {
  NO_BID  = 0; // нет подходящих кандидатов
  WIN     = 1; // победитель найден
  TIMEOUT = 2; // не уложились в deadline_ms
}

message Winner {
  string  ad_id           = 1;
  string  campaign_id     = 2;
  string  advertiser_id   = 3;
  float   clearing_price  = 4; // цена списания (second-price)
  float   bid_price       = 5; // исходная ставка победителя
}

// ─── Health ───────────────────────────────────────────

message HealthRequest {}

message HealthResponse {
  enum Status {
    OK       = 0;
    DEGRADED = 1; // работает, но Redis недоступен — fallback на PostgreSQL
    DOWN     = 2;
  }
  Status status  = 1;
  string message = 2;
}
```

**Важные детали контракта:**

`deadline_ms` — Bidding Service должен знать, когда ответ уже бессмысленен: если Ad Server ждёт ответа максимум 60 ms, а Bidding Service обрабатывает 70 ms — лучше вернуть `TIMEOUT`

`clearing_price` отличается от `bid_price` — это second-price auction: победитель платит не свою ставку, а ставку второго места плюс минимальный инкремент.


## 3. Зависимости от других сервисов

```
Ad Server
    │
    │ gRPC (sync, в hot path)
    ▼
Bidding Service
    │
    ├──► Redis Cluster       (sync, ≤1ms)
    │    кэш: campaign rules, frequency caps, floor prices
    │
    ├──► PostgreSQL          (sync, только cache miss)
    │    source of truth для правил кампаний
    │
    └──► Kafka               (async, после выбора победителя)
         topic: bids
         консьюмер: Financial Service, Analytics Service
```

**Принцип:** в hot path только Redis. PostgreSQL — только если Redis не ответил (cache miss). Это означает, что при деградации Redis latency вырастет, но сервис не упадёт — это и есть требование "bidding service без сбоев".

**Чего Bidding Service не вызывает:**
- Financial Service — списание асинхронно через Kafka после возврата ответа
- Stats Service — запись события не блокирует аукцион
- Delivery Service — он получает результат от Ad Server, не от Bidding Service напрямую

---

## 4. Модель данных

Две части: **что хранится в PostgreSQL** (source of truth) и **что кэшируется в Redis** (hot read).

### PostgreSQL — схема

```sql
-- Правила кампании: основа для взвешивания ставок
CREATE TABLE campaign_bid_rules (
    campaign_id         UUID        PRIMARY KEY,
    advertiser_id       UUID        NOT NULL,
    max_bid_price       NUMERIC(10,4) NOT NULL,   -- максимальная ставка
    floor_price         NUMERIC(10,4) NOT NULL,   -- минимум для участия
    daily_budget        NUMERIC(12,4) NOT NULL,
    daily_spent         NUMERIC(12,4) NOT NULL DEFAULT 0,
    frequency_cap       INT         NOT NULL,      -- макс показов одному юзеру
    targeting_weight    FLOAT       NOT NULL DEFAULT 1.0,
    is_active           BOOLEAN     NOT NULL DEFAULT true,
    valid_from          TIMESTAMPTZ NOT NULL,
    valid_until         TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Frequency caps: сколько раз кампания показана конкретному пользователю
-- Отдельная таблица — растёт быстро, нужен отдельный индекс и TTL
CREATE TABLE frequency_caps (
    campaign_id         UUID        NOT NULL,
    user_id             VARCHAR(64) NOT NULL,
    impression_count    INT         NOT NULL DEFAULT 0,
    last_shown_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (campaign_id, user_id)
);

-- Аудит результатов аукционов — для аналитики и дебага
CREATE TABLE auction_results (
    request_id          UUID        PRIMARY KEY,
    placement_id        VARCHAR(64) NOT NULL,
    winner_ad_id        UUID,
    winner_campaign_id  UUID,
    clearing_price      NUMERIC(10,4),
    bid_price           NUMERIC(10,4),
    result              VARCHAR(16) NOT NULL, -- WIN / NO_BID / TIMEOUT
    candidates_count    INT         NOT NULL,
    processing_ms       INT         NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_auction_results_campaign
    ON auction_results (winner_campaign_id, created_at DESC);

CREATE INDEX idx_frequency_caps_user
    ON frequency_caps (user_id);
```

### Redis — структура кэша

```
# Правила кампании (TTL: 60 секунд)
# Инвалидируется при изменении кампании в PostgreSQL
campaign:rules:{campaign_id}  →  Hash {
    max_bid_price:    "1.5000"
    floor_price:      "0.2000"
    daily_budget:     "500.0000"
    daily_spent:      "123.4500"
    frequency_cap:    "5"
    targeting_weight: "1.2"
    is_active:        "1"
}

# Frequency cap для пользователя по кампании (TTL: 24 часа)
# Инкрементируется при каждом показе через Stats Service
freq:{campaign_id}:{user_id}  →  Integer (количество показов)

# Текущие floor prices по placement (TTL: 5 минут)
# Обновляются из DSP bid request
floor:{placement_id}  →  Float
```

**Почему TTL разные:** правила кампании меняются редко — 60 секунд нормально, рекламодатель не заметит задержку в 1 минуту. Frequency cap должен быть актуален в течение дня — 24 часа. Floor price от DSP может меняться быстро — 5 минут.

**Инвалидация кэша:** при обновлении кампании в PostgreSQL — синхронный `DEL campaign:rules:{id}` в Redis. Следующий запрос сделает cache miss, прочитает из PostgreSQL и запишет обратно. Это проще и надёжнее, чем пытаться обновить кэш атомарно.

---

## 5. Алгоритм выбора победителя

1. Получить bid request с кандидатами

2. Для каждого кандидата:
   a. Прочитать campaign_bid_rules из Redis
   b. Если is_active = false → исключить
   c. Если daily_spent >= daily_budget → исключить (бюджет исчерпан)
   d. Если bid_price < floor_price → исключить
   e. Прочитать frequency cap из Redis
   f. Если impression_count >= frequency_cap → исключить
   g. Рассчитать effective_bid = bid_price * targeting_score * targeting_weight

3. Если список пуст → вернуть NO_BID

4. Отсортировать по effective_bid DESC
   Победитель = кандидат с максимальным effective_bid

5. Рассчитать clearing_price (second-price):
   Если кандидатов > 1:
     clearing_price = второй_по_величине_bid + $0.01
   Иначе:
     clearing_price = floor_price

6. Проверить deadline_ms — если уже истёк → TIMEOUT

7. Опубликовать в Kafka topic "bids":
   { request_id, winner, clearing_price, всех кандидатов }

8. Вернуть BidResponse с победителем
