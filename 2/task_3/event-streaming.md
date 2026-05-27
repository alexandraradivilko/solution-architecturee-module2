# Архитектура потоковой обработки событий

## Топики Kafka

Каждый топик создаётся под конкретный тип события с конкретным потребителем.

**bid-results** — результаты аукционов. Публикует Bidding Service после каждого аукциона. Потребители: Financial Service (для списания), Analytics Service (для отчётности). Самый нагруженный топик — до 50 000 событий в секунду в финальной архитектуре.

**impressions** — события показов баннеров. Публикует Delivery Service после формирования ответа. Потребитель: Stats Service. Объём совпадает с bid-results — каждый выигранный аукцион заканчивается показом.

**clicks** — события кликов пользователей. Публикует Ad Server когда пользователь кликает по баннеру. Потребитель: Stats Service. Объём значительно меньше impressions — кликают единицы из тысяч увидевших.

**campaign-updated** — изменения кампаний рекламодателей. Публикует Campaign Service при любом изменении. Потребитель: Bidding Service для инвалидации кэша Redis. Низкий объём — рекламодатели меняют кампании вручную.

**finance-events** — финансовые операции: списания, пополнения, возвраты. Публикует Financial Service. Потребитель: Reporting Service для отчётности. Требует особого внимания к идемпотентности на стороне консьюмера.

**win-notices** — подтверждения показов от DSP-партнёра по протоколу OpenRTB. Публикует API Gateway. Потребитель: Financial Service для сверки — сравниваем наши данные о показах с подтверждениями от DSP.

---

## Схема событий: Avro vs JSON

Выбираем **Avro со Schema Registry**.

JSON проще в разработке, но создаёт проблемы в продакшне. Нет строгой схемы — продюсер может добавить поле, переименовать его или изменить тип, и консьюмер узнает об этом только в момент обработки сообщения. При 50 000 событий в секунду это означает массовый сбой до момента обнаружения.

Avro решает это через Schema Registry: схема регистрируется централизованно, продюсер и консьюмер договариваются о схеме до отправки первого сообщения. Несовместимое изменение схемы отклоняется на этапе регистрации, не в продакшне.

Кроме того Avro бинарный формат — меньше размер сообщения, меньше нагрузка на сеть и диск при 50 000 событий в секунду.

**Схемы ключевых событий:**

```json
// bid-results
{
  "type": "record",
  "name": "BidResult",
  "namespace": "com.adscale.events.v1",
  "fields": [
    {"name": "request_id",      "type": "string"},
    {"name": "auction_time_ms", "type": "long"},
    {"name": "placement_id",    "type": "string"},
    {"name": "result",          "type": {
      "type": "enum",
      "name": "AuctionResult",
      "symbols": ["WIN", "NO_BID", "TIMEOUT"]
    }},
    {"name": "winner",          "type": ["null", {
      "type": "record",
      "name": "Winner",
      "fields": [
        {"name": "ad_id",           "type": "string"},
        {"name": "campaign_id",     "type": "string"},
        {"name": "advertiser_id",   "type": "string"},
        {"name": "clearing_price",  "type": "float"},
        {"name": "bid_price",       "type": "float"}
      ]
    }], "default": null},
    {"name": "processing_ms",   "type": "int"},
    {"name": "schema_version",  "type": "string", "default": "1.0"}
  ]
}

// impressions
{
  "type": "record",
  "name": "Impression",
  "namespace": "com.adscale.events.v1",
  "fields": [
    {"name": "request_id",    "type": "string"},
    {"name": "ad_id",         "type": "string"},
    {"name": "campaign_id",   "type": "string"},
    {"name": "advertiser_id", "type": "string"},
    {"name": "placement_id",  "type": "string"},
    {"name": "user_id",       "type": "string"},
    {"name": "user_country",  "type": "string"},
    {"name": "device_type",   "type": "string"},
    {"name": "occurred_at",   "type": "long"},
    {"name": "schema_version","type": "string", "default": "1.0"}
  ]
}

// campaign-updated
{
  "type": "record",
  "name": "CampaignUpdated",
  "namespace": "com.adscale.events.v1",
  "fields": [
    {"name": "campaign_id",   "type": "string"},
    {"name": "advertiser_id", "type": "string"},
    {"name": "change_type",   "type": {
      "type": "enum",
      "name": "ChangeType",
      "symbols": ["BUDGET_CHANGED", "BID_CHANGED", "PAUSED", "ACTIVATED", "DELETED"]
    }},
    {"name": "occurred_at",   "type": "long"},
    {"name": "schema_version","type": "string", "default": "1.0"}
  ]
}
```

---

## Группы потребителей

Группа потребителей определяет кто читает топик и как. Каждый сервис — отдельная группа, что позволяет каждому читать топик независимо и в своём темпе.

**bid-results**

`financial-service-group` читает для списания средств. Обработка строго последовательная внутри одной кампании — нельзя списать средства за аукцион N+1 до завершения аукциона N для того же рекламодателя.

`analytics-service-group` читает для агрегации отчётности. Порядок не критичен, можно обрабатывать параллельно — важна итоговая агрегация, не последовательность.

**impressions и clicks**

`stats-service-group` читает оба топика и пишет батчами в ClickHouse. Один консьюмер на оба топика — Stats Service сам решает как их обрабатывать.

**campaign-updated**

`bidding-service-group` читает для инвалидации кэша Redis. Низкий объём, но критична скорость обработки — чем быстрее Bidding Service получит событие, тем меньше аукционов пройдут по устаревшим правилам.

**Количество партиций и консьюмеров:**

```
bid-results:      32 партиции  (высокая нагрузка, нужен параллелизм)
impressions:      16 партиций
clicks:           8 партиций   (объём меньше в 10-20 раз чем impressions)
campaign-updated: 4 партиции   (низкий объём)
finance-events:   8 партиций
win-notices:      8 партиций
```

Ключ партиционирования для bid-results и finance-events — `advertiser_id`. Все события одного рекламодателя попадают в одну партицию и читаются одним консьюмером — гарантируется порядок обработки для финансовых операций одного рекламодателя.

---

## Политика хранения

Политика хранения определяет как долго Kafka держит события и что делает когда место заканчивается.

**bid-results** — хранение 7 дней. Этого достаточно для восстановления Stats Service из Kafka при сбое. Финансовые операции уже записаны в PostgreSQL — Kafka здесь не источник истины, а буфер доставки.

**impressions и clicks** — хранение 7 дней по той же причине: восстановление Stats Service через replay.

**campaign-updated** — хранение 30 дней. Длинный retention потому что при деплое нового инстанса Bidding Service он должен прочитать все актуальные изменения кампаний чтобы правильно инвалидировать кэш. 30 дней покрывают все активные кампании с запасом.

**finance-events** — хранение 90 дней. Финансовые события дольше всего — для аудита и сверки с DSP-партнёром. Требования регулятора могут увеличить этот срок.

**win-notices** — хранение 30 дней для сверки с DSP.