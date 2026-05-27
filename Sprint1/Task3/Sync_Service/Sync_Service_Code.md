# АгроТех Х — Sync Service (C4 - Уровень кода)

## Асинхронная подписка на NATS + Store-and-Forward

### Диаграмма классов

@startuml
!theme plain
title Sync Service — Классы реализации (Вариант А)
skinparam classAttributeIconSize 0
skinparam defaultFontSize 11
skinparam defaultFontName "Segoe UI", Arial, sans-serif
skinparam packageStyle rectangle
skinparam classBackgroundColor #FFFFFF
skinparam classBorderColor #444444
skinparam classArrowColor #555555
skinparam linetype ortho
left to right direction

' ─── Цветовое кодирование по доменам ───
package "NatsConsumer" #E3F2FD {
  class NatsConsumer <<service>> {
    -conn: nats.NATS
    -js: nats.JetStreamContext
    -subject: str
    +start() -> None
    -_on_message(msg: nats.Msg) -> None
    +ack(msg: nats.Msg) -> None
  }
}

package "BatchAggregator" #E8F5E9 {
  class BatchAggregator <<service>> {
    -batch_size: int
    -flush_interval: timedelta
    -buffer: dict[str, list[dict]]
    +add_event(event: dict) -> None
    +flush() -> list[SyncBatch]
  }
  class SyncBatch <<entity>> {
    +batch_id: str
    +events: list[dict]
    +created_at: datetime
    +status: str
    +to_dict() -> dict
  }
  BatchAggregator ..> SyncBatch : создаёт
}

package "SyncStateManager" #FFF3E0 {
  class SyncStateManager <<service>> {
    -db: PostgreSQLAdapter
    +register_batch(batch: SyncBatch) -> None
    +update_status(batch_id: str, status: str) -> None
    +get_pending_batches() -> list[SyncBatch]
    +mark_synced(batch_id: str) -> None
  }
}

package "KafkaPublisher" #F3E5F5 {
  class KafkaPublisher <<publisher>> {
    -producer: aiokafka.AIOKafkaProducer
    -topic_map: dict[str, str]
    +publish_batch(batch: SyncBatch) -> bool
    -_serialize(batch: SyncBatch) -> bytes
  }
}

package "PostgreSQLAdapter" #ECEFF1 {
  class PostgreSQLAdapter <<adapter>> {
    -pool: asyncpg.Pool
    +save_batch(batch: SyncBatch) -> None
    +get_unsynced(limit: int) -> list[SyncBatch]
    +update_status(batch_id: str, status: str) -> None
  }
}

package "ConfigLoader" #E0F7FA {
  class ConfigLoader <<service>> {
    -watcher: watchdog.Observer
    +load_sync_config() -> SyncConfig
    +start_watching(callback: Callable) -> None
  }
  class SyncConfig <<config>> {
    +batch_size: int
    +flush_interval: int
    +kafka_topics: dict[str, str]
  }
}

' Внешние зависимости
package "ExtNATS" #FFEBEE {}
package "ExtKafka" #FFEBEE {}

' ─── Потоки данных ───
ExtNATS --> NatsConsumer : события (NATS Sub)
NatsConsumer --> BatchAggregator : raw event
BatchAggregator --> SyncStateManager : SyncBatch
SyncStateManager --> PostgreSQLAdapter : persist/update
SyncStateManager --> KafkaPublisher : batch to sync
KafkaPublisher --> ExtKafka : публикация (Kafka Protocol)
ConfigLoader ..> BatchAggregator : batch_size/interval
ConfigLoader ..> KafkaPublisher : topic mapping

@enduml

### Ключевые классы и их роль

| Класс | Ответственность | Почему так |
|---|---|---|
| `NatsConsumer` | Подписка на JetStream, обработка ACK/NACK | Гарантирует at-least-once чтение, не блокирует продюсеров при сетевых лагах |
| `BatchAggregator` | Группировка событий по окну/размеру, генерация `batch_id` | Реализует паттерн Store-and-Forward, снижает нагрузку на канал и Kafka |
| `SyncStateManager` | Статус-машина синхронизации (NEW → SENDING → SYNCED/FAILED) | Обеспечивает идемпотентность и повторные попытки при обрыве связи |
| `KafkaPublisher` | Асинхронная отправка пакетов в Central Kafka | Вынесен отдельно для изоляции сетевой логики и сериализации |
| `PostgreSQLAdapter` | Персистентное хранение батчей и статусов | Закрывает требование офлайн-режима: данные не теряются при рестарте |
| `ConfigLoader` | Hot-reload интервалов синхронизации и маппинга топиков | Позволяет менять частоту выгрузки без остановки сервиса |

---

## Синхронный HTTP-приём + Real-time стриминг

### Диаграмма классов

@startuml
!theme plain
title Sync Service — Классы реализации (Вариант Б)
skinparam classAttributeIconSize 0
skinparam defaultFontSize 11
skinparam defaultFontName "Segoe UI", Arial, sans-serif
skinparam packageStyle rectangle
skinparam classBackgroundColor #FFFFFF
skinparam classBorderColor #444444
skinparam classArrowColor #555555
skinparam linetype ortho
left to right direction

' ─── Цветовое кодирование по доменам ───
package "RestIngestor" #E3F2FD {
  class RestIngestor <<controller>> {
    -app: FastAPI
    -forwarder: StreamForwarder
    +post_event(payload: dict) -> JSONResponse
    +post_metric(payload: dict) -> JSONResponse
  }
}

package "StreamForwarder" #E8F5E9 {
  class StreamForwarder <<service>> {
    -resilience: ResilienceLayer
    +forward(payload: dict, topic: str) -> bool
  }
}

package "ResilienceLayer" #FFF3E0 {
  class ResilienceLayer <<service>> {
    -circuit_breaker: CircuitBreaker
    -retry_policy: RetryPolicy
    -fallback_db: PostgreSQLAdapter
    +execute(publisher: Callable, payload: dict) -> bool
    -_handle_failure(payload: dict) -> None
  }
  class CircuitBreaker <<component>> {
    -state: str
    -failure_count: int
    +allow_request() -> bool
    +record_success() -> None
    +record_failure() -> None
  }
}

package "KafkaPublisher" #F3E5F5 {
  class KafkaPublisher <<publisher>> {
    -producer: aiokafka.AIOKafkaProducer
    +publish(topic: str, payload: dict) -> bool
  }
}

package "PostgreSQLAdapter" #ECEFF1 {
  class PostgreSQLAdapter <<adapter>> {
    -pool: asyncpg.Pool
    +enqueue_fallback(payload: dict) -> None
    +drain_fallback(limit: int) -> list[dict]
  }
}

' Внешние зависимости
package "ExtAI" #FFEBEE {}
package "ExtTelemetry" #FFEBEE {}
package "ExtKafka" #FFEBEE {}

' ─── Потоки данных ───
ExtAI --> RestIngestor : POST /events
ExtTelemetry --> RestIngestor : POST /metrics
RestIngestor --> StreamForwarder : payload
StreamForwarder --> ResilienceLayer : forward request
ResilienceLayer --> KafkaPublisher : publish
KafkaPublisher --> ExtKafka : Kafka Protocol
ResilienceLayer --> PostgreSQLAdapter : fallback on failure

@enduml


## Почему выбрали асинхронную подписку через NATS + Store-and-Forward

1. **Офлайн-режим и задержка до 10 минут**  
   Вариант А нативно реализует паттерн Store-and-Forward. События накапливаются в JetStream и локальной БД, а `BatchAggregator` формирует пакеты по таймеру или размеру. Это полностью соответствует требованию «синхронизация с задержкой до 10 минут без учёта проблем со связью».

2. **Отказоустойчивость 99.95%**  
   При падении Central Kafka или обрыве интернета `SyncStateManager` сохраняет статус `FAILED` и повторяет отправку позже. Продюсеры (AI, Telemetry) не блокируются, так как общаются только с NATS. Каскадные сбои исключены.

3. **Идемпотентность и целостность данных**  
   Уникальный `batch_id` и статус-машина гарантируют, что при восстановлении связи пакет не будет отправлен дважды или потерян. В Варианте Б идемпотентность приходится реализовывать вручную через ретраи и fallback-очередь, что сложнее и менее надёжно.

4. **Снижение нагрузки на нестабильный WiFi**  
   Пакетная отправка агрегатов сжимает трафик в 5-10 раз по сравнению с real-time стримингом каждого события. Это критично для ферм с ограниченным каналом связи.

### Почему не выбрали синхронный HTTP-приём + Real-time стриминг

| Причина | Детали |
|---|---|
| **Каскадные таймауты** | При падении Kafka или обрыве связи `CircuitBreaker` открывается, но HTTP-вызовы от AI/Telemetry продолжают блокироваться или падать, нарушая NFR по автономности фермы. |
| **Отсутствие естественного батчинга** | Real-time стриминг генерирует постоянный исходящий трафик. При нестабильном канале это приводит к потерям пакетов и повторным передачам, перегружая WiFi. |
| **Сложность компенсации сбоев** | Приходится вручную писать `RetryPolicy`, `CircuitBreaker`, fallback-очередь и логику дедупликации. NATS JetStream + `SyncStateManager` дают это архитектурно. |
| **Жёсткая связность** | AI и Telemetry сервисы знают контракт Sync Service. Любое изменение эндпоинтов или схемы JSON требует синхронного обновления всех продюсеров. |

## Риски, ограничения, недостатки

| Описание | Варианты обхода |
|---|---|
| Требуется запуск NATS JetStream на ферме | NATS на Go, потребляет ~50-100 МБ RAM, не требует JVM/Zookeeper. Поставляется как один бинарник + systemd-юнит. |
| Python GIL может ограничивать I/O-потоки | Вся сетевая логика (NATS, Kafka, PostgreSQL) работает через `asyncio` и `aiokafka`/`asyncpg`. CPU-нагрузка минимальна. |
| Рост локальной БД при длительном офлайне | Политика ротации батчей: статус `SYNCED` удаляется через 24 ч, `FAILED` хранится 7 дней. Мониторинг размера таблицы + алерт при >80%. |
| Кривая обучения команде (JetStream ACK, статус-машина) | Шаблоны `NatsConsumer` и `SyncStateManager` вынесены в общий внутренний SDK + документация + примеры в репозитории. |

## Соответствие нефункциональным требованиям

| NFR | Реализация в Варианте А |
|---|---|
| Офлайн-режим (задержка ≤10 мин) | `BatchAggregator` + `SyncStateManager` + персистентность в PostgreSQL |
| Отказоустойчивость 99.95% | Развязка через NATS, graceful degradation при падении Kafka, ACK/NACK механика |
| Целостность данных | Идемпотентные `batch_id`, статус-машина, at-least-once delivery с дедупликацией в ЦО |
| Снижение нагрузки на канал | Пакетная отправка агрегатов, сжатие трафика, предсказуемые интервалы синхронизации |
| Расширяемость | Подписка по топикам, hot-reload конфигов, изолированный `KafkaPublisher` |