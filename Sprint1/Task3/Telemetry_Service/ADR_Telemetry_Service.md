# АгроТех Х — Telemetry & Feed Service (C4 - Уровень кода)

## Асинхронная публикация через NATS

### Диаграмма классов

@startuml
!theme plain
title Telemetry Service — Классы реализации (Вариант А)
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
package "SensorIngestor" #E3F2FD {
  class SensorIngestor <<service>> {
    -connections: dict[str, SensorConfig]
    -mqtt_client: paho.mqtt.Client
    +start() -> None
    +_on_message(topic: str, payload: bytes) -> None
    +get_normalized_queue(sensor_id: str) -> asyncio.Queue
  }
  class SensorConfig <<config>> {
    +protocol: str  # MQTT/Modbus/LoRa
    +topic: str | None
    +unit: str
    +scale_factor: float
  }
  SensorIngestor o-- SensorConfig
}

package "MetricsProcessor" #E8F5E9 {
  class MetricsProcessor <<service>> {
    -formulas: dict[str, FeedFormula]
    -thresholds: dict[str, float]
    -aggregation_window: timedelta
    +process_reading(sensor_id: str, value: float) -> Metric | None
    +calculate_feed_consumption(sector: str, period: timedelta) -> FeedReport
    +check_thresholds(metrics: list[Metric]) -> list[Alert]
  }
  class FeedFormula <<entity>> {
    +animal_type: str
    +weight_range: tuple[float, float]
    +daily_norm_kg: float
    +correction_factors: dict[str, float]
  }
  class Metric <<entity>> {
    +sensor_id: str
    +metric_type: str
    +value: float
    +timestamp: datetime
    +to_dict() -> dict
  }
  MetricsProcessor o-- FeedFormula
  MetricsProcessor ..> Metric : создаёт
}

package "NatsPublisher" #F3E5F5 {
  class NatsPublisher <<publisher>> {
    -conn: nats.NATS
    -js: nats.JetStreamContext
    -subject_prefix: str
    +publish_metric(metric: Metric) -> bool
    +publish_report(report: FeedReport) -> bool
    -_generate_dedup_key(metric: Metric) -> str
  }
}

package "PlatformPublisher" #FFF3E0 {
  class PlatformPublisher <<client>> {
    -endpoint: str
    -api_key: str
    -session: aiohttp.ClientSession
    +send_aggregates(metrics: list[Metric]) -> bool
    -_retry_with_backoff(request: Callable) -> Response
  }
}

package "StorageAdapter" #ECEFF1 {
  class StorageAdapter <<adapter>> {
    -db: asyncpg.Connection
    +save_metric(metric: Metric) -> None
    +get_history(sensor_id: str, from_ts: datetime) -> list[Metric]
    +rotate_old_data(retention_days: int) -> None
  }
}

package "ConfigLoader" #E0F7FA {
  class ConfigLoader <<service>> {
    -config_path: str
    -watcher: watchdog.Observer
    +load_sensors() -> dict[str, SensorConfig]
    +load_formulas() -> dict[str, FeedFormula]
    +load_thresholds() -> dict[str, float]
    +start_watching(callback: Callable) -> None
  }
}

' Внешние зависимости
package "ExtSensors" #FFEBEE {
}
package "ExtNATS" #FFEBEE {
}
package "ExtIoT" #FFEBEE {
}
package "ExtPostgreSQL" #FFEBEE {
}

' ─── Потоки данных ───
ExtSensors --> SensorIngestor : сырые показания (MQTT/Modbus)
SensorIngestor --> MetricsProcessor : нормализованные значения
MetricsProcessor --> NatsPublisher : Metric для шины
MetricsProcessor --> PlatformPublisher : агрегаты для ЦО
MetricsProcessor --> StorageAdapter : история на сохранение
ConfigLoader ..> SensorIngestor : конфиги подключений
ConfigLoader ..> MetricsProcessor : формулы и пороги
NatsPublisher --> ExtNATS : публикация в NATS JetStream
PlatformPublisher --> ExtIoT : HTTPS-отправка в центральную платформу
StorageAdapter --> ExtPostgreSQL : запись/чтение истории

@enduml

### Ключевые классы и их роль

| Класс | Ответственность | Почему так |
|---|---|---|
| `SensorIngestor` | Приём и нормализация данных с датчиков | Изолирует работу с разными протоколами (MQTT/Modbus/LoRa), позволяет параллельный сбор |
| `MetricsProcessor` | Расчёт метрик, формулы расхода корма, проверка порогов | Ядро бизнес-логики: расчёт норм кормления, детекция аномалий |
| `NatsPublisher` | Публикация метрик в NATS с идемпотентностью | Вынесен отдельно, чтобы не смешивать бизнес-логику с инфраструктурой |
| `PlatformPublisher` | Отправка агрегатов в центральную IoT-платформу | Отвечает за внешнюю интеграцию с ретраями и backoff |
| `StorageAdapter` | Сохранение истории метрик в локальную БД | Закрывает требование офлайн-режима и ротации данных |
| `ConfigLoader` | Hot-reload конфигов датчиков и формул | Позволяет менять пороги и нормы кормления без рестарта |

---

## Синхронный HTTP-вызов к Streaming Service

### Диаграмма классов

@startuml
!theme plain
title Telemetry Service — Классы реализации (Вариант Б)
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
package "SensorIngestor" #E3F2FD {
  class SensorIngestor <<service>> {
    -connections: dict[str, SensorConfig]
    +start() -> None
    +get_reading(sensor_id: str) -> float
  }
}

package "MetricsProcessor" #E8F5E9 {
  class MetricsProcessor <<service>> {
    -formulas: dict[str, FeedFormula]
    +process_reading(sensor_id: str, value: float) -> Metric | None
    +calculate_feed_consumption(sector: str) -> FeedReport
  }
  class Metric <<entity>> {
    +sensor_id: str
    +metric_type: str
    +value: float
    +timestamp: datetime
    +to_dict() -> dict
  }
}

package "StreamClient" #F3E5F5 {
  class StreamClient <<client>> {
    -endpoint: str
    -timeout: float
    -session: aiohttp.ClientSession
    +send_metric(metric: Metric) -> bool
    +send_report(report: FeedReport) -> bool
    -_retry_request(request: Callable) -> Response
  }
}

package "StorageAdapter" #ECEFF1 {
  class StorageAdapter <<adapter>> {
    -db: asyncpg.Connection
    +save_metric(metric: Metric) -> None
    +get_history(sensor_id: str) -> list[Metric]
  }
}

' Внешние зависимости
package "ExtSensors" #FFEBEE {
}
package "ExtStreaming" #FFEBEE {
}
package "ExtPostgreSQL" #FFEBEE {
}

' ─── Потоки данных ───
ExtSensors --> SensorIngestor : сырые показания
SensorIngestor --> MetricsProcessor : нормализованные значения
MetricsProcessor --> StreamClient : Metric для стриминга
MetricsProcessor --> StorageAdapter : история на сохранение
StreamClient --> ExtStreaming : POST /metrics (HTTPS)
StorageAdapter --> ExtPostgreSQL : запись истории

@enduml

## Почему выбрали асинхронную публикацию через NATS

1. **Latency ≤ 5 сек на алерт**  
   Асинхронная публикация в NATS занимает ~1-5 мс. В Варианте Б каждый HTTP-вызов к Streaming Service добавляет 50-500 мс на round-trip, что при пиковых нагрузках (одновременные показания с десятков датчиков) может нарушить NFR.

2. **Отказоустойчивость 99.95%**  
   При падении Streaming Service или Central Kafka события накапливаются в NATS JetStream и доставляются при восстановлении. В Варианте Б падение приёмника = блокировка `asyncio`-потока на таймауте → пропуск показаний датчиков.

3. **Офлайн-режим**  
   NATS персистентен на диске фермы. Метрики не теряются при обрыве связи до 10+ минут — соответствует требованию «синхронизация с задержкой до 10 минут».

4. **Расширяемость**  
   Новые потребители метрик (BI, мобильное приложение, внешние системы) просто подписываются на топик. Код Telemetry Service не меняется (принцип Open/Closed).

### Почему не выбрали синхронные HTTP-вызовы

| Причина | Детали |
|---|---|
| **Каскадные таймауты** | При падении Streaming Service синхронные `aiohttp`-вызовы блокируют `asyncio`-поток → пропуск показаний датчиков → нарушение NFR по latency и целостности данных. |
| **Дублирование функциональности** | Приходится писать retry, circuit breaker и fallback-очередь вручную. NATS JetStream даёт персистентность и гарантированную доставку «из коробки». |
| **Нет hot-reload** | Изменение формул расхода корма или порогов срабатывания требует рестарта сервиса — недопустимо для системы, работающей 24/7. |
| **Жёсткая связность** | Telemetry Service знает контракт Streaming Service. Любое изменение на стороне приёмника требует обновления кода продюсера. |

## Риски, ограничения, недостатки

| Описание | Варианты обхода |
|---|---|
| Требуется запуск NATS JetStream на ферме | NATS на Go, потребляет ~50-100 МБ RAM, не требует JVM/Zookeeper. Поставляется как один бинарник + systemd-юнит. |
| Python GIL может ограничивать CPU-потоки | Все I/O-операции вынесены в `asyncio`, тяжёлые расчёты — в отдельный процесс (`multiprocessing`). Для I/O-bound задач это стандартная практика. |
| Кривая обучения команде (pub/sub, идемпотентность) | Шаблоны `NatsPublisher` и `ConfigLoader` вынесены в общий внутренний SDK + документация + примеры в репозитории. |
| Разнородные протоколы датчиков (MQTT/Modbus/LoRa) | `SensorIngestor` использует паттерн Adapter: каждый протокол — отдельный адаптер, реализующий общий интерфейс `ISensorReader`. |

## Соответствие нефункциональным требованиям

| NFR | Реализация в Варианте А |
|---|---|
| Latency ≤5 сек (алерты) | Async NATS pub (~1-5 мс) + обработка метрик в `asyncio`-потоке |
| Работа офлайн | JetStream persistence на Edge + `StorageAdapter` для локальной истории |
| Отказоустойчивость 99.95% | Развязка продюсер/консьюмер, события не теряются при падении приёмников |
| Расширяемость (новые метрики/датчики) | Интерфейс `ISensorReader`, подписка по топикам, конфиги через `ConfigLoader` |
| Безопасность | NATS поддерживает TLS + JWT-аутентификацию клиентов, конфиги шифруются |