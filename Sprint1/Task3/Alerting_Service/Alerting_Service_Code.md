# АгроТех Х — Alerting Service (C4 - Уровень кода)

## Асинхронная подписка на NATS

### Диаграмма классов

@startuml
!theme plain
title Alerting Service — Классы реализации (Вариант А)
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

package "RuleEngine" #E8F5E9 {
  class RuleEngine <<service>> {
    -thresholds: dict[str, float]
    -dedup_window: timedelta
    -seen_cache: dict[str, float]
    +process(event: IncidentEvent) -> Alert | None
    -_is_duplicate(event: IncidentEvent) -> bool
    -_assign_priority(alert: Alert) -> int
  }
  class IncidentEvent <<entity>> {
    +camera_id: str
    +incident_type: str
    +timestamp: float
    +confidence: float
    +sector: str
  }
  class Alert <<entity>> {
    +alert_id: str
    +type: str
    +priority: int
    +sector: str
    +timestamp: float
    +to_dict() -> dict
  }
  RuleEngine o-- IncidentEvent
  RuleEngine ..> Alert : создаёт
}

package "NotificationRouter" #FFF3E0 {
  class NotificationRouter <<service>> {
    -role_map: dict[str, list[str]]
    -db: PostgreSQLAdapter
    +resolve_targets(alert: Alert) -> list[str]
  }
}

package "PushBuilder" #F3E5F5 {
  class PushMessageBuilder <<service>> {
    -templates: dict[str, str]
    +build(alert: Alert, locale: str) -> dict
    -_format_text(template: str, alert: Alert) -> str
  }
}

package "WebSocketManager" #ECEFF1 {
  class WebSocketManager <<service>> {
    -connections: dict[str, WebSocket]
    -db: PostgreSQLAdapter
    +send(user_id: str, payload: dict) -> bool
    +broadcast(sector: str, payload: dict) -> int
    +enqueue_fallback(user_id: str, payload: dict) -> None
  }
}

package "ConfigLoader" #E0F7FA {
  class ConfigLoader <<service>> {
    -watcher: watchdog.Observer
    +load_rules() -> dict[str, float]
    +load_role_map() -> dict[str, list[str]]
    +start_watching(callback: Callable) -> None
  }
}

package "PostgreSQLAdapter" #FFEBEE {
  class PostgreSQLAdapter <<adapter>> {
    -pool: asyncpg.Pool
    +get_active_sessions(sector: str) -> list[str]
    +save_fallback(user_id: str, payload: dict) -> None
    +drain_fallback(user_id: str) -> list[dict]
  }
}

' ─── Потоки данных ───
NatsConsumer --> RuleEngine : IncidentEvent
RuleEngine --> NotificationRouter : Alert
NotificationRouter --> PushBuilder : Alert + targets
PushBuilder --> WebSocketManager : payload
WebSocketManager --> PostgreSQLAdapter : fallback / read sessions
ConfigLoader ..> RuleEngine : update thresholds
ConfigLoader ..> NotificationRouter : update role_map

@enduml

### Ключевые классы и их роль

| Класс | Ответственность | Почему так |
|---|---|---|
| `NatsConsumer` | Подписка на JetStream, обработка ACK/NACK | Гарантирует at-least-once доставку, не блокирует пайплайн при сетевых лагах |
| `RuleEngine` | Фильтрация, дедупликация, приоритизация | Снижает шум от AI-модели, группирует одинаковые инциденты в окне 3-5 сек |
| `NotificationRouter` | Маппинг секторов/типов на роли пользователей | Изолирует бизнес-правила маршрутизации от доставки |
| `PushMessageBuilder` | Шаблонизация и локализация payload | Позволяет менять тексты и структуру push без перезапуска ядра |
| `WebSocketManager` | Управление сессиями, unicast/broadcast, fallback | Закрывает требование real-time доставки и офлайн-очереди |
| `ConfigLoader` | Hot-reload правил и маппинга ролей | Позволяет зоотехникам менять пороги и зоны ответственности без простоя |

---

## Синхронный HTTP-вызов

### Диаграмма классов

@startuml
!theme plain
title Alerting Service — Классы реализации (Вариант Б)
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
package "AlertController" #E3F2FD {
  class AlertController <<controller>> {
    -app: FastAPI
    -rule_engine: RuleEngine
    +post_alert(event: IncidentEvent) -> JSONResponse
    -_validate_payload(raw: dict) -> IncidentEvent
  }
}

package "RuleEngine" #E8F5E9 {
  class RuleEngine <<service>> {
    -thresholds: dict[str, float]
    +process(event: IncidentEvent) -> Alert | None
  }
  class IncidentEvent <<entity>> {
    +camera_id: str
    +incident_type: str
    +timestamp: float
    +sector: str
  }
  class Alert <<entity>> {
    +alert_id: str
    +type: str
    +priority: int
    +to_dict() -> dict
  }
}

package "PushBuilder" #FFF3E0 {
  class PushMessageBuilder <<service>> {
    -templates: dict[str, str]
    +build(alert: Alert) -> dict
  }
}

package "WebSocketManager" #F3E5F5 {
  class WebSocketManager <<service>> {
    -connections: dict[str, WebSocket]
    -db: PostgreSQLAdapter
    +send(user_id: str, payload: dict) -> bool
    +enqueue_fallback(user_id: str, payload: dict) -> None
  }
}

package "PostgreSQLAdapter" #ECEFF1 {
  class PostgreSQLAdapter <<adapter>> {
    -pool: asyncpg.Pool
    +save_fallback(user_id: str, payload: dict) -> None
  }
}

' ─── Потоки данных ───
AlertController --> RuleEngine : IncidentEvent
RuleEngine --> PushBuilder : Alert
PushBuilder --> WebSocketManager : payload
WebSocketManager --> PostgreSQLAdapter : fallback
AlertController <-- "AI Service" : POST /alerts (HTTPS)

@enduml

## Почему выбрали асинхронную подписку через NATS

1. **Latency ≤ 5 сек на алерт**  
   Подписка на NATS обрабатывает события за ~1-3 мс. Пайплайн не блокируется на сетевых вызовах, что критично при массовых инцидентах (драка в нескольких загонах одновременно).

2. **Отказоустойчивость 99.95%**  
   При падении Alerting Service или рестарте контейнера события не теряются — JetStream сохраняет их на диске и доставляет при восстановлении. Каскадные сбои исключены.

3. **Офлайн-режим**  
   NATS персистентен на диске фермы. Алерты буферизуются локально и доставляются зоотехникам сразу после восстановления связи. Соответствует требованию «синхронизация с задержкой до 10 минут».

4. **Расширяемость**  
   Новые потребители алертов (BI, мобильное приложение, внешние ERP) просто подписываются на топик. Код Alerting Service не меняется (принцип Open/Closed).

### Почему не выбрали синхронный HTTP-вызов

| Причина | Детали |
|---|---|
| **Каскадные таймауты** | При падении Alerting Service или высокой нагрузке HTTP-вызовы от AI Service блокируются → пропуск кадров → нарушение NFR по latency. |
| **Потеря дедупликации при рестарте** | In-memory кэш дублей сбрасывается. При перезапуске зоотехники получают шторм повторных алертов. |
| **Нет hot-reload** | Изменение порогов срабатывания или зон ответственности требует рестарта сервиса — недопустимо для системы 24/7. |
| **Жёсткая связность** | AI Service знает контракт Alerting Service. Любое изменение схемы JSON или эндпоинта требует синхронного обновления обоих сервисов. |


## Риски, ограничения, недостатки

| Описание | Варианты обхода |
|---|---|
| Требуется запуск NATS JetStream на ферме | NATS на Go, потребляет ~50-100 МБ RAM, не требует JVM/Zookeeper. Поставляется как один бинарник + systemd-юнит. |
| Python GIL может ограничивать CPU-потоки | Вся сетевая и I/O-логика вынесена в `asyncio`, тяжёлая фильтрация — в отдельный поток/процесс. Стандартная практика для I/O-bound сервисов. |
| Кривая обучения команде (JetStream ACK, дедупликация) | Шаблоны `NatsConsumer` и `RuleEngine` вынесены в общий внутренний SDK + документация + примеры в репозитории. |
| Рост fallback-очереди в PostgreSQL при длительном офлайне | Политика TTL 24 ч для fallback-записей, мониторинг размера таблицы, алерт при >80% заполнения. |


## Соответствие нефункциональным требованиям

| NFR | Реализация в Варианте А |
|---|---|
| Latency ≤5 сек (алерты) | NATS sub (~1-3 мс) + in-memory пайплайн + WebSocket push без polling |
| Работа офлайн | JetStream persistence на Edge + fallback-очередь в PostgreSQL + drain при reconnect |
| Отказоустойчивость 99.95% | Развязка через брокер, graceful degradation при падении сервисов, ACK/NACK механика |
| Расширяемость (новые роли/метрики) | Интерфейсы `IRuleProcessor`, `IRouter`, подписка по топикам, hot-reload конфигов |
| Безопасность | NATS TLS + JWT, RBAC на уровне секторов, шифрование fallback-очереди в БД |