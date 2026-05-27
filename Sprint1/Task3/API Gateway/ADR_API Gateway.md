# АгроТех Х — API Gateway (C4 - Уровень кода)

---

## Асинхронная подписка на NATS

### Диаграмма классов

@startuml
!theme plain
title API Gateway — Классы реализации (Вариант А)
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
package "AuthHandler" #E3F2FD {
  class AuthHandler <<service>> {
    -jwks_url: str
    -rbac_rules: dict[str, list[str]]
    +validate_token(token: str) -> UserContext | None
    +check_permission(user: UserContext, resource: str, action: str) -> bool
  }
  class UserContext <<entity>> {
    +user_id: str
    +roles: list[str]
    +farm_sector: str | None
  }
  AuthHandler o-- UserContext
}

package "RouteManager" #E8F5E9 {
  class RouteManager <<service>> {
    -routes: dict[str, RouteConfig]
    +dispatch(request: Request) -> Response
    +register_route(path: str, handler: Callable, methods: list[str]) -> None
  }
  class RouteConfig <<config>> {
    +handler: Callable
    +auth_required: bool
    +rate_limit: int | None
  }
  RouteManager o-- RouteConfig
}

package "WebSocketManager" #FFF3E0 {
  class WebSocketManager <<service>> {
    -connections: dict[str, WebSocket]
    -fallback_db: PostgreSQLAdapter
    +register_connection(user_id: str, ws: WebSocket) -> None
    +send_push(user_id: str, payload: dict) -> bool
    +broadcast_to_sector(sector: str, payload: dict) -> int
  }
  class PostgreSQLAdapter <<adapter>> {
    -conn_str: str
    +enqueue_push(user_id: str, payload: dict) -> None
    +get_pending_pushes(user_id: str) -> list[dict]
  }
  WebSocketManager o-- PostgreSQLAdapter
}

package "NatsAlertSubscriber" #F3E5F5 {
  class NatsAlertSubscriber <<subscriber>> {
    -conn: nats.NATS
    -subject: str
    -ws_manager: WebSocketManager
    +start_subscription() -> None
    -_on_alert_received(msg: nats.Msg) -> None
  }
}

package "DashboardController" #ECEFF1 {
  class DashboardController <<service>> {
    -db: PostgreSQLAdapter
    +get_alerts_history(user: UserContext, limit: int) -> list[dict]
    +get_kpi_summary(sector: str) -> dict
    +get_feed_forecast(sector: str) -> dict
  }
}

package "ConfigLoader" #E0F7FA {
  class ConfigLoader <<service>> {
    -config_path: str
    -watcher: watchdog.Observer
    +load_routes() -> dict[str, RouteConfig]
    +load_rbac() -> dict[str, list[str]]
    +start_watching(callback: Callable) -> None
  }
}

' Внешние зависимости
package "ExtNATS" #FFEBEE {
}
package "ExtPostgreSQL" #FFEBEE {
}

' ─── Потоки данных ───
AuthHandler --> RouteManager : авторизованный запрос
RouteManager --> DashboardController : вызов хендлера
DashboardController --> ExtPostgreSQL : SQL-запросы
NatsAlertSubscriber --> WebSocketManager : алерт для push
WebSocketManager --> ExtPostgreSQL : fallback-очередь
ConfigLoader ..> RouteManager : обновление роутов
ConfigLoader ..> AuthHandler : обновление RBAC
ExtNATS --> NatsAlertSubscriber : события алертов (NATS)

@enduml

### Ключевые классы и их роль

| Класс | Ответственность | Почему так |
|---|---|---|
| `AuthHandler` | Валидация JWT, проверка RBAC | Изолирует безопасность, позволяет централизованно менять политики доступа |
| `RouteManager` | Маршрутизация REST-запросов | Единая точка входа, легко добавлять новые эндпоинты без изменения ядра |
| `WebSocketManager` | Управление сессиями, push-уведомления | Закрывает требование real-time доставки алертов зоотехникам |
| `NatsAlertSubscriber` | Подписка на алерты из NATS | **Ключевое отличие Варианта А**: алерты приходят асинхронно, без блокировки |
| `DashboardController` | Сборка данных для дашбордов | Изолирует read-нагрузку UI от алертового контура |
| `ConfigLoader` | Hot-reload конфигов | Позволяет менять роутинг и роли без рестарта |

---

## Синхронные HTTP-вызовы к сервисам

### Диаграмма классов

@startuml
!theme plain
title API Gateway — Классы реализации (Вариант Б)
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
package "AuthHandler" #E3F2FD {
  class AuthHandler <<service>> {
    -jwks_url: str
    +validate_token(token: str) -> UserContext | None
    +check_permission(user: UserContext, resource: str) -> bool
  }
}

package "RouteManager" #E8F5E9 {
  class RouteManager <<service>> {
    -routes: dict[str, RouteConfig]
    +dispatch(request: Request) -> Response
  }
}

package "WebSocketManager" #FFF3E0 {
  class WebSocketManager <<service>> {
    -connections: dict[str, WebSocket]
    +register_connection(user_id: str, ws: WebSocket) -> None
    +send_push(user_id: str, payload: dict) -> bool
  }
}

package "ServiceClient" #F3E5F5 {
  class ServiceClient <<client>> {
    -alert_endpoint: str
    -telemetry_endpoint: str
    -session: aiohttp.ClientSession
    +get_alerts(user_id: str) -> list[dict]
    +get_metrics(sector: str) -> dict
    -_retry_request(url: str, params: dict) -> Response
  }
}

package "DashboardController" #ECEFF1 {
  class DashboardController <<service>> {
    -client: ServiceClient
    +get_alerts_history(user: UserContext) -> list[dict]
    +get_kpi_summary(sector: str) -> dict
  }
}

' Внешние зависимости
package "ExtAlerting" #FFEBEE {
}
package "ExtTelemetry" #FFEBEE {
}

' ─── Потоки данных ───
AuthHandler --> RouteManager : авторизованный запрос
RouteManager --> DashboardController : вызов хендлера
DashboardController --> ServiceClient : запрос данных
ServiceClient --> ExtAlerting : GET /alerts (HTTPS)
ServiceClient --> ExtTelemetry : GET /metrics (HTTPS)
RouteManager --> WebSocketManager : push-уведомление

@enduml

---

## Почему выбрали асинхронную подписку через NATS

1. **Latency ≤ 5 сек на алерт**  
   Асинхронная доставка из NATS занимает ~1-5 мс. В Варианте Б каждый запрос к Alerting Service добавляет 50-500 мс на HTTP round-trip, что при пиковых нагрузках может нарушить NFR.

2. **Отказоустойчивость 99.95%**  
   При падении Alerting Service события накапливаются в NATS JetStream и доставляются при восстановлении. В Варианте Б падение сервиса = блокировка API Gateway на таймауте.

3. **Офлайн-режим**  
   NATS персистентен на диске фермы. События не теряются при обрыве связи до 10+ минут — соответствует требованию «синхронизация с задержкой до 10 минут».

4. **Расширяемость**  
   Новые потребители алертов (мобильное приложение, BI) просто подписываются на топик. Код API Gateway не меняется (принцип Open/Closed).

### Почему не выбрали синхронные HTTP-вызовы

| Причина | Детали |
|---|---|
| **Каскадные таймауты** | При падении Alerting Service синхронные `aiohttp`-вызовы блокируют `asyncio`-поток → задержка доставки алертов → нарушение NFR по latency. |
| **Дублирование функциональности** | Приходится писать retry, circuit breaker и кэш вручную. NATS JetStream даёт персистентность и гарантированную доставку «из коробки». |
| **Нет hot-reload** | Изменение правил роутинга или RBAC требует рестарта API Gateway — недопустимо для высокодоступной системы. |
| **Жёсткая связность** | API Gateway знает контракты Alerting/Telemetry сервисов. Любое изменение на стороне сервисов требует обновления Gateway. |


## Риски, ограничения, недостатки

| Описание | Варианты обхода |
|---|---|
| Требуется запуск NATS JetStream на ферме | NATS на Go, потребляет ~50-100 МБ RAM, не требует JVM/Zookeeper. Поставляется как один бинарник + systemd-юнит. |
| Python GIL может ограничивать I/O-потоки | Все сетевые операции вынесены в `asyncio`, WebSocket-менеджер работает в отдельном потоке. Для I/O-bound задач это стандартная практика. |
| Кривая обучения команде (pub/sub, WebSocket) | Шаблоны `NatsAlertSubscriber` и `WebSocketManager` вынесены в общий внутренний SDK + документация + примеры в репозитории. |
| Масштабирование соединений WebSocket | При >1000 одновременных сессий — горизонтальное масштабирование API Gateway + sticky sessions через nginx. |


## Соответствие нефункциональным требованиям

| NFR | Реализация в Варианте А |
|---|---|
| Latency ≤5 сек (алерты) | NATS pub/sub (~1-5 мс) + WebSocket push без polling |
| Работа офлайн | JetStream persistence на Edge + fallback-очередь в PostgreSQL |
| Отказоустойчивость 99.95% | Развязка через брокер, graceful degradation при падении сервисов |
| Расширяемость (новые метрики/роли) | Интерфейсы `IRouteHandler`, `IPermissionChecker`, подписка по топикам |
| Безопасность | JWT + OIDC валидация, RBAC на уровне ресурсов, TLS для всех каналов |