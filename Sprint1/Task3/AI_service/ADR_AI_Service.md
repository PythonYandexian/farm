# АгроТех Х — AI Inference Service (C4 - Уровень кода)

## Асинхронная публикация через NATS

### Диаграмма классов

@startuml
!theme plain
title AI Inference Service — Классы реализации (Вариант Б)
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
package "RTSPIngestor" #E3F2FD {
  class RTSPIngestor <<service>> {
    -cameras: dict[str, CameraConfig]
    +start() -> None
    +get_frame(camera_id: str) -> np.ndarray
  }
}

package "VideoPipeline" #E8F5E9 {
  class VideoPipeline <<service>> {
    -preprocessor: ImagePreprocessor
    +process_frame(frame: np.ndarray) -> Tensor
  }
  class ImagePreprocessor <<component>> {
    +process(frame: np.ndarray) -> Tensor
  }
  VideoPipeline o-- ImagePreprocessor
}

package "InferenceEngine" #FFF3E0 {
  class InferenceEngine <<service>> {
    -model: ONNXModel
    +load_model(path: str) -> None
    +predict(tensor: Tensor) -> list[Detection]
    +classify(detections: list[Detection]) -> Incident | None
  }
  class Incident <<entity>> {
    +camera_id: str
    +incident_type: str
    +timestamp: float
    +to_dict() -> dict
  }
  InferenceEngine ..> Incident : создаёт
}

package "StreamClient" #F3E5F5 {
  class StreamClient <<client>> {
    -endpoint: str
    -timeout: float
    -session: aiohttp.ClientSession
    +send_incident(incident: Incident) -> bool
    -_retry_request(request: Callable) -> Response
  }
}

package "StorageManager" #ECEFF1 {
  class StorageManager <<service>> {
    -base_path: str
    +save_clip(camera_id: str, frames: list, incident: Incident) -> str
  }
}

' Внешний сервис (корректный синтаксис)
package "ExtStreaming"  #FFEBEE {
  
  }

' ─── Потоки данных ───
RTSPIngestor --> VideoPipeline : frame
VideoPipeline --> InferenceEngine : tensor
InferenceEngine --> StreamClient : Incident
InferenceEngine --> StorageManager : frames
StreamClient --> ExtStreaming : POST /events (HTTPS)

@enduml@enduml

### Ключевые классы и их роль

| Класс | Ответственность | Почему так |
|---|---|---|
| `RTSPIngestor` | Захват и декодирование видео с камер | Изолирует работу с сетью/декодером, позволяет параллельный захват с нескольких камер |
| `VideoPipeline` | Сэмплирование + препроцессинг кадров | Разделяет бизнес-логику (что обрабатывать) и техническую (как) |
| `InferenceEngine` | Запуск модели + классификация инцидентов | Единая точка входа для ML-логики, легко тестировать моками |
| `NatsPublisher` | Публикация событий в NATS с идемпотентностью | Вынесен отдельно, чтобы не смешивать бизнес-логику с инфраструктурой |
| `StorageManager` | Локальное архивирование ключевых кадров | Отвечает за ротацию и экономию места на Edge |
| `ConfigLoader` | Hot-reload конфигов и моделей | Закрывает требование партнёров на обновление моделей без простоя |

---

## Синхронный HTTP-вызов

### Диаграмма классов

@startuml
!theme plain
title AI Inference Service — Классы реализации (Вариант Б)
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
package "RTSPIngestor" #E3F2FD {
  class RTSPIngestor <<service>> {
    -cameras: dict[str, CameraConfig]
    +start() -> None
    +get_frame(camera_id: str) -> np.ndarray
  }
}

package "VideoPipeline" #E8F5E9 {
  class VideoPipeline <<service>> {
    -preprocessor: ImagePreprocessor
    +process_frame(frame: np.ndarray) -> Tensor
  }
  class ImagePreprocessor <<component>> {
    +process(frame: np.ndarray) -> Tensor
  }
  VideoPipeline o-- ImagePreprocessor
}

package "InferenceEngine" #FFF3E0 {
  class InferenceEngine <<service>> {
    -model: ONNXModel
    +load_model(path: str) -> None
    +predict(tensor: Tensor) -> list[Detection]
    +classify(detections: list[Detection]) -> Incident | None
  }
  class Incident <<entity>> {
    +camera_id: str
    +incident_type: str
    +timestamp: float
    +to_dict() -> dict
  }
  InferenceEngine ..> Incident : создаёт
}

package "StreamClient" #F3E5F5 {
  class StreamClient <<client>> {
    -endpoint: str
    -timeout: float
    -session: aiohttp.ClientSession
    +send_incident(incident: Incident) -> bool
    -_retry_request(request: Callable) -> Response
  }
}

package "StorageManager" #ECEFF1 {
  class StorageManager <<service>> {
    -base_path: str
    +save_clip(camera_id: str, frames: list, incident: Incident) -> str
  }
}

' Внешний сервис (корректный синтаксис)
package "ExtStreaming"  #FFEBEE {
  
  }


' ─── Потоки данных ───
RTSPIngestor --> VideoPipeline : frame
VideoPipeline --> InferenceEngine : tensor
InferenceEngine --> StreamClient : Incident
InferenceEngine --> StorageManager : frames
StreamClient --> ExtStreaming : POST /events (HTTPS)

@enduml

### Отличия от Варианта А
- Нет `NatsPublisher` → вместо него `StreamClient` с синхронным `aiohttp`-вызовом.
- Нет `ConfigLoader` с hot-reload → модели загружаются при старте, обновление требует рестарта.
- Нет `IdempotencyKeyGen` → идемпотентность должна реализовываться на стороне приёмника.
- Упрощён `VideoPipeline` → нет батчинга тензоров, обработка по одному кадру.

---

## Почему выбрали асинхронную публикацю через NATS

1. **Latency ≤ 5 сек на алерт**  
   Асинхронная публикация в NATS занимает миллисекунды. Пайплайн не блокируется на сетевых вызовах, что критично при пиковых нагрузках (несколько инцидентов одновременно).

2. **Отказоустойчивость 99.95%**  
   При падении любого консьюмера (Alerting Service, Sync Service) события накапливаются в NATS JetStream и доставляются при восстановлении. Каскадные сбои исключены.

3. **Офлайн-режим**  
   NATS персистентен на диске фермы. Данные не теряются при обрыве связи до 10+ минут — соответствует требованию «синхронизация с задержкой до 10 минут».

4. **Расширяемость**  
   Новые метрики или потребители добавляются подпиской на топик. Код AI Service не меняется (принцип Open/Closed).

### Почему не выбрали синхронный HTTP-вызов

| Причина | Детали |
|---|---|
| **Каскадные таймауты** | При падении Streaming Service синхронные `aiohttp`-вызовы блокируют `asyncio`-поток → пропуск кадров → нарушение NFR по latency. |
| **Дублирование функциональности** | Приходится писать retry, circuit breaker и fallback-очередь вручную. NATS JetStream даёт это «из коробки». |
| **Нет hot-reload** | Для MVP с партнёрскими моделями рестарт сервиса = слепая зона в мониторинге (пропуск инцидентов). |
| **Риск потери данных** | Fallback-очередь в SQLite/PostgreSQL ограничена дисковым пространством и сложна в ротации. JetStream оптимизирован именно для edge-буферизации. |


## Риски, ограничения, недостатки

| Описание | Варианты обхода |
|---|---|
| Требуется запуск NATS JetStream на ферме | NATS на Go, потребляет ~50-100 МБ RAM, не требует JVM/Zookeeper. Поставляется как один бинарник + systemd-юнит. |
| Python GIL может ограничивать CPU-потоки | Инференс вынесен в отдельный процесс (`multiprocessing`), I/O-операции — в `asyncio`. Для ML-пайплайнов это стандартная практика. |
| Кривая обучения команде (pub/sub, идемпотентность) | Шаблоны `NatsPublisher` и `ConfigLoader` вынесены в общий внутренний SDK + документация + примеры в репозитории. |

## Соответствие нефункциональным требованиям

| NFR | Реализация в Варианте А |
|---|---|
| Latency ≤5 сек (алерты) | Батчинг 50 мс + GPU-инференс ~30 мс + async NATS pub (~1-5 мс) |
| Миллисекунды (видео) | OpenCV/FFmpeg + asyncio-пайплайн + ring-buffer кадров |
| Работа офлайн | JetStream persistence на Edge + отсутствие синхронных блокировок |
| Отказоустойчивость 99.95% | Развязка продюсер/консьюмер, graceful degradation при падении сервисов |
| Расширяемость | Интерфейсы `IPreprocessor`, `IModelRunner`, подписка по топикам |