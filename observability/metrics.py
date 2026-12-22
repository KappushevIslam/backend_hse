from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "HTTP-запросы по методу, шаблону маршрута и статусу",
    ["method", "path", "status"],
)
# Бакеты покрывают ответ из кэша за миллисекунды, работу модели до 6 секунд и таймаут 3 секунды.
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "Длительность HTTP-запроса по методу и шаблону маршрута",
    ["method", "path"],
    # Бакеты покрывают ответ из кэша за миллисекунды, работу модели до 6 секунд и таймаут 3 секунды.
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 6, 8, 10),
)
HTTP_SUCCESSFUL_REQUEST_DURATION_SECONDS = Histogram(
    "http_successful_request_duration_seconds",
    "Длительность успешного (2xx) HTTP-запроса по методу и шаблону маршрута",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 6, 8, 10),
)
HTTP_IN_FLIGHT_REQUESTS = Gauge(
    "http_in_flight_requests", "Запросы, которые сейчас обрабатываются"
)
MODEL_PREDICTIONS_TOTAL = Counter(
    "model_predictions_total", "Итоги вызовов модели", ["result"]
)
MODEL_IN_FLIGHT = Gauge(
    "model_in_flight", "Вызовы модели, выполняющиеся прямо сейчас"
)
MODEL_REJECTED_TOTAL = Counter(
    "model_rejected_total", "Вызовы модели, отклонённые из-за занятого bulkhead"
)
# Бакеты от быстрых ответов кэша (0.05 с) до работы модели 6 с и таймаута 3 с.
MODEL_PREDICTION_DURATION_SECONDS = Histogram(
    "model_prediction_duration_seconds",
    "Длительность вызова модели",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 6, 8, 10),
)
CACHE_REQUESTS_TOTAL = Counter("cache_requests_total", "Обращения к кэшу", ["result"])
MODERATION_MESSAGES_TOTAL = Counter(
    "moderation_messages_total", "Обработанные сообщения воркера", ["status"]
)
MODERATION_RETRIES_TOTAL = Counter(
    "moderation_retries_total", "Повторы временных ошибок модерации"
)
MODERATION_DLQ_TOTAL = Counter(
    "moderation_dlq_total", "Сообщения, отправленные в DLQ"
)
# Задача с кэшем завершается доли секунды, с холодной моделью до 6 с, с ретраями до минуты.
MODERATION_TASK_E2E_SECONDS = Histogram(
    "moderation_task_e2e_seconds",
    "Время от создания задачи до сохранения результата",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 20, 30, 60, 120),
)
OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Число неотправленных строк outbox")
OUTBOX_OLDEST_UNPUBLISHED_AGE_SECONDS = Gauge(
    "outbox_oldest_unpublished_age_seconds", "Возраст самой старой неотправленной строки"
)
