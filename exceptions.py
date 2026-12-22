class PredictionError(Exception):
    """Ошибка бизнес-логики предсказания. Обработчик переводит её в статус 500."""


class ServiceUnavailableError(Exception):
    """Временная недоступность зависимости: пул БД занят или модель не ответила."""


class ModelError(Exception):
    """Модель вернула ошибку предсказания."""


class ModelTimeoutError(Exception):
    """Модель не уложилась в MODEL_TIMEOUT_S."""
