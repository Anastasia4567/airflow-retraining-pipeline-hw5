## Уведомление о деплое (Telegram)
После успешного выполнения `deploy_model` выполняется задача `notify_success`.
Она отправляет HTTP POST запрос в Telegram Bot API `sendMessage`.
В тексте уведомления подставляются:
- версия модели из переменной окружения `MODEL_VERSION`,
- значение метрики качества из XCom (пишется на шаге `evaluate_model`),
- информация о DAG/run.
