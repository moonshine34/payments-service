# Payments Service

Асинхронный микросервис процессинга платежей: принимает запрос на оплату,
обрабатывает его через эмулированный платёжный шлюз и уведомляет клиента
о результате через webhook.

## Стек

- **FastAPI** + **Pydantic v2** - HTTP API
- **SQLAlchemy 2.0** (async, `asyncpg`) - доступ к данным
- **PostgreSQL** - хранилище
- **RabbitMQ** + **FastStream** - брокер сообщений
- **Alembic** - миграции
- **Docker / docker-compose** - окружение
- **uv** - управление зависимостями (`pyproject.toml` + `uv.lock`)

## Архитектура

```
Client -> POST /payments -> API -> INSERT payment + INSERT outbox (одна транзакция)
                                          |
                                     PostgreSQL
                                          |
                            outbox relay опрашивает outbox_events
                                          |
                                      RabbitMQ (payments.new)
                                          |
                                      Consumer:
                                      1. эмуляция шлюза (2-5с, 90/10)
                                      2. UPDATE payments.status
                                      3. webhook POST (retry)
                                      при ошибке -> retry-очередь -> DLQ после 3 попыток
```

### Transactional outbox

`POST /api/v1/payments` не публикует сообщение в RabbitMQ напрямую. Так
можно было бы потерять событие, если брокер недоступен в момент запроса
(или наоборот, опубликовать его, а сам платёж не сохранить). Вместо этого
в одной транзакции создаются две строки: платёж в `payments` со статусом
`pending` и событие в `outbox_events`.

Публикацией занимается отдельный процесс, outbox relay
(`app/broker/publisher.py`), запущенный фоновой задачей внутри API при
старте. Он опрашивает `outbox_events` (`SELECT ... FOR UPDATE SKIP LOCKED`, безопасно при нескольких репликах API), публикует неотправленные
события в RabbitMQ и проставляет `published_at`. Если брокер недоступен,
событие просто остаётся неопубликованным до следующего цикла опроса
(интервал задаётся `OUTBOX_POLL_INTERVAL_SECONDS`, по умолчанию 0.5с).

### Идемпотентность

На уровне API: заголовок `Idempotency-Key` обязателен при создании
платежа, ключ уникален в БД (`ix_payments_idempotency_key`). Повторный
запрос с тем же ключом возвращает уже существующий платёж вместо
создания дубликата (`app/services/payment_service.py`).

На уровне consumer'а: обработка сообщения переживает повторную доставку.
Эмуляция шлюза выполняется только пока `payment.status == pending` (после
первого прогона статус меняется на `succeeded`/`failed`, и повторная
доставка сообщения этот шаг просто пропустит). Webhook отправляется
только если `notified_at IS NULL`. При retry заново выполняются только
реально незавершённые шаги.

### Retry и Dead Letter Queue

Два разных уровня retry.

Webhook-доставка (`app/services/webhook_service.py`) - быстрые повторы
через `tenacity` с экспоненциальной задержкой внутри одной попытки
обработки сообщения, на случай короткого сетевого сбоя при вызове
клиентского `webhook_url`.

Обработка сообщения целиком - если какой-то шаг не удался (включая
случай, когда webhook так и не доставился после своих внутренних
попыток), это уже считается ошибкой обработки сообщения. Сделано вручную
поверх обычных очередей RabbitMQ, без сторонних плагинов, потому что
`basic.publish` не поддерживает отложенную доставку из коробки:

```
payments.exchange (topic)  -> payments.new              (слушает consumer)
payments.retry.exchange    -> payments.new.retry.1 (TTL 2s)
                            -> payments.new.retry.2 (TTL 4s)
                            -> payments.new.retry.3 (TTL 8s)
                               (после TTL сообщение дедлеттерится обратно в payments.new)
payments.dlx.exchange      -> payments.new.dlq          (финал, попытки исчерпаны)
```

При ошибке обработчик увеличивает заголовок `x-retry-count` и публикует
сообщение в очередь нужного уровня. У этой очереди нет потребителей, она
просто ждёт истечения TTL, после чего RabbitMQ сам возвращает сообщение в
`payments.new`. Так получается отложенный retry с экспоненциальной
задержкой без плагина вроде `delayed-message-exchange`. После 3 неудачных
попыток сообщение уходит напрямую в `payments.dlx.exchange` и дальше не
обрабатывается.

Подписчик использует `ack_policy=ACK_FIRST` (подтверждение сразу при
получении) - брокер вообще не участвует в retry, этим полностью занимается
код обработчика. Обычный `nack`/`requeue` не даёт управлять задержкой и не
поддерживает backoff, поэтому retry/DLQ сделаны руками.

## Структура проекта

Обычная слоистая структура для FastAPI: конфигурация и инфраструктура
(`core`, `db`) отдельно от предметной области (`models`, `schemas`), та -
отдельно от HTTP-слоя (`api`) и фоновых процессов (`broker`, `worker`).
`services` не знает ни про FastAPI, ни про транспорт, его вызывают и
эндпоинты, и consumer.

```
app/
  core/
    config.py                настройки (pydantic-settings)
    security.py               проверка X-API-Key
  db/
    base.py                   Base для моделей
    session.py                async engine + фабрика сессий
  models/
    payment.py                Payment, Currency, PaymentStatus
    outbox.py                 OutboxEvent
  schemas/
    payment.py                Pydantic-схемы запросов/ответов
  api/
    deps.py                   общие зависимости
    v1/
      api.py                  сборка роутеров v1
      endpoints/
        payments.py           эндпоинты платежей
  services/
    payment_service.py        создание/чтение платежа + outbox
    gateway.py                 эмуляция шлюза
    webhook_service.py         доставка webhook с retry
  broker/
    topology.py                обменники/очереди/DLQ
    publisher.py                outbox relay
  worker/
    consumer.py                 consumer RabbitMQ
  main.py                       FastAPI app + lifespan
migrations/                     Alembic
scripts/mock_webhook_server.py  тестовый приёмник webhook'ов
tests/                          pytest
```

## Быстрый старт (Docker)

```bash
cp .env.example .env
# ОБЯЗАТЕЛЬНО задайте API_KEY в .env - сервис не стартует с пустым или
# дефолтным ключом. Сгенерировать: openssl rand -hex 32

docker compose up --build
```

Поднимутся `postgres`, `rabbitmq`, разовый `migrate` (применяет миграции и
завершается), `api` (http://localhost:8000) и `consumer`. RabbitMQ
Management UI на http://localhost:15672 (guest/guest по умолчанию).

Проверка:

```bash
curl http://localhost:8000/health
```

## Примеры запросов

Все эндпоинты требуют заголовок `X-API-Key` (значение из `.env`). Пустой
или дефолтный ключ-заглушка отклоняется на старте, задайте свой.

### Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-123" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "150.00",
    "currency": "RUB",
    "description": "Order #123",
    "metadata": {"order_id": "123", "customer_id": "u-42"},
    "webhook_url": "http://host.docker.internal:9000/webhook"
  }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "pending",
  "created_at": "2026-07-14T12:00:00Z"
}
```

Повторный запрос с тем же `Idempotency-Key` (даже с другим телом) вернёт
тот же `payment_id` вместо нового платежа.

### Получение статуса платежа

```bash
curl http://localhost:8000/api/v1/payments/3fa85f64-5717-4562-b3fc-2c963f66afa6 \
  -H "X-API-Key: $API_KEY"
```

```json
{
  "payment_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "amount": "150.00",
  "currency": "RUB",
  "description": "Order #123",
  "metadata": {"order_id": "123", "customer_id": "u-42"},
  "status": "succeeded",
  "error_message": null,
  "webhook_url": "http://host.docker.internal:9000/webhook",
  "idempotency_key": "order-123",
  "created_at": "2026-07-14T12:00:00Z",
  "processed_at": "2026-07-14T12:00:03Z"
}
```

### Проверка webhook'ов локально

Consumer работает в контейнере, поэтому `localhost` в `webhook_url` будет
указывать на сам контейнер, а не на хост. Поднимите тестовый приёмник на
хосте и используйте `http://host.docker.internal:<port>/webhook` (Docker
Desktop, Windows/Mac).

Важно: по умолчанию включена SSRF-защита - `webhook_url` во внутреннюю
сеть (localhost, приватные IP, `host.docker.internal`) отклоняется. Для
локальной проверки webhook выставьте `WEBHOOK_ALLOW_PRIVATE_NETWORKS=true`
в `.env` (только для разработки, не для прода):

```bash
python scripts/mock_webhook_server.py 9000
```

Сервер печатает в консоль тело каждого полученного webhook'а.

## Переменные окружения

См. `.env.example`. Основные:

| Переменная     | Назначение                              |
| -------------- | ---------------------------------------- |
| `DATABASE_URL` | строка подключения к Postgres            |
| `RABBITMQ_URL` | строка подключения к RabbitMQ            |
| `API_KEY`      | **обязательный** статический ключ для `X-API-Key` (без дефолта) |
| `WEBHOOK_ALLOW_PRIVATE_NETWORKS` | разрешить `webhook_url` во внутреннюю сеть (по умолчанию `false`, только для локальной разработки) |

Остальные параметры (задержки шлюза, тайминги retry, интервал опроса
outbox) - в `app/core/config.py`, переопределяются переменными окружения
того же имени в верхнем регистре.

## Локальная разработка без Docker

Управление зависимостями через [uv](https://github.com/astral-sh/uv) -
`pyproject.toml` + `uv.lock`, отдельный `pip install` не нужен.

```bash
uv sync --group dev  # создаст .venv и поставит всё, включая dev-инструменты

# нужны локальные Postgres и RabbitMQ, либо docker compose up postgres rabbitmq
export DATABASE_URL=postgresql+asyncpg://payments:payments@localhost:5432/payments
export RABBITMQ_URL=amqp://guest:guest@localhost:5672/
export API_KEY=dev-key

uv run alembic upgrade head
uv run uvicorn app.main:app --reload            # API
uv run faststream run app.worker.consumer:app   # consumer, в отдельном терминале
```

## Тесты

```bash
uv run pytest
```

Тесты покрывают HTTP-слой и сервис платежей (создание, идемпотентность,
чтение, валидацию) на FastAPI + SQLite in-memory, без Docker.

Брокерная часть (`app/broker`, `app/worker`) проверена вживую через
`docker compose up --build`. Очереди и обменники поднимаются как задумано,
платёж доходит от API через outbox и RabbitMQ до consumer'а и дальше до
webhook, идемпотентность по `Idempotency-Key` подтверждена повторным
запросом с другим телом.

## Качество кода

Конфигурация в `pyproject.toml`.

```bash
uv run ruff check .      # линтер
uv run ruff format .     # форматирование
uv run mypy app          # проверка типов
```

## Известные ограничения

- Idempotency-Key не проверяет совпадение тела повторного запроса с
  первым, просто отдаёт существующий платёж. В проде сюда обычно
  добавляют сравнение хэша тела и 422 при расхождении - здесь это
  осознанно упрощено.
- Outbox relay работает фоновой задачей внутри API-процесса, а не
  отдельным сервисом - для такой нагрузки отдельный процесс избыточен.
  Логика уже изолирована в `app/broker/publisher.py`, вынести в отдельный
  контейнер можно без изменений в коде.
- DLQ только накапливает сообщения, разборки оттуда (dashboard, replay)
  нет - для ручного разбора хватает RabbitMQ Management UI.

## Исходное задание

Текст тестового задания - в `assignment/task.pdf`.
