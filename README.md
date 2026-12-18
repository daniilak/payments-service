# Асинхронный процессинг платежей

API принимает платёж и сразу возвращает `202`. PostgreSQL хранит платёж, событие Outbox и состояние обработки. Один обработчик FastStream читает `payments.new`, эмулирует шлюз и отправляет подписанный HTTPS-webhook. Сервис не списывает реальные деньги.

**Стек** — Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0 с asyncpg, PostgreSQL 16, Alembic, RabbitMQ и FastStream.

## Запуск с нуля

Нужны Docker с Compose v2 и Python для генерации локальных секретов. Из корня репозитория выполните

```bash
python scripts/init_env.py
docker compose up -d --build --wait
docker compose ps -a
```

Скрипт создаёт `.env` из `.env.example` и генерирует отдельные ключи API и webhook, пароли БД и брокера. Существующий файл он оставляет без изменений. Можно заполнить шаблон вручную. Для Compose используйте логины и пароли из букв и цифр, поскольку они подставляются в URL. Переменные `DATABASE_URL` и `RABBITMQ_URL` в файле нужны для локального запуска без контейнеров.

Процесс `migrate` должен завершиться с кодом 0. API доступен на `127.0.0.1:8000`, RabbitMQ Management — на `127.0.0.1:15672`. Служебный HTTP-порт consumer доступен внутри сети Compose на `consumer:8001`. Для остановки с сохранением данных используйте `docker compose down`.

### Обновление старой установки

- Добавьте в существующий `.env` отдельный `WEBHOOK_SECRET` длиной от 32 символов. Для генерации подходит `python -c "import secrets; print(secrets.token_hex(32))"`. Храните секреты вне Git.
- Остановите приём новых платежей, дождитесь обработки старых событий, проверьте очереди повторов и DLQ. Сохраните резервную копию БД и необработанные сообщения перед заменой брокера. Начиная с этой версии RabbitMQ получает именованный том и постоянное имя узла.
- Старые classic-очереди несовместимы с параметрами quorum. При повторном использовании брокера подготовьте отдельный vhost либо пересоздайте **уже пустые** очереди. Изменение TTL и параметров существующих очередей также требует согласованного обновления топологии.
- Выполните `docker compose up -d --build --wait` и `docker compose exec api python -m alembic check`. Миграции выполняет отдельный процесс. Транзакционная блокировка PostgreSQL сериализует одновременные запуски Alembic.
- У старых платежей нет истории webhook. При повторной доставке старого сообщения с финальным статусом сервис пропустит шлюз и попытается уведомить получателя. Сверьте такие сообщения с журналом получателя.

## API

Все маршруты, в том числе `/health`, `/ready`, `/metrics`, `/openapi.json` и `/docs`, требуют заголовок `X-API-Key`. Передайте значение `API_KEY` из локального файла. Для Swagger UI сначала передайте заголовок при открытии страницы, затем используйте **Authorize** для запросов.

Пример для Bash после генерации `.env`. Для проверки успешной доставки замените адрес в примере своим публичным HTTPS-обработчиком. Домен `.invalid` позволяет проверить неудачную доставку.

```bash
API_KEY=$(sed -n 's/^API_KEY=//p' .env)
curl -i -X POST http://127.0.0.1:8000/api/v1/payments \
  -H "X-API-Key: $API_KEY" -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{"amount":"1000.50","currency":"RUB","description":"Заказ 42","metadata":{"order_id":"42"},"webhook_url":"https://merchant.invalid/hook"}'
```

```json
{"payment_id":"fbad4aab-b8f0-4be3-b94f-ffa235ca7723","status":"pending","created_at":"2026-12-18T12:00:00Z"}
```

Подставьте полученный UUID в запрос состояния

```bash
curl -H "X-API-Key: $API_KEY" http://127.0.0.1:8000/api/v1/payments/fbad4aab-b8f0-4be3-b94f-ffa235ca7723
```

В PowerShell создание и чтение можно проверить вместе

```powershell
$key = (Select-String -Path .env -Pattern '^API_KEY=').Line.Substring(8)
$url = "http://127.0.0.1:8000/api/v1/payments"
$headers = @{ "X-API-Key" = $key; "Idempotency-Key" = "order-43" }
$body = @{ amount = "1000.50"; currency = "RUB"; webhook_url = "https://merchant.invalid/hook" } | ConvertTo-Json
$p = Invoke-RestMethod -Method Post -Uri $url -Headers $headers -ContentType "application/json" -Body $body
Invoke-RestMethod -Uri "$url/$($p.payment_id)" -Headers $headers
```

| Условие | Результат |
| --- | --- |
| Новый `Idempotency-Key` или повтор с теми же данными | `202`, один и тот же UUID и актуальный статус |
| Тот же ключ с другими данными | `409` |
| Неверный, повторный или отсутствующий ключ API | `401` |
| Некорректные поля, UUID или заголовок идемпотентности | `422` |
| Неизвестный платёж | `404` |

Сумма от `0.01` до `9999999999999999.99` принимается строкой или JSON-числом. Строка сохраняет точность и на стороне клиента. Сервис читает дробные числа сразу в `Decimal`, отклоняет лишние знаки и хранит сумму в `NUMERIC(18,2)`. В GET и webhook сумма всегда строка. Валюты — RUB, USD и EUR.

Ключ идемпотентности содержит от 1 до 255 символов и не может состоять из пробелов. По умолчанию `description` — пустая строка, `metadata` — пустой объект. Описание ограничено 1000 символами, вложенность метаданных — 64 уровнями. Дробные числа в метаданных должны сохранять значение при преобразовании стандартным JSON-кодеком. Неизвестные поля запроса, повторяющиеся JSON-ключи и явный `null` для описания или метаданных отклоняются.

## Гарантии и восстановление

| Этап | Что происходит при отказе |
| --- | --- |
| Приём | В одной транзакции создаются платёж и запись Outbox. Конкурирующие запросы разрешаются через уникальный ключ и `INSERT … ON CONFLICT`. Ошибка сохранения события откатывает платёж. |
| Публикация | Воркер получает запись через `SKIP LOCKED` и фиксирует временное владение. Отправка идёт вне транзакции с `mandatory` и publisher confirms. Только владелец действующего токена отмечает публикацию. После сбоя просроченную запись подхватит другой воркер. |
| Шлюз | Решение эмулятора привязано к UUID. До ожидания в БД сохраняются исход и время готовности. После перезапуска воркер продолжает ожидание или фиксирует результат. По умолчанию задержка 2–5 секунд, вероятность успеха 90%. |
| Уведомление | Статус меняется один раз из `pending` в `succeeded` или `failed`. Отправка HTTP начинается после фиксации. Состояние доставки хранится отдельно в `processing`. Сбой webhook не меняет результат платежа. |

Публикация из Outbox и обработка сообщения имеют разные лимиты. У Outbox по умолчанию 10 попыток с паузами от 1 до 300 секунд. Повреждённые и исчерпавшие попытки события остаются в таблице с `failed_at` и `last_error`. Они не мешают остальным. Опубликованные записи удаляются порциями через 7 дней.

В RabbitMQ предусмотрены **три попытки всего**. Временные ошибки сети, HTTP 408, 425, 429 и 5xx приводят к повторам через 1 и 2 секунды. Воркер подтверждает исходное сообщение только после успеха или подтверждения публикации повтора. Некорректное сообщение, постоянная ошибка, исчерпание лимита или отказ публикации повтора приводят к `reject(requeue=False)` и маршрутизации через DLX в `payments.dlq`. Для разрывов соединения у основной quorum-очереди есть отдельный лимит повторных доставок. Время владения должно превышать таймаут соответствующей операции.

**Возможна повторная доставка.** Сбой между подтверждением брокера и записью в БД может породить дубликат события. Токен владения и состояние обработки защищают платёж. Если получатель принял webhook, а воркер упал до отметки `delivered`, запрос может повториться. Получателю нужно фиксировать UUID и свой бизнес-эффект атомарно. Реальному платёжному провайдеру также потребуется передавать стабильный ключ операции и сверять исход при неопределённом ответе.

## Проверка webhook

Разрешены публичные HTTPS-адреса без credentials и фрагмента. Перед каждой попыткой воркер проверяет все адреса DNS, подключается к проверенному IP и сохраняет исходный Host и TLS SNI. Редиректы и прокси из окружения отключены. Для развёртывания в частной сети дополнительно ограничьте исходящий трафик на сетевом уровне.

Тело содержит `payment_id`, `status`, `amount`, `currency`, `processed_at`. Заголовок `Idempotency-Key` равен UUID платежа. Подпись проверяется по исходным байтам до разбора JSON. Пример с окном допустимого времени в пять минут

```python
import hmac
import time

def valid_signature(headers, raw_body: bytes, secret: str) -> bool:
    timestamp = headers.get("X-Webhook-Timestamp", "")
    if not timestamp.isascii() or not timestamp.isdigit() or len(timestamp) > 12:
        return False
    if abs(time.time() - int(timestamp)) > 300:
        return False
    data = timestamp.encode("ascii") + b"." + raw_body
    expected = "sha256=" + hmac.digest(secret.encode(), data, "sha256").hex()
    return hmac.compare_digest(expected.encode(), headers.get("X-Webhook-Signature", "").encode())
```

После проверки сверьте `Idempotency-Key` с подписанным `payment_id`. Подтверждайте уже обработанный UUID ответом 2xx без повторения бизнес-операции.

## Наблюдение и диагностика

- `/health` показывает, что процесс отвечает. `/ready` проверяет доступность БД и актуальность схемы. Consumer дополнительно проверяет подключение RabbitMQ и недавний проход Outbox. При сбое возвращается `503`. API продолжает принимать платежи при недоступном брокере, пока доступна БД.
- `/metrics` в формате Prometheus содержит счётчики HTTP и время ответа по шаблонам маршрутов. На API отслеживайте `payments_outbox_pending`, `payments_outbox_failed`, `payments_outbox_age_seconds` и `payments_webhooks`. На consumer — `payments_queue_ready`, `payments_relay_errors_total` и `payments_relay_timestamp_seconds`. Значение `payments_collection_up 0` означает, что собрать данные о зависимостях не удалось.
- Начните проверку с `docker compose logs --tail 100 consumer` и `docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers`. Сопоставьте `correlation_id` с UUID события, а `payment_id` — с записью `processing`.
- После исправления причины сбоя конкретное изолированное событие можно вернуть в работу параметризованным запросом ниже. Проверьте содержимое `payload` и укажите UUID события в `:event_id`.

```sql
UPDATE outbox
SET attempts = 0, failed_at = NULL, last_error = NULL, next_attempt_at = now()
WHERE id = :event_id AND failed_at IS NOT NULL AND published_at IS NULL
RETURNING id, aggregate_id;
```

Для сообщений DLQ сначала сверяйте статусы с получателем. Не переотправляйте всю очередь. Состояние `delivered` блокирует повторную отправку, `rejected` требует ручного решения. Для согласованного повтора недоставленного webhook после устранения причины сбросьте только его состояние и счётчик в `pending` и `0` при отсутствии активной аренды. Повторите исходное событие с тем же UUID и `x-attempt=1`, сохранив финальный статус платежа. Удаляйте исходную запись DLQ после подтверждения публикации.

## Разработка и проверки

Фабрики `app.main.create_app` и `app.worker.create_worker` собирают зависимости отдельно для каждого экземпляра. В `app/view` находятся HTTP и AMQP, в `app/presenter` — сценарии и интерфейсы, в `app/model` — модели и реализация хранилищ. Для запуска отдельных процессов используйте `python -m app.entrypoint migrate`, затем роли `api` и `consumer` в разных терминалах.

В виртуальном окружении Python 3.12 установите зависимости и запустите проверки

```bash
python -m pip install -r requirements.txt -r requirements-dev.txt
ruff check app alembic tests scripts
ruff format --check app alembic tests scripts
python -m mypy app
python -m pytest -q
```

Без `TEST_DATABASE_URL` и `TEST_RABBITMQ_URL` соответствующие интеграционные проверки пропускаются. Для полного прогона на отдельном локальном стенде после `scripts/init_env.py` и запуска Compose используйте

```bash
export TEST_DATABASE_URL=$(sed -n 's/^DATABASE_URL=//p' .env)
export TEST_RABBITMQ_URL=$(sed -n 's/^RABBITMQ_URL=//p' .env)
python -m pytest -q
```

```powershell
$env:TEST_DATABASE_URL = (Select-String -Path .env -Pattern '^DATABASE_URL=').Line.Split('=', 2)[1]
$env:TEST_RABBITMQ_URL = (Select-String -Path .env -Pattern '^RABBITMQ_URL=').Line.Split('=', 2)[1]
python -m pytest -q
```

Тесты создают и удаляют собственные схемы PostgreSQL и очереди с уникальными именами. Не направляйте их на рабочую инфраструктуру. Сквозной тест использует локальный TLS-сервер с временным сертификатом и проверяет два ответа 503, завершающий 204 и HMAC на каждом запросе. GitHub Actions запускает Compose с двумя consumer, сверяет Alembic с ORM и выполняет полный набор тестов.
