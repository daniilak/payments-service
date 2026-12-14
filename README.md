# Сервис процессинга платежей

Сервис принимает оплату, сохраняет платёж и outbox одной транзакцией, публикует событие в RabbitMQ и асинхронно проводит его через эмуляцию шлюза. Результат уходит на `webhook_url`.

Секреты задаются только в локальном файле `.env`. В репозитории их нет.

```bash
copy .env.example .env
```

Заполните в `.env` `API_KEY`, пользователя и пароль Postgres, пользователя и пароль RabbitMQ, а также `DATABASE_URL` и `RABBITMQ_URL`. Остальные значения уже соответствуют заданию и меняются там же: пауза шлюза, вероятность успеха, таймаут webhook, число попыток и TTL повторов.

```bash
docker compose up --build
```

API: `http://localhost:8000`. Документация: `http://localhost:8000/docs`. Порт берётся из `API_PORT`. Панель RabbitMQ слушает `RABBITMQ_MANAGEMENT_PORT`.

## Создание платежа

В командной строке ключ читается из окружения, в файл с примером он не подставляется.

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: order-42" \
  -d "{\"amount\":\"1000.50\",\"currency\":\"RUB\",\"description\":\"Оплата заказа\",\"metadata\":{\"order_id\":\"42\"},\"webhook_url\":\"https://httpbin.org/post\"}"
```

Ответ `202 Accepted` содержит `payment_id`, `status` и `created_at`.

Повтор с тем же `Idempotency-Key` и тем же телом снова возвращает `202` и исходный платёж. Другое тело с тем же ключом возвращает `409`. Без ключа или с неверным ключом — `401`. Ошибка формы — `422`.

PowerShell:

```powershell
$body = @{
  amount = "1000.50"
  currency = "RUB"
  description = "Оплата заказа"
  metadata = @{ order_id = "42" }
  webhook_url = "https://httpbin.org/post"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/v1/payments `
  -Headers @{ "X-API-Key" = $env:API_KEY; "Idempotency-Key" = "order-42" } `
  -ContentType "application/json; charset=utf-8" `
  -Body $body
```

## Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> -H "X-API-Key: $API_KEY"
```

Сразу после создания статус `pending`. Через несколько секунд он становится `succeeded` или `failed`. Сумма в JSON — строка.

```powershell
Invoke-RestMethod -Uri http://localhost:8000/api/v1/payments/<payment_id> -Headers @{ "X-API-Key" = $env:API_KEY }
```

Ошибка webhook не меняет уже записанный статус. Сообщение ждёт в очередях повтора и после последней неудачи попадает в DLQ. Имена очередей, паузы и вероятность успеха задаются в `.env`.

Тесты:

```bash
pytest
```
