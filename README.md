# Асинхронное взаимодействие. Очереди

FastAPI принимает задачу через `POST /jobs` и отправляет её в очередь `tasks`.
Обработчик ждёт 3 секунды, считает слова и символы и отправляет событие
`JobCompleted` с полями `id`, `result` и `completedAt` в очередь `results`.
API сохраняет результат в памяти.

## Запуск из корня проекта

```sh
docker compose up
```

## Отправить задачу

```sh
curl -i http://localhost:8000/jobs -H 'Content-Type: application/json' -d '{"text":"hello world"}'
```

API возвращает `HTTP/1.1 202 Accepted` и `{"id":"<id>","status":"ACCEPTED"}`.
Код 202 означает, что задача поставлена в очередь (запрос не ждёт выполнения)

## Получить задачу

Примерно через 3 секунды можно выполнять команду с UUID задачи.

```sh
curl 'http://localhost:8000/jobs/<id>'
```

```json
{
  "id": "<id>",
  "result": {
    "words": 2,
    "characters": 11
  },
  "completedAt": "<время в UTC>",
  "status": "DONE"
}
```

До завершения GET возвращает `status`=`ACCEPTED`, после `DONE`.

В [RabbitMQ Management](http://localhost:15672/#/queues) можно войти под `jobs` с паролем `jobs`.

Во вкладке **Queues and Streams** видны `tasks` и `results`.

![Очереди tasks и results в RabbitMQ Management](rabbitmq-queues.png)

## Повторная доставка

Сервис B отправляет `ack` после подтверждения публикации результата.
Если B упадёт до `ack`, RabbitMQ вернёт задачу в очередь (at-least-once).
Повторный подсчёт безопасен, API сохраняет только первый результат для каждого `id`.

Запуск B с паузой перед `ack`:

```sh
ACK_DELAY_SECONDS=30 docker compose up -d --force-recreate service-b
docker compose logs -f service-b
```

Отправьте задачу из другого терминала. В течение 30 секунд после строки `result published, before ack`:

```sh
docker compose kill -s SIGKILL service-b
docker compose start service-b
docker compose logs -f service-b
```

В логах появится тот же `id` с `redelivered=True`, GET вернёт прежний `completedAt`.
