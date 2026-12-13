# Асинхронный подсчёт слов и символов

Сервис A принимает текст через FastAPI, воркер B считает слова и символы.
Сервисы обмениваются сообщениями через RabbitMQ и хранят состояние в отдельных базах PostgreSQL.

## Запуск и проверка

`docker compose up --build` из корня проекта, отправить задачу и подставить UUID из ответа в GET.

```sh
curl -i http://localhost:8000/jobs -H 'Content-Type: application/json' -d '{"text":"hello world"}'
curl 'http://localhost:8000/jobs/<id>'
```

POST возвращает `202 Accepted` с `id` и статусом `ACCEPTED`.
Через несколько секунд GET показывает `DONE`, `completedAt` и результат, например `{"words":2,"characters":11}`.

Очереди `tasks` и `results` видны в [RabbitMQ Management](http://localhost:15672/#/queues) под логином и паролем `jobs`.
[Скриншот очередей](rabbitmq-queues.png)

### Тесты

Четыре теста используют PostgreSQL и имитируют доставку сообщений. Они проверяют повторы в A и B, откат при ошибке записи в outbox и повторную публикацию после сбоя релея до отметки `published_at`.

```sh
docker compose up -d --wait postgres
docker compose run --rm --build --no-deps \
  -e TEST_DATABASE_URL=postgresql://jobs:jobs@postgres:5432/jobs \
  -v "${PWD}/tests:/tests:ro" service-a python -m unittest discover -s /tests -v
```

## Сага, outbox, идемпотентность

Рабочий поток использует `JobTask` и `JobCompleted`. Описание саги включает проектируемые ветки `JobFailed` и компенсации.

| Шаг | Локальная транзакция | Событие-факт | Компенсация | Видимое промежуточное состояние |
| --- | --- | --- | --- | --- |
| 1. A принимает задачу | Сохраняет ID, текст и `ACCEPTED`. | `JobAccepted` | Ставит `FAILED` и сохраняет причину. | `ACCEPTED` |
| 2. B считает слова и символы | Сохраняет результат и `completedAt` по `job_id`. | `JobCompleted` | Удаляет промежуточный результат. | `ACCEPTED` |
| 3. A применяет результат | Сохраняет результат, `completedAt` и статус `DONE`. | `JobResultApplied` | При отзыве итога удаляет результат и `completedAt`, ставит `COMPENSATING`. | `DONE` с результатом |

Выполненные шаги компенсируются в обратном порядке. До подтверждения от B клиент видит `COMPENSATING`.

### Хореография саги

```mermaid
sequenceDiagram
    actor Client as Клиент
    participant A as Сервис A
    participant B as Сервис B

    Note over A,B: Релеи публикуют сообщения из outbox в RabbitMQ
    Client->>A: POST /jobs
    A->>A: Один COMMIT для задачи (ACCEPTED) и JobTask в outbox A
    A-->>Client: 202 Accepted и job_id
    A-->>B: Релей A передаёт JobTask через tasks
    B->>B: Один COMMIT для результата и JobCompleted в outbox B
    B-->>A: Релей B передаёт JobCompleted через results

    alt A сохраняет результат
        A->>A: Сохранить итог (DONE)
    else A окончательно отклоняет результат
        A->>A: Сохранить причину (COMPENSATING) и JobResultRejected в outbox A
        A-->>B: Релей A передаёт JobResultRejected
        B->>B: Удалить промежуточный результат и записать JobResultDiscarded в outbox B
        B-->>A: Релей B передаёт JobResultDiscarded
        A->>A: Завершить компенсацию (FAILED)
    end
```

В саге два участника, сервисы A и B. Успешный путь линейный, при отказе есть одна ветка компенсации. Для согласования шагов достаточно подписок сервисов на события друг друга в RabbitMQ.

### Transactional outbox

Изначально `create_job` в `src/service_a/main.py` записывал задачу в `jobs` и отдельно публиковал `JobTask`. Теперь A одной транзакцией сохраняет задачу и добавляет `JobTask` в `outbox`. B так же сохраняет результат вместе с `JobCompleted`. A отвечает `202` после `COMMIT`.

В `outbox` хранятся UUID сообщения `id` (первичный ключ), тип `type`, тело JSON `payload`, время записи `created_at` и время подтверждения `published_at`.

Релей читает зафиксированные строки с `published_at IS NULL`, по типу выбирает очередь и публикует сообщение с `id` в поле `message_id`. После подтверждения от RabbitMQ релей заполняет `published_at`. Сбой после публикации и до отметки приводит к повторной отправке с тем же `message_id` (at-least-once).

### Идемпотентность

Обработчик записывает уникальный `message_id` в `processed` в одной транзакции с изменением состояния и записью в `outbox`, если она нужна. Он подтверждает дубли сразу, а новые сообщения после `COMMIT`. Если B остановится до `ack`, RabbitMQ повторно доставит задачу.

- A применяет `JobCompleted` и проектируемый `JobFailed` из состояния `ACCEPTED`. Повтор сохраняет статус, результат и `completedAt`.
- B хранит один результат на `job_id` и одну запись `JobCompleted` в outbox. Повтор `JobTask` пропускается до подсчёта.
- При компенсации B сохраняет запись в `processed` после удаления результата. A применяет `JobResultDiscarded` только из `COMPENSATING`.

## Kubernetes

Из исходного Compose через `kompose convert` получены три `Deployment` и два `Service` на `8000` и `15672`.
Kompose перенёс команду воркера, переменные окружения и liveness probe RabbitMQ.

В манифестах общий образ сервисов, порт AMQP `5672`, PostgreSQL, PVC и Secret.
Init-контейнеры ждут PostgreSQL, сервисы повторяют подключение к RabbitMQ.
Readiness для A проверяет `/ready`, для B — порты БД и брокера.
Проверка портов RabbitMQ стала readiness, для запуска добавлена startup probe.

Запуск в Minikube с хранилищем по умолчанию.

```sh
minikube start
docker build -t st12-jobs:local .
minikube image load st12-jobs:local
kubectl apply -k k8s
kubectl rollout status deployment/service-a --timeout=180s
kubectl rollout status deployment/service-b --timeout=180s
kubectl port-forward service/service-a 8000:8000
```

API доступен на `localhost:8000`. Для панели RabbitMQ ввести `kubectl port-forward service/rabbitmq 15672:15672`.

## Вклад агента

GPT-6.2 реализовал обработку дублей и transactional outbox на PostgreSQL, добавил тесты и подготовил Kubernetes-манифесты через Kompose.
