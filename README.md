# TripGo Trip Service

HTTP-сервис и gRPC-сервис поездок.

## Запуск

Нужны Go 1.26+, запущенный Docker, `tripgoctl` и `protoc`. Для проверки кода нужен `golangci-lint` v2. Команды выполняются из корня репозитория.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

При первом запуске создайте `.env.local` с дополнительными настройками приложения. Остальные переменные создаёт `tripgoctl` в `.env`:

```dotenv
HTTP_READ_HEADER_TIMEOUT=5s
HTTP_READ_TIMEOUT=10s
HTTP_WRITE_TIMEOUT=15s
HTTP_IDLE_TIMEOUT=60s
GRPC_ADDR=:9091
IDEMPOTENCY_KEY_TTL=24h

TRIP_EVENTS_TOPIC=trip.events.v1
TRIP_COMMANDS_TOPIC=trip.commands.v1
TRIP_COMMANDS_DLQ_TOPIC=trip.commands.v1.dlq
CONSUMER_GROUP=trip-service

OTEL_EXPORTER_OTLP_TIMEOUT=3000
OTEL_METRIC_EXPORT_INTERVAL=5000
```

После этого:

```bash
make migrate
make run
```

Makefile читает созданный `tripgoctl` файл `.env`, затем `.env.local`: локальные значения имеют приоритет. Адреса БД, Push Service и брокера берутся из `.env`. Оба файла исключены из git; `.env.local` сохраняется при повторном запуске окружения. Полный пример конфигурации - `.env.example`.

Сервис слушает `HTTP_ADDR` (`:8080`) и `GRPC_ADDR` (`:9091`).

Проверка:

```bash
curl -i localhost:8080/health
curl -i localhost:8080/ready
grpcurl -plaintext localhost:9091 list
```

`/health` отвечает `200`, пока процесс жив. `/ready` отвечает `200`, если PostgreSQL доступен, и `503` иначе.

## Ручки

| Метод | Путь | Успех |
|---|---|---|
| `POST` | `/api/v1/trips` | `201`, повтор с тем же ключом и телом - `200` |
| `GET` | `/api/v1/trips/{tripId}` | `200` |
| `POST` | `/api/v1/trips/{tripId}/finish` | `200` |
| `POST` | `/api/v1/trips/{tripId}/positions` | `201` |
| `GET` | `/api/v1/trips/{tripId}/positions` | `200` |
| `GET` | `/health` | `200` |
| `GET` | `/ready` | `200` или `503` |

## gRPC API

Контракт - `contracts/proto/trip/v1/trip_service.proto`, код генерируется через `make generate`. Сервис `tripgo.trip.v1.TripService`:

| Метод | Тип | Назначение |
|---|---|---|
| `CreateTrip` | unary | создать поездку |
| `GetTrip` | unary | получить поездку |
| `FinishTrip` | unary | завершить поездку |
| `AddPosition` | unary | добавить координату |
| `ListPositions` | unary | получить координаты маршрута |
| `WatchTripPositions` | server-streaming | подписка на новые координаты поездки |

Маппинг доменных ошибок (`internal/grpc/domainerror`):

| Доменная ошибка | gRPC | HTTP |
|---|---|---|
| валидация (`ValidationError`, `ErrInvalidRequest`) | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| прочее | `INTERNAL` | `500` |

Для `WatchTripPositions` у каждого подписчика свой буфер (`GRPC_STREAM_BUFFER_SIZE`): при переполнении стрим закрывается с `RESOURCE_EXHAUSTED`, при завершении поездки или остановке сервиса - штатно.

## События и Kafka

| Топик | Направление | Сообщение (JSON) | Ключ | Заголовки |
|---|---|---|---|---|
| `trip.events.v1` | producer | `TripCompletedEvent` | `trip_id` | `event_type`, `event_id`, `content-type`, `traceparent` |
| `trip.commands.v1` | consumer (`trip-service`) | `CreateTripCommand` | `driver_id` | `content-type`, `traceparent` |
| `trip.commands.v1.dlq` | producer (DLQ) | исходное тело | исходный ключ | исходные + `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Схема обработки команд и ошибок consumer'а:

```mermaid
flowchart LR
    T[trip.commands.v1] -->|партиция| D{JSON и валидация}
    D -->|ошибка| DLQ[trip.commands.v1.dlq]
    D -->|ok| TX{Tx: processed_commands + createTrip}
    TX -->|уже есть| DUP[duplicate]
    TX -->|ok| OK[ok]
    TX -->|ошибка| DLQ
    DLQ -->|запись + Error лог| C[ручной Commit]
    DUP --> C
    OK --> C
```

Партиции обрабатываются параллельно, внутри одной партиции - по порядку. Оффсет коммитится вручную после обработки, дубликата или записи в DLQ.

Где может потеряться `TripCompletedEvent`: публикация идёт после коммита завершения поездки в PostgreSQL и не откатывает транзакцию. Событие теряется при ошибке или недоступности брокера либо при падении процесса между коммитом в БД и отправкой в Kafka (решается паттерном transactional outbox).

## Устойчивость

Для Push и Kafka используем экспоненциальный backoff со случайным разбросом (jitter). Отмена контекста прерывает ожидание.

- Запрос к Push повторяем в пределах `PUSH_REQUEST_TIMEOUT` только при `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED`. Для последнего `Retry-After` имеет приоритет над backoff. При `INVALID_ARGUMENT` повторов нет.
- В Kafka повторяем публикацию в пределах `BROKER_OPERATION_TIMEOUT` при временных ошибках брокера, сетевых сбоях, таймаутах и переполнении буфера.

На каждую попытку Push тратим один токен из общего для всех воркеров token bucket. Если токенов нет, сразу возвращаем ошибку.

При достижении порога временных ошибок общий circuit breaker сразу отклоняет вызовы Push. После паузы он пропускает по одному пробному запросу. Успешные пробы закрывают его, временная ошибка снова открывает.

Повторы, решения лимитера и переходы брейкера видны в `tripgo.retry.attempts`, `tripgo.ratelimit.decisions{result}` и `tripgo.circuit_breaker.transitions`.

## Кеш поездок

HTTP и gRPC читают поездку через кеш в памяти. По хешу ID поездки выбираем шард со своим мьютексом и LRU. Одна фоновая горутина удаляет просроченные записи.

При одновременных промахах по одному ID все клиенты ждут результат одного запроса к PostgreSQL (single-flight). При создании поездки (в том числе через Kafka), сохранении координаты и завершении поездки сбрасываем запись после коммита. Запросы с `FOR UPDATE` всегда идут в БД.

Попадания и промахи показывает `tripgo.cache.requests{result}`, размер кеша - `tripgo.cache.size`, причины вытеснения - `tripgo.cache.evictions{reason}`.

## Переменные окружения

Пример значений - `.env.example`. Обязательные настройки:

| Группа | Переменные |
|---|---|
| HTTP | `HTTP_ADDR`, `HTTP_READ_HEADER_TIMEOUT`, `HTTP_READ_TIMEOUT`, `HTTP_WRITE_TIMEOUT`, `HTTP_IDLE_TIMEOUT` |
| gRPC | `GRPC_ADDR` |
| Приложение | `LOG_LEVEL`, `SHUTDOWN_TIMEOUT`, `IDEMPOTENCY_KEY_TTL` |
| PostgreSQL | `DATABASE_URL`, `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS`, `DATABASE_MAX_CONN_LIFETIME`, `DATABASE_CONNECT_TIMEOUT`, `DATABASE_QUERY_TIMEOUT` |
| OpenTelemetry | `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_TRACES_SAMPLER` |
| Push Service | `PUSH_GRPC_ADDR` |
| Kafka | `BROKER_BROKERS`, `TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC`, `CONSUMER_GROUP` |

Необязательные настройки (все значения должны быть больше нуля):

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | период проверки устаревших поездок |
| `POSITION_STALE_AFTER` | `60s` | порог молчания поездки по координатам |
| `POSITION_WORKERS` | `4` | число воркеров пула |
| `POSITION_QUEUE_SIZE` | `100` | размер очереди задач |
| `POSITION_SCAN_BATCH_SIZE` | `100` | размер порции выборки из БД |
| `GRPC_STREAM_BUFFER_SIZE` | `16` | размер буфера подписчика `WatchTripPositions` |
| `GRPC_STREAM_SEND_TIMEOUT` | `2s` | таймаут отправки точки в стрим `WatchTripPositions` |
| `PUSH_REQUEST_TIMEOUT` | `1s` | таймаут gRPC-вызова в Push Service с учётом всех попыток |
| `PUSH_RETRY_MAX_ATTEMPTS` | `3` | максимум попыток на вызов Push или публикацию в Kafka, включая первую |
| `PUSH_BACKOFF_INITIAL` | `100ms` | базовая пауза перед первым повтором |
| `PUSH_BACKOFF_MAX` | `2s` | верхняя граница backoff, не меньше `PUSH_BACKOFF_INITIAL` |
| `PUSH_BACKOFF_MULTIPLIER` | `2.0` | множитель паузы между повторами, больше 1 |
| `PUSH_BACKOFF_JITTER` | `0.2` | доля случайного отклонения паузы (по умолчанию ±20%), не больше 1 |
| `PUSH_RATE_LIMIT_RPS` | `20` | число токенов, добавляемых в секунду в лимитер Push |
| `PUSH_RATE_LIMIT_BURST` | `40` | максимальный запас токенов Push |
| `PUSH_BREAKER_FAILURE_THRESHOLD` | `5` | число временных ошибок Push для открытия circuit breaker |
| `PUSH_BREAKER_OPEN_TIMEOUT` | `10s` | пауза до первого пробного вызова Push |
| `PUSH_BREAKER_SUCCESS_THRESHOLD` | `2` | число успешных проб для закрытия circuit breaker |
| `CACHE_TTL` | `30s` | срок жизни записи и период фоновой очистки кеша |
| `CACHE_MAX_ENTRIES` | `10000` | общий лимит записей, распределённый между шардами |
| `CACHE_SHARDS` | `16` | число шардов, не больше `CACHE_MAX_ENTRIES` |
| `BROKER_OPERATION_TIMEOUT` | `5s` | таймаут операций в Kafka |
| `BROKER_FETCH_MAX_WAIT` | `250ms` | максимальное ожидание батча при poll в Kafka |
| `BROKER_RETRY_DELAY` | `200ms` | пауза между повторами при сбое DLQ/коммита в Kafka |

Дополнительно можно задать `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_TRACES_SAMPLER_ARG` для ratio-сэмплера, `OTEL_EXPORTER_OTLP_TIMEOUT` и `OTEL_METRIC_EXPORT_INTERVAL`. Последние две настройки задаются в миллисекундах.

## Команды

| Команда | Что делает |
|---|---|
| `make migrate` | накатить миграции goose |
| `make run` | запустить сервис |
| `make test` | `go test -race -count=2 -tags=integration ./...` с отчётом покрытия |
| `make test-integration` | прогнать тесты с PostgreSQL и Redpanda, тегом `integration`, `-race` и `-count=2` |
| `make test-mutation` | прогнать мутационные тесты домена и usecase |
| `make lint` | `golangci-lint` |
| `make fmt` | отформатировать код |
| `make generate` | заново сгенерировать HTTP-типы, Protobuf, enum статуса и моки |

Интеграционные тесты по умолчанию поднимают PostgreSQL и Redpanda через Testcontainers. Вместо этого можно задать `TRIPGO_TEST_DATABASE_URL` и `TRIPGO_TEST_BROKER_BROKERS`. Каждый сценарий создаёт и удаляет отдельную схему, поэтому пользователю БД нужны соответствующие права. Есть проверка отката поездки и истории при ошибке второго INSERT.

Последний прогон: домен - 79,2%, usecase `trip/create` - 93,3%, остальные usecase (`trip/get`, `trip/finish`, `position/create`, `position/list`) - 100%, `worker/positions` - 92,3%, `gateway/push` - 92,3%, `consumer/tripcommands` - 76,8%, `infra/kafka` - 73,0%, `infra/retry` - 88,9%, `infra/cache` - 83,0%, `grpc/{trip,position,domainerror}` - 75,2-100%. Общее покрытие с учётом сгенерированного кода - 47,5%. Актуальное покрытие печатает `make test`.

## Архитектура

Диаграмма показывает вызовы. Usecase, consumer и worker обращаются к внешним зависимостям через интерфейсы и не импортируют их реализации.

```mermaid
flowchart LR
    HTTP[HTTP handlers] --> UC[Usecase: trip / position]
    GRPC[gRPC handlers] --> UC
    Consumer[Consumer: tripcommands] --> UC
    UC --> Domain[Domain: правила поездки]
    UC -->|интерфейсы| Repo[Repository и менеджер транзакций]
    UC -->|отмена задачи| Worker[Worker: positions]
    UC -.->|PositionSaved / TripFinished| GRPC
    UC -->|TripCompletedEvent| Kafka[Infra: kafka]
    Worker -->|интерфейсы| Repo
    Worker -->|интерфейс| Gateway[Gateway: push]
    Repo --> DB[(PostgreSQL)]
    Gateway -->|gRPC| Push[Push Service]
    Kafka <--> Broker[(Redpanda)]
```

main читает конфигурацию, создаёт контейнер и запускает сервис. internal/container собирает конкретные зависимости и управляет жизненным циклом. HTTP и gRPC разбирают запросы и формируют ответы, consumer обрабатывает команды из Kafka, usecase выполняет сценарии, домен проверяет поля и переходы статусов, worker опрашивает устаревшие поездки, gateway отвечает за gRPC-вызовы в Push Service. Репозитории выполняют SQL, infra содержит пул БД, транзакции, клиент Kafka и телеметрию.

У каждого действия свой пакет. Узкие неэкспортируемые интерфейсы объявлены в contract.go потребителя: HTTP, gRPC и consumer объявляют интерфейсы usecase, usecase и worker - интерфейсы репозиториев, транзакций, очереди, метрик и клиента Push Service. Это позволяет подменять реализации и проверять сценарии с моками. Моки генерируются через `go:generate` в соседние mocks_test.go.

Домен не зависит от транспорта и инфраструктуры. Usecase не импортирует HTTP, сгенерированный API и реализации репозиториев. HTTP не импортирует репозитории и инфраструктуру. Эти границы проверяет depguard.

HTTP использует сгенерированные типы API. Между слоями передаются DTO из internal/model, а создание и завершение проверяет доменная модель. Координаты и статусы - общие доменные типы значений. Ошибки переводятся в HTTP-ответ в одном месте - domainerror.ToProblem. Детали внутренних ошибок остаются в логах.

## Опрос устаревших поездок

Фоновый пакет `internal/worker/positions` запрашивает координаты у водителей, если по активной поездке давно не приходили точки.

```mermaid
flowchart LR
    DB[(PostgreSQL)] -->|батч по курсору| Scanner[Сканер]
    Scanner -->|неблокирующий Enqueue| Queue[Приоритетная очередь]
    API["HTTP / gRPC AddPosition"] -->|Cancel| Queue
    Queue -->|Pop| Workers[Пул воркеров]
    Workers -->|gRPC SendPush| Push[Push Service]
```

Очередь ограничена POSITION_QUEUE_SIZE элементами и построена на двух синхронизированных кучах `container/heap`: воркеры всегда забирают поездку, которая молчит дольше всех, на каком бы тике она ни попала в очередь. Таблица queued и множество running под общим мьютексом не дают поставить поездку повторно, пока она ждёт в очереди или обрабатывается воркером. Если до начала отправки пришла свежая координата, Cancel удаляет задачу из очереди, и запрос в Push Service не уходит.

При исчерпании очереди сканер не блокируется. Новая поездка сравнивается с самой свежей в очереди:
- если новая поездка молчит дольше, она вытесняет самую свежую (`tripgo.stale_checks{result="dropped"}` и `Warn` в лог) и занимает её место (`queued`);
- если новая поездка свежее всех в очереди, отбрасывается она сама (`dropped` и `Warn` в лог).

Первый dropped на тике останавливает чтение следующих порций из БД. Отброшенные поездки не теряются: их `last_position_at` не обновился, поэтому на следующем тике сканер снова прочитает их с первой порции.

Остановка идёт по шагам в пределах `SHUTDOWN_TIMEOUT`: сначала закрывается приём HTTP- и gRPC-запросов (включая стримы `WatchTripPositions` и `GracefulStop`), затем останавливаются Kafka consumer и пул воркеров (сканер, очередь, доработка задач), и в конце закрываются gRPC-клиент Push Service, Kafka producer, пул БД и телеметрия.

## Решения

### Уровень изоляции

В `Do` транзакция открывается с `Read Committed`.

Для запрета второй активной поездки этого достаточно. Наш индекс сериализует две вставки сам. Вторая ждёт первую и после её коммита получает ошибку дубликата.

### Менеджер транзакций

`transaction.Manager.Do` открывает транзакцию, кладёт `pgx.Tx` в контекст и вызывает переданную функцию. Ошибка или паника приводят к `ROLLBACK`, паника после этого пробрасывается дальше. Вложенный `Do` использует ту же транзакцию.

У `BeginTx`, `Commit` и `Rollback` отдельные таймауты `DATABASE_QUERY_TIMEOUT`. Для отката сначала снимается отмена исходного контекста через `context.WithoutCancel`, затем устанавливается таймаут. Общего ограничения времени на весь `Do` нет; запросы репозиториев ограничены своими таймаутами.

### Одна активная поездка на водителя

В миграции `0001_init_trips.sql` есть уникальный индекс `trips_driver_id_active_idx` по `driver_id` с условием `status = 'active'`. Завершённых поездок у водителя может быть сколько угодно, а активная - одна.

### Идемпотентность

Ключ из заголовка Idempotency-Key хранится в таблице `idempotency_keys` `IDEMPOTENCY_KEY_TTL` времени. Вместе с ключом лежат SHA-256 от полей запроса и `trip_id` созданной поездки.

Для команд из Kafka используется inbox-таблица `processed_commands` (миграция `0006`): `command_id` фиксируется в одной транзакции с созданием поездки.

### Push Service по gRPC

HTTP-реализация в `internal/gateway/push` удалена и заменена на gRPC-клиент (`PushService/SendPush`) без изменения интерфейса, `usecase` и `worker/positions`. Одно соединение переиспользуется, на каждый вызов выставляется таймаут `PUSH_REQUEST_TIMEOUT`. Коды `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED` различаются в логах и метриках.

При исчерпании лимита выбрали быстрый отказ, чтобы не занимать воркер ожиданием токена. Если координаты не обновятся, сканер снова подберёт поездку.

### Инвалидация кеша

Через `OnChange` и `AfterCommit` сбрасываем запись после коммита внешней транзакции. Поэтому при откате команды Kafka кеш остаётся прежним.

### Kafka consumer и DLQ

При временной ошибке записи в DLQ consumer ждёт успешного `Ping` и повторяет только отправку с исходной причиной отказа. Повторная обработка команды могла бы создать поездку, если после `driver_busy` водитель освободился.

Лимит попыток действует на один вызов продюсера. Оффсет отклонённой команды коммитим только после успешной записи в DLQ. При постоянной ошибке останавливаем воркер партиции без коммита.

## Наблюдаемость

Трейсы и метрики идут по OTLP в collector. HTTP инструментирован через otelhttp, gRPC-сервер и клиент Push Service - через otelgrpc, PostgreSQL - через otelpgx на уровне пула, Kafka producer и consumer пробрасывают W3C TraceContext в заголовках сообщений. Спаны воркеров связаны со спаном тика сканера через span link. Логи slog пишутся в stdout в JSON и содержат trace_id и span_id внутри спана. Порядок HTTP middleware: Recover -> Tracing -> Logging -> Metrics -> router; gRPC interceptor'ов: Logging -> Metrics -> Recover (плюс otelgrpc stats handler).

Адреса Jaeger, Grafana, Prometheus и Redpanda Console выводит `tripgoctl connect`.

## Мутационное тестирование

`make test-mutation` запускает Gremlins 0.6.0 для домена и usecase. Сгенерированный enum исключён.

| Прогон | Всего | Поймано | Выжило | Не покрыто |
|---|---:|---:|---:|---:|
| До усиления тестов | 48 | 45 | 1 | 2 |
| После усиления тестов | 48 | 48 | 0 | 0 |

Выжившая мутация убирала нормализацию координат в `hash.go`: тесты не проверяли равенство хешей для `0` и `-0`. Две непокрытые мутации затрагивали форматирование ненулевых координат. Добавлены проверки `0` и `-0`, дробных координат и изменения каждого поля запроса. Прогон текущей версии после перехода на DTO подтвердил результат: все 48 мутаций пойманы.

## Образ

Сборка:

```bash
docker build -f deploy/Dockerfile -t trip-service:lab5 .
```

Для запуска образа адреса БД, брокера, Push Service и коллектора должны быть доступны из контейнера. Если в `.env` указан `localhost`, для Docker Desktop переопределите хост на `host.docker.internal` при запуске контейнера, сохранив порты окружения.

```bash
docker run --rm -p 8080:8080 -p 9091:9091 \
  --env-file .env \
  --env-file .env.local \
  -e HTTP_ADDR=:8080 \
  -e GRPC_ADDR=:9091 \
  trip-service:lab5
```