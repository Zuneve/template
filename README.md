# TripGo — Trip Service

Сервис поездок курса «Разработка микросервисов на Go». Лабораторная работа 1:
HTTP API и PostgreSQL. Лабораторная работа 2: слоистая архитектура, тесты,
линтер и observability (трейсы, метрики, структурные логи).

## Запуск

Локально (нужны Go 1.27+, `make` и `tripgoctl` из `course-infra`):

```bash
tripgoctl cluster start       # один раз на машине
tripgoctl environment start   # поднимает PostgreSQL и создаёт .env
tripgoctl connect             # показывает актуальный адрес PostgreSQL
make migrate                  # накатить миграции
make run                      # go run ./cmd/trip-service
```

Сервис слушает `HTTP_ADDR` (в примере `:8080`). Все переменные обязательны:
если какой-то нет, сервис завершится с ошибкой при запуске.
`environment.toml` уже лежит в корне репозитория; `tripgoctl environment start`
создаёт локальный `.env` с актуальным адресом PostgreSQL. `Makefile` читает
этот файл, поэтому копировать `.env.example` поверх него не нужно.

Через Docker Compose (сервис + PostgreSQL в одной сети, без установки Go
локально):

```bash
cp deploy/.env.example deploy/.env
cd deploy
docker compose up --build
```

Compose поднимает `postgres` (с healthcheck на `pg_isready`), затем
одноразовый `migrate` (накатывает миграции и завершается), затем
`trip-service` — он стартует только после того, как оба предыдущих шага
закончились успешно. Сервис доступен на `localhost:8080`.
Остановить стек можно командой `docker compose down` из каталога `deploy/`.
Если порт 8080 занят, локальный запуск принимает `make run HTTP_ADDR=:18080`,
а для Compose задайте `TRIP_SERVICE_HOST_PORT=18080 docker compose up --build`
из каталога `deploy/`. В примерах ниже тогда поменяйте `BASE_URL` на
`http://localhost:18080`.

## Переменные окружения

Полный список с примером значений — в [`.env.example`](.env.example).

| Переменная | Назначение |
|---|---|
| `HTTP_ADDR` | адрес, на котором слушает HTTP-сервер |
| `LOG_LEVEL` | уровень логов (`debug`/`info`/`warn`/`error`) |
| `SHUTDOWN_TIMEOUT` | сколько ждать текущие запросы при `SIGTERM` перед принудительным выходом |
| `DATABASE_URL` | строка подключения к PostgreSQL |
| `DATABASE_MAX_CONNS` / `DATABASE_MIN_CONNS` | границы пула соединений pgx |
| `DATABASE_MAX_CONN_LIFETIME` | максимальное время жизни соединения в пуле |
| `DATABASE_CONNECT_TIMEOUT` | таймаут установления соединения с БД |
| `DATABASE_QUERY_TIMEOUT` | таймаут на каждый запрос к БД |
| `POSITION_CHECK_INTERVAL` | период тикера сканера, он же пауза между повторными пушами по одной поездке |
| `POSITION_STALE_AFTER` | сколько поездка может не присылать координат, прежде чем её начнут опрашивать |
| `POSITION_WORKERS` | число воркеров пула (параллельных запросов в Push Service) |
| `POSITION_QUEUE_SIZE` | вместимость очереди поездок на опрос |
| `PUSH_TRANSPORT` | чем ходить в Push Service: `grpc` (по умолчанию) или `http`; необязательная |
| `PUSH_HTTP_URL` | базовый адрес Push Service по HTTP (абсолютный `http(s)://…`) |
| `PUSH_GRPC_ADDR` | адрес Push Service по gRPC (`host:port`) |
| `PUSH_REQUEST_TIMEOUT` | таймаут одного вызова в Push Service, для обоих транспортов |
| `GRPC_ADDR` | адрес, на котором слушает gRPC-сервер (`:9091`) |
| `BROKER_BROKERS` | адреса брокера через запятую |
| `TRIP_EVENTS_TOPIC` | топик событий о поездках (`trip.events.v1`) |
| `TRIP_COMMANDS_TOPIC` | топик команд (`trip.commands.v1`) |
| `TRIP_COMMANDS_DLQ_TOPIC` | топик необработанных команд (`trip.commands.v1.dlq`) |
| `CONSUMER_GROUP` | consumer-группа (`trip-service`) |

Телеметрию настраивают стандартные переменные OpenTelemetry (их читает SDK,
сервис их не парсит): `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`,
`OTEL_EXPORTER_OTLP_PROTOCOL` (поддерживается только `http/protobuf`),
`OTEL_RESOURCE_ATTRIBUTES`, `OTEL_TRACES_SAMPLER`,
`OTEL_METRIC_EXPORT_INTERVAL` (мс). Они необязательны: коллектор — не критичная
зависимость, и если он недоступен, сервис продолжает работать, а ошибки экспорта
пишутся в лог с уровнем `WARN`. В Docker Compose коллектора нет, поэтому там
такие предупреждения ожидаемы.

`TRIP_SERVICE_HOST_PORT` — необязательный порт публикации сервиса только в
Docker Compose (по умолчанию 8080); в окружение самого сервиса он не передаётся.

Для `deploy/docker-compose.yml` дополнительно нужны `POSTGRES_USER`,
`POSTGRES_PASSWORD`, `POSTGRES_DB` — см. `deploy/.env.example`.

## Архитектура

Код лежит в `internal/` и разложен по слоям. Зависимости направлены только
внутрь: внешний слой знает о внутреннем, но не наоборот.

```text
cmd/trip-service            точка входа: конфиг, логгер, телеметрия, container, graceful shutdown
        │
internal/container          единственное место, где известны все конкретные типы
        │                   (сборка графа зависимостей)
        ▼
internal/http               транспорт: роутер, middleware, по пакету на ручку,
        │                   единое отображение ошибок в problem+json (domainerror)
        ▼
internal/usecase/trip/*     сценарии: create, get, finish, saveposition, listpositions — по пакету на действие
        │
        ▼
internal/domain/trip        сущность Trip, правила, доменные ошибки (ничего не импортирует снаружи)

internal/grpc               второй транспорт над теми же usecase: сервер, interceptor'ы,
        │                   единое отображение ошибок в коды (grpcerror), конвертеры proto <-> домен
        ▼
internal/consumer           обработчик сообщений брокера (команды), тоже над usecase
internal/producer           публикация событий (TripCompletedEvent)

internal/worker/positions   фоновый опрос: сканер, очередь, пул воркеров
internal/gateway/push       HTTP-клиент Push Service
internal/gateway/pushgrpc   gRPC-клиент Push Service (тот же метод RequestPosition)
internal/infra/kafka        клиент брокера: producer, consumer с ручным коммитом, лаг группы
internal/repository/*       реализации хранилищ поверх pgx + squirrel (реализуют интерфейсы usecase)
internal/infra/postgres     пул соединений, трассировка запросов, менеджер транзакций
internal/infra/telemetry    OpenTelemetry, метрики, JSON-логгер с trace_id/span_id
internal/model              структуры для хранилища, у которых нет места в домене
                            (история статусов, запись идемпотентности)
```

Кто от кого зависит:

- `domain` не импортирует ничего, кроме стандартной библиотеки и `uuid`;
- `usecase` знает `domain` и `model`; про HTTP, pgx и SQL не знает;
- `http` знает `usecase` (через свои интерфейсы), `domain` (для ошибок и DTO)
  и сгенерированные типы API; в БД не ходит;
- `repository` знает `domain`, `model` и `infra/postgres/transaction`;
- `container` знает всех и больше никем не используется, кроме `main`.

Правила закреплены в `.golangci.yml` через `depguard`: домен не может
импортировать `net/http`, `chi`, `pgx`, `squirrel`, `otel` и сгенерированный
пакет `api` (`internal/generated`); usecase — `net/http`, `chi`, `pgx`,
`squirrel` и `api`; пакеты `internal/http/*` — `internal/repository/*` и
`internal/infra/*` (в тестах это не проверяется). Нарушение ломает
`make lint`. Дополнительно можно проверить так:

```bash
go list -deps ./internal/domain/... | grep -E 'jackc/pgx|go-chi|net/http' && echo "НАРУШЕНИЕ"
```

**Где объявлены интерфейсы и почему там.** Интерфейс объявляет тот, кто его
использует, — в файле `contract.go` рядом со своим кодом, неэкспортируемым:
`usecase/trip/create/contract.go` описывает `tripRepository`,
`idempotencyRepository`, `txManager` ровно с теми методами, которые нужны
этому сценарию; `http/trip/create/contract.go` описывает `usecase`. Репозиторий
не знает, что его кто-то использует через интерфейс, поэтому `usecase` не
тянет за собой `repository`, а тесты подставляют `gomock`-моки, не поднимая БД.
Моки генерируются командой `go generate ./...` (`make generate`) в
`mocks_test.go` рядом с контрактом. Один сценарий — один маленький интерфейс:
`finish` не видит `Create`, а `get` не видит транзакций.

**Что изменится при втором транспорте (ЛР4).** Usecase и domain останутся
как есть. Появится пакет транспорта рядом с `internal/http` (например,
`internal/grpc` с пакетом на каждый метод); у него будет свой `contract.go` с
теми же usecase-интерфейсами и своё отображение доменных ошибок в коды
транспорта — аналог `http/domainerror`. В `container` добавится сборка второго
сервера. Менять придётся только то, что связано с транспортом: DTO, коды
ошибок, middleware.

**Единственное место отображения ошибок** — `internal/http/domainerror`:
`ValidationError` → `400 invalid_request`, `ErrTripNotFound` → `404`,
`ErrTripCompleted`, `ErrDriverBusy`, `ErrIdempotencyKeyReused` → `409`, всё
остальное → `500 internal_error` без подробностей (текст ошибки уходит в
лог, а не клиенту).

Отличия от схемы из задания:

- точка входа — `cmd/trip-service`, а не `cmd/service` (так назывался
  каталог в ЛР1);
- работа с идемпотентностью вынесена в отдельный пакет `repository/idempotency`,
  а `AddStatusHistory` живёт в `repository/trip`: история статусов меняется
  вместе с поездкой, отдельный пакет ради одного метода не нужен;
- в `http` добавлены `response` (запись JSON/problem+json), `trip/dto`
  (domain → API-тип), `health` и `server` (роутер и `http.Server`);
- поле `reason` в истории статусов не заполняется: оно не входит в контракт,
  а миграции в этой работе добавлять нельзя;
- `Timeout`-middleware стоит внутри роутера после четырёх обязательных
  (`Recover → Tracing → Logging → Metrics → Timeout`), порядок первых четырёх
  не нарушен;
- поддерживается только OTLP по `http/protobuf`.

## Observability

Порядок middleware: `Recover → Tracing → Logging → Metrics → роутер`.
`Recover` стоит снаружи: он отвечает `500` уже после того, как остальные
записали запрос. Три наблюдающих middleware не перехватывают панику сами
(иначе потерялся бы стектрейс), а помечают запрос как не завершившийся, поэтому
паника попадает в трейс, лог и метрики как `500`.

- **Трейсы.** Корневой спан сервера называется `METHOD /route/{template}`,
  принимает входящий `traceparent`; запросы к БД — дочерние спаны вида
  `INSERT trips` с `db.collection.name` и `db.operation.name`. `5xx` помечают
  спан ошибкой, `4xx` — нет. Фоновая выборка для gauge `tripgo.trips.active`
  идёт с несэмплируемым контекстом и не засоряет Jaeger.
- **Метрики.** `http.server.request.duration`, `http.server.active_requests`,
  `db.client.operation.duration` (корзины гистограмм в секундах),
  `tripgo.trips.created`, `tripgo.trips.completed` и `tripgo.trips.active`
  (читается из БД при сборе). Метка `http.route` — шаблон маршрута, а не
  конкретный путь, иначе на каждую поездку появлялся бы свой временной ряд.
- **Логи.** JSON через `slog`, в каждой записи есть `service`, а внутри запроса —
  `trace_id` и `span_id`; по ним запись из лога находится в Jaeger. Строка
  `request handled` — `INFO`, для `5xx` — `ERROR`. Тела запросов и
  персональные данные в лог не попадают.

## Опрос устаревших поездок

Если у активной поездки давно нет новых координат, сервис просит устройство
водителя прислать позицию: шлёт в Push Service команду `REQUEST_POSITION`.

```text
тикер ─► сканер ─► очередь ─► воркеры ─► Push Service ─► устройство
          │           ▲
   SQL: «кто молчит»  └── Cancel: пришла координата — поездку снимают с очереди
```

**Сканер** (`internal/worker/positions/scanner.go`) — одна горутина с тикером
`POSITION_CHECK_INTERVAL`. Тик обрабатывается прямо в этой горутине, поэтому
проходы не накладываются: если выборка затянулась, пропущенный тик просто
теряется. «Молчащая» поездка — активная, у которой
`COALESCE(last_position_at, started_at)` старше `POSITION_STALE_AFTER`. Условие
считается в SQL (`ListStaleTrips`), список отсортирован от самых давних к
свежим, а завершённые поездки в выборку не попадают. Сканер кладёт каждую
поездку в очередь и считает результат в `tripgo.stale_checks{result}`:
`queued`, `duplicate` или `dropped`.

**Очередь** — ограниченный буферизованный канал плюс множество поездок,
которые сейчас ждут или обрабатываются. Постановка никогда не блокируется:
- поездка уже в множестве (ждёт или в работе) — `duplicate`, второй раз не
  ставится;
- очередь заполнена — `dropped`: поездка в этот проход не попала, `WARN` в
  логе и `tripgo.position_requests{result="dropped"}`. Ничего не копится: на
  следующем тике поездка снова попадёт в выборку, и если место появилось, её
  поставят;
- координата пришла, пока поездка ждёт, — usecase сохранения координаты после
  коммита вызывает `Cancel`, и воркер её пропустит. Отменённая задача не
  считается в `dropped`: эта метка означает только переполнение. Если
  поездку отменили и снова поставили, у каждой постановки свой номер, поэтому
  старая запись в канале не вызывает второй пуш.

**Воркеры** — фиксированный набор из `POSITION_WORKERS` горутин, на задачу
горутина не создаётся. На каждый запрос — свой `context` с таймаутом
`PUSH_REQUEST_TIMEOUT`. Результат — `tripgo.position_requests{result}`
(`success`/`error`) и гистограмма `tripgo.position_requests.duration`. Сбой
Push Service не останавливает воркера: в лог идёт `WARN`, повтор будет на
следующем тике.

**Гейтвей** (`internal/gateway/push`) — свой `http.Client` с таймаутом и
транспортом с таймаутами подключения, одна попытка без повторов, тело ответа
всегда дочитывается и закрывается. Ошибка без ответа — `ErrTransport`, не 2xx —
`*StatusError`. Заголовки `traceparent` передаются дальше, у вызова свой
клиентский спан `POST /api/v1/push`.

**Что происходит при исчерпании очереди.** Сканер не ждёт и не блокирует
воркеров: лишние поездки отбрасываются (`dropped`, `WARN`), а следующий
проход возвращает их в выборку, самые давние — первыми. Рост `dropped` и
постоянно полный `tripgo.position_requests.queue.size` значат, что воркеров
или очереди не хватает для числа молчащих поездок: увеличьте
`POSITION_WORKERS` или `POSITION_QUEUE_SIZE`.

**Остановка** (`SIGTERM`, всё укладывается в один общий `SHUTDOWN_TIMEOUT`):
1. HTTP-сервер перестаёт принимать запросы и дожидается текущих;
2. останавливается сканер, и в очередь больше ничего не попадает;
3. воркеры разбирают то, что уже в очереди; если время вышло, текущие
   запросы отменяются, остаток очереди бросается, в лог идёт `WARN` с числом
   потерянных задач;
4. сбрасывается телеметрия;
5. закрываются HTTP-клиент и пул соединений с БД.

Фоновые компоненты запускаются с контекстом, который сигнал не отменяет,
иначе они умерли бы раньше HTTP-сервера. Порядок виден в
`cmd/trip-service/main.go`, утечки горутин проверяют `goleak` в пакете
`internal/worker/positions` и интеграционный тест в `internal/container`.

**Телеметрия.** Метрики: `tripgo.stale_checks{result}`,
`tripgo.position_requests{result}`, `tripgo.position_requests.duration`,
`tripgo.position_requests.queue.size`, `tripgo.position_requests.workers.active`,
`tripgo.positions.saved`. Проход сканера — спан `positions.check`. Обработка
задачи воркером — отдельный корневой спан `positions.process` со ссылкой
(span link) на `positions.check`: проход давно закончился, а воркер берёт
задачу позже, поэтому «ребёнком» он быть не может. Логи `INFO` пишут запуск и
остановку сканера и воркеров.

**Индекс.** Миграция `…_add_trips_stale_idx.sql` создаёт частичный индекс
`trips_active_stale_idx` по `COALESCE(last_position_at, started_at)` только для
активных поездок. `EXPLAIN (ANALYZE, BUFFERS)` на 200 000 завершённых, 5 000
свежих активных и 20 молчащих поездках: `Bitmap Index Scan` по
`trips_active_stale_idx`, 0,046 мс, 5 буферов, вместо `Seq Scan` по всей
таблице.

**Упрощения.**
- Отметку «команду уже слали» не храним: пока устройство молчит, пуш повторяется
  каждые `POSITION_CHECK_INTERVAL`, и этот период — пауза между пушами. В
  проде хранят время последней отправки и разводят два интервала.
- Выборка без `LIMIT`: все молчащие поездки читаются за один проход (батчи — задание
  со звёздочкой, не делалось).
- Между чтением из БД и `Cancel` от коммита координаты есть небольшое окно:
  поездка, которая только что прислала позицию, может получить один лишний пуш.
- Завершение поездки не снимает её с очереди: пуш по уже завершённой поездке
  безвреден, а следующая выборка её уже не вернёт.

## gRPC и события (лабораторная работа 4)

Сервис отдаёт те же операции двумя транспортами, публикует событие о
завершённой поездке и создаёт поездки по командам из брокера. Всё это — тонкие
слои над теми же usecase: бизнес-логика не дублируется, а сгенерированные
protobuf-типы не попадают ни в домен, ни в usecase (это проверяет `depguard`).

### gRPC

Контракт — [`contracts/proto/trip/v1/trip_service.proto`](contracts/proto/trip/v1/trip_service.proto),
код генерирует `make generate` (нужен `protoc`; плагины подключены как `go tool`)
и лежит в `internal/generated/`, результат закоммичен. Сервер слушает
`GRPC_ADDR`, включены `grpc.health.v1` и reflection, поэтому работает `grpcurl`:

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"trip_id":"'$TRIP_ID'"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
```

| Метод | Что делает |
|---|---|
| `CreateTrip` | создаёт поездку (ключа идемпотентности в gRPC-контракте нет) |
| `GetTrip` | возвращает поездку |
| `FinishTrip` | завершает поездку, публикует событие |
| `AddPosition` | сохраняет координату |
| `ListPositions` | маршрут поездки целиком, как и в HTTP |

Ошибки собраны в одном месте, `internal/grpc/grpcerror`:

| Доменная ошибка | gRPC | HTTP |
|---|---|---|
| валидация (в том числе плохой UUID и пустые поля запроса) | `INVALID_ARGUMENT` | 400 |
| `ErrTripNotFound` | `NOT_FOUND` | 404 |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | 409 |
| `ErrDriverBusy` | `ALREADY_EXISTS` | 409 |
| прочее | `INTERNAL` (текст ошибки клиенту не отдаётся, он в логе) | 500 |

Interceptor'ы (`internal/grpc/interceptor`), снаружи внутрь: трассировка
(продолжает трейс из метаданных `traceparent`), метрика `rpc.server.duration`,
лог (Error только за серверные сбои, а `NOT_FOUND` и подобное — Info; пробы health
не логируются), recover. Recover самый внутренний, чтобы остальные видели
панику как `INTERNAL`. При остановке HTTP и gRPC гасятся одновременно в одном
бюджете `SHUTDOWN_TIMEOUT`: health переходит в `NOT_SERVING`, затем
`GracefulStop`; если время вышло, соединения закрываются принудительно.

Поле `last_position_at` заполняется в обоих транспортах из одного поля домена
`Trip.LastPositionAt` (nil, пока позиций не было), поэтому HTTP и gRPC
возвращают одни и те же данные.

### Push Service по gRPC

Меняется только реализация гейтвея: `internal/gateway/pushgrpc` имеет тот же
метод `RequestPosition`, что и HTTP-клиент, поэтому `internal/usecase` и
`internal/worker` не менялись. Соединение создаётся один раз при старте и
переиспользуется всеми воркерами (gRPC мультиплексирует вызовы); подключение
начинается сразу, а не при первом вызове: первое обращение к заглушке иначе
не укладывалось в секундный таймаут. Таймаут вызова — `PUSH_REQUEST_TIMEOUT`
через `context.WithTimeout`. `UNAVAILABLE`, `DEADLINE_EXCEEDED` и
`RESOURCE_EXHAUSTED` различаются: код входит в текст ошибки (воркер пишет её в
лог: `push service answered Unavailable`) и в метку `rpc.grpc.status_code`
метрики `rpc.client.duration`.

HTTP-клиент из лабораторной работы 3 не удалён: транспорт выбирается
переменной `PUSH_TRANSPORT` (`grpc` по умолчанию, `http`), выбор делает один
`newPushGateway` в `container`. Так HTTP-реализацию можно включить обратно без
пересборки и сравнить транспорты.

### События и команды

Оба топика — JSON, схемы и примеры в [`contracts/events/README.md`](contracts/events/README.md).

| | `trip.events.v1` | `trip.commands.v1` | `trip.commands.v1.dlq` |
|---|---|---|---|
| Кто пишет | наш сервис | человек через Redpanda Console | наш сервис |
| Кто читает | внешние потребители | наш сервис (группа `trip-service`) | человек |
| Сообщение | `TripCompletedEvent` | `CreateTripCommand` | исходное сообщение как есть |
| Ключ | `trip_id` | `driver_id` | ключ исходного сообщения |
| Заголовки | `event_type`, `event_id`, `content-type: application/json`, `traceparent` | — | исходные + `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

**Зачем ключ `driver_id` у команд.** Сообщения с одним ключом попадают в одну
партицию, а внутри партиции порядок сохраняется. Команды по одному водителю
поэтому обрабатываются строго по очереди: «создать поездку» и следующая за ней
команда для того же водителя не обгонят друг друга, и конфликт «водитель занят»
получается детерминированным. Со случайным ключом команды одного водителя
разъехались бы по партициям и обрабатывались бы параллельно, в произвольном
порядке; с одним общим ключом всё попало бы в одну партицию и обрабатывалось бы
одним потоком. У событий ключ — `trip_id`: порядок событий разных поездок
между собой не важен, а ключ равномерно раскладывает нагрузку.

**Producer.** Событие публикуется после коммита транзакции завершения
(`internal/producer/tripevents`, вызывается из usecase `finish` через его
интерфейс). `event_id` — новый UUID на событие, одинаковый в заголовке и в теле.
Ошибка публикации пишется в лог уровнем Error и считается в
`tripgo.events.published{result="error"}`, но поездка остаётся завершённой, а
клиент получает 200. Публикация не следует за отменой запроса (клиент мог
положить трубку) и ограничена 2 секундами, поэтому при недоступном брокере
завершение поездки отвечает на эти 2 секунды медленнее.

**Где может потеряться событие.** Событие отправляется отдельным шагом после
коммита, а не в той же транзакции. Оно пропадёт, если:
1. процесс упал после коммита транзакции, но до отправки в брокер;
2. брокер недоступен или не подтвердил запись в течение 2 секунд: ретраев нет,
   метрика `tripgo.events.published{result="error"}` и запись в логе — единственные следы.

Поездка в обоих случаях завершена, а потребитель о ней не узнает. Это известная
проблема, её закрывает transactional outbox (лабораторная работа 5, вариант A).

**Consumer** (`internal/infra/kafka` + `internal/consumer/tripcommands`).
Гарантия доставки — at-least-once: оффсет коммитится вручную и только после
обработки, автокоммита нет. Если процесс упадёт между обработкой и коммитом, или
группа перебалансируется, то сообщение придёт ещё раз. Поэтому обработчик
идемпотентен по `command_id`: usecase `createfromcommand` в одной транзакции
(через `TxManager`) вставляет `command_id` в `processed_commands` и создаёт
поездку с первой строкой истории. Если вставка строку не добавила
(`ON CONFLICT DO NOTHING`), команда уже обрабатывалась: поездка не создаётся,
оффсет коммитится, метрика `tripgo.commands.consumed{result="duplicate"}`.
Если `command_id` новый, а водитель занят, транзакция откатывается вместе с
`command_id` и сообщение уходит в DLQ (`dlq.reason=driver_busy`). Для вставки до
поездки внешний ключ `processed_commands.trip_id` объявлен
`DEFERRABLE INITIALLY DEFERRED`, как у `idempotency_keys`.

Партиции обрабатываются независимо: на каждую назначенную партицию свой
читатель и свой воркер, внутри партиции строго по порядку. Общее число
одновременных обработок ограничено (3), но общей очереди нет, поэтому
заторможенная партиция не задерживает остальные. Оффсет коммитится через
поколение consumer group (`offset + 1`) после того, как сообщение обработано
или принято DLQ. При остановке consumer дорабатывает текущее сообщение и
коммитит его; не начатые остаются без коммита и придут после старта.

Заголовки Kafka хранятся списком пар (ключ может повторяться, порядок важен) и
в DLQ уходят без потерь, к ним дописываются `dlq.*`. `issued_at` обязателен:
команда без него (или с `null`) считается невалидной и уходит в DLQ.

```text
сообщение из trip.commands.v1
  │
  ├─ не JSON / не хватает поля / не UUID ──────────┐
  ├─ usecase: validation / driver_busy / прочее ───┤
  │                                                ▼
  │                                  отправить в trip.commands.v1.dlq
  │                                  (как есть + заголовки dlq.*, лог Error)
  │                                  ├─ ушло ──────► метрика result=dlq, коммит оффсета
  │                                  └─ не ушло ───► повторяется только отправка в DLQ
  │                                                  раз в секунду (команда заново не
  │                                                  выполняется), партиция ждёт
  ├─ command_id уже есть ──► result=duplicate, коммит оффсета
  └─ создана поездка ─────► result=ok, коммит оффсета
```

**Почему DLQ, а не бесконечный ретрай.** Битое сообщение никогда не станет
валидным, а оффсет не двигается, пока оно не обработано: бесконечный ретрай
остановил бы всю партицию и все команды за ним. DLQ убирает сообщение с пути и
сохраняет его для разбора. Из DLQ человек смотрит `dlq.reason` и `dlq.error`,
чинит причину (данные или код) и при необходимости кладёт исправленную команду
обратно в `trip.commands.v1`: повтор безопасен благодаря идемпотентности.

**Упрощения этой работы.**
- Ретраев нет: в DLQ уезжает любая необработанная команда, в том числе та,
  что не прошла из-за моргнувшей базы. Валидное сообщение при этом теряется,
  хотя со второй попытки прошло бы. Backoff — лабораторная работа 5.
- События в JSON без схемы с проверкой совместимости, поэтому входящее
  сообщение валидируется вручную: неизвестные поля игнорируются, обязательные
  проверяются, типы проверяет декодер.
- Если не получилось записать в DLQ (брокер недоступен), оффсет остаётся, а
  повторяется только отправка в DLQ раз в секунду, пока брокер не ответит:
  сама команда заново не выполняется. Это единственный повтор в потребителе,
  и нужен он затем, чтобы сообщение не пропало.

**Метрики.** `rpc.server.duration`, `rpc.client.duration`,
`messaging.publish.duration`, `tripgo.events.published`,
`tripgo.commands.consumed`, `tripgo.consumer.lag` (считается по брокеру:
конец топика минус закоммиченный оффсет, по всем партициям). Трейс:
`publish` пишет `traceparent` в заголовки, а `consume` продолжает тот же трейс.

**Как проверить.**

```bash
make generate && make lint && make test && make test-integration
tripgoctl environment start && make run

curl -sS -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish
rpk topic consume trip.events.v1 --num 1 --brokers "$BROKER_BROKERS"
# команды кладём через Redpanda Console (URL в `tripgoctl connect`):
# валидная, она же второй раз, битое сообщение
rpk topic consume trip.commands.v1.dlq --num 1 --brokers "$BROKER_BROKERS"
rpk group describe trip-service --brokers "$BROKER_BROKERS"   # лаг уходит в ноль
```

## Тесты

```bash
make test               # go test -race, печатает итоговое покрытие и покрытие usecase + domain
make test-integration   # то же + интеграционные тесты на настоящем PostgreSQL (тег integration)
make lint               # golangci-lint, включая depguard
make mutate             # мутационное тестирование internal/domain и internal/usecase
```

Интеграционным тестам нужны `DATABASE_URL` и `BROKER_BROKERS` (их кладёт в
`.env` `tripgoctl`, `make` экспортирует их сам); брокерные тесты заводят себе
свои топики и группу и удаляют их после себя. Unit-тесты не требуют БД: usecase проверяются с
`gomock`-моками, хендлеры — через `httptest`. Покрытие `usecase` и `domain` —
100% (требование — не ниже 50%).

### Мутационное тестирование

Прогон `gremlins` (`make mutate`) по `internal/domain` и `internal/usecase` и
ручные мутанты, которые `gremlins` не создаёт (убрать вызов, подменить поле,
перепутать статус). Покрытие показывает, что строка выполнялась, но не то, что
её проверили, поэтому важны именно выжившие.

| Прогон | Мутантов | Убито | Выжило | Не покрыто |
|---|---|---|---|---|
| `gremlins`, `internal/domain` (все операторы) | 28 | 28 | 0 | 0 |
| `gremlins`, `internal/usecase` (все операторы) | 20 | 18 | 0 | 2 |
| Ручные мутанты, **до** | 28 (жизнеспособных) | 22 | 6 | — |
| Ручные мутанты, **после** | 28 (жизнеспособных) | 27 | 1 | — |

Разбор:

- Два «не покрыто» от `gremlins` — артефакт: условия `}); err != nil` и
  `case err == nil` стоят в `create/usecase.go` сразу после замыкания, и
  `gremlins` не относит их строки к покрытым блокам. Проверено вручную:
  инверсия каждого условия краснит тесты.
- Шесть выживших ручных мутантов были одной проблемой: `requestHash` в
  `create` не проверялся по отдельным полям. Если убрать из хэша `user_id`,
  широту или долготу начала и конца или перепутать начало и конец, то тесты
  оставались зелёными, и сервис принял бы запрос с тем же ключом, но другим
  телом за повтор. Закрыто шестью строками в таблице
  `TestExecute_KnownKey` (другой пользователь, по одной координате и
  перестановка начала и конца).
- Один выживший мутант (в хэше поменять местами начало и конец при
  вычислении) — эквивалентный: хэш сравнивается только с хэшем, посчитанным
  той же функцией, поэтому порядок полей внутри него не влияет на поведение.
  Убить его нельзя.
- Мутант «читать поездку без `FOR UPDATE`» не компилируется: интерфейс
  `tripRepository` в `finish` не содержит обычного `GetByID`, так что ошибку
  отлавливает компилятор.

Ручная проверка (после `make run` или `docker compose up`; нужны `curl`,
`jq` и `uuidgen`). Команды запускаются из корня репозитория. Новый UUID
водителя при каждом запуске не даёт старым активным поездкам повлиять на
результат проверки:

```bash
BASE_URL=http://localhost:8080
DRIVER_ID=$(uuidgen)
cat > /tmp/tripgo-trip.json <<JSON
{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
 "driver_id":"$DRIVER_ID",
 "start_point":{"latitude":59.9398,"longitude":30.3146},
 "end_point":{"latitude":59.9290,"longitude":30.3626},
 "price":1450}
JSON

# 201 Created: заголовок Location и JSON с id
curl -sS -D /tmp/tripgo-headers -o /tmp/tripgo-created.json \
  -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -d @/tmp/tripgo-trip.json
cat /tmp/tripgo-headers
jq . /tmp/tripgo-created.json
TRIP_ID=$(jq -r .id /tmp/tripgo-created.json)

# тот же водитель, пока поездка активна: 409 driver_busy
curl -sS -i -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -d @/tmp/tripgo-trip.json

curl -sS "$BASE_URL/api/v1/trips/$TRIP_ID" | jq
curl -sS -i -X POST "$BASE_URL/api/v1/trips/$TRIP_ID/finish"  # 200
curl -sS -i -X POST "$BASE_URL/api/v1/trips/$TRIP_ID/finish"  # 409 trip_completed

# первый запрос с ключом: 201; повтор с тем же ключом и телом: 200, тот же id
IDEMPOTENCY_KEY=$(uuidgen)
curl -sS -i -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -H "Idempotency-Key: $IDEMPOTENCY_KEY" \
  -d @/tmp/tripgo-trip.json
curl -sS -i -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -H "Idempotency-Key: $IDEMPOTENCY_KEY" \
  -d @/tmp/tripgo-trip.json

# тот же ключ, но другая цена: 409 idempotency_conflict
jq '.price = 1500' /tmp/tripgo-trip.json > /tmp/tripgo-changed.json
curl -sS -i -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -H "Idempotency-Key: $IDEMPOTENCY_KEY" \
  -d @/tmp/tripgo-changed.json

# 20 одновременных запросов новому водителю: один 201, остальные 409
jq --arg driver "$(uuidgen)" '.driver_id = $driver' \
  /tmp/tripgo-trip.json > /tmp/tripgo-race.json
seq 20 | xargs -P20 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST "$BASE_URL/api/v1/trips" -H 'content-type: application/json' \
  -d @/tmp/tripgo-race.json | sort | uniq -c

# 20 одновременных завершений одной поездки: один 200, остальные 409
jq --arg driver "$(uuidgen)" '.driver_id = $driver' \
  /tmp/tripgo-trip.json > /tmp/tripgo-finish.json
FINISH_ID=$(curl -sS -X POST "$BASE_URL/api/v1/trips" \
  -H 'content-type: application/json' -d @/tmp/tripgo-finish.json | jq -r .id)
seq 20 | xargs -P20 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST "$BASE_URL/api/v1/trips/$FINISH_ID/finish" | sort | uniq -c

curl -sS -i "$BASE_URL/health"  # 200, без обращения к БД
curl -sS -i "$BASE_URL/ready"   # 200 при доступной БД
```

`make generate` повторно создаёт `internal/generated/api.gen.go` из
`contracts/openapi/trip-service.openapi.yaml`. Миграции можно проверить
командой `go tool goose -dir migrations postgres "$DATABASE_URL" status`;
для неё нужно загрузить переменные из `.env` в текущую оболочку (например,
`set -a; . ./.env; set +a`). `make migrate` применяет все новые миграции.

## Что сделано

- HTTP-ручки создания, получения и завершения поездки, а также `/health` и
  `/ready` — по [OpenAPI-контракту](contracts/openapi/trip-service.openapi.yaml).
  `oapi-codegen` генерирует типы, серверный
  интерфейс и роутинг (`make generate`); хендлеры лежат в `internal/http/`.
- Хранение поездок и истории статусов в PostgreSQL, миграции через `goose`
  (`migrations/`).
- Запрет двух активных поездок у одного водителя.
- Создание и завершение поездки обновляют `trips` и `trip_status_history`
  в одной транзакции.
- Грейсфул-шатдаун по `SIGTERM` с ожиданием текущих запросов
  (`SHUTDOWN_TIMEOUT`).
- `/health` и `/ready`: `/ready` проверяет соединение с БД и отдаёт `503`,
  если её нет.
- Координаты поездки: `POST` и `GET /api/v1/trips/{tripId}/positions`,
  фоновый опрос молчащих поездок через Push Service — см. раздел
  «Опрос устаревших поездок».

- gRPC-сервер рядом с HTTP, гейтвей Push Service по gRPC, событие о завершённой
  поездке, consumer команд с идемпотентностью и DLQ — см. раздел «gRPC и события».

### Бонусные задания

- **Идемпотентность `POST /api/v1/trips`** по заголовку `Idempotency-Key`:
  повторный запрос с тем же ключом и тем же телом возвращает ту же поездку и
  `200`; тот же ключ с другим телом — `409 idempotency_conflict`. Проверено
  в том числе на конкурентной гонке (5 параллельных запросов с одним новым
  ключом → один `201`, остальные `200` с тем же `trip_id`). Ключ хранится
  **24 часа** с первого успешного создания; при следующем запросе с ключом
  просроченные записи удаляются. Поездки и их история при этом сохраняются.
- **Dockerfile с многостадийной сборкой** (`deploy/Dockerfile`): стадия
  `builder` на `golang:1.27-alpine` собирает статический бинарь
  (`CGO_ENABLED=0`, `-trimpath -ldflags="-s -w"`), итоговый образ — на
  `gcr.io/distroless/static-debian12:nonroot` (без shell, пакетного
  менеджера, исходников и тулчейна), процесс запускается под `nonroot`
  (uid 65532). Итоговый размер образа — **около 20.7 MB**. Запуск рядом с
  PostgreSQL — через `deploy/docker-compose.yml`.

## Решения

**Уровень изоляции транзакций — Read Committed** (значение PostgreSQL по
умолчанию), задаётся в `internal/infra/postgres/transaction/manager.go` при
открытии транзакции.
Правило "один активный рейс на водителя" обеспечено не
`SELECT` внутри транзакции (это не защитило бы от гонки — оба конкурентных
запроса прошли бы проверку раньше, чем любой из них вставил строку), а
частичным уникальным индексом `trips_one_active_per_driver_idx` на уровне
БД (`driver_id WHERE status = 'active'`). Поэтому более строгий уровень
изоляции не нужен.

**Менеджер транзакций** (`internal/infra/postgres/transaction`, `Manager.Do`)
открывает транзакцию, кладёт её в `context.Context` и вызывает переданную
функцию с обогащённым контекстом; `nil` на выходе — `COMMIT`, ошибка или
паника — `ROLLBACK` и проброс наружу. Usecase видит только интерфейс
`txManager` из своего `contract.go`. Репозитории не получают транзакцию
аргументом метода: они достают её из контекста через
`transaction.TxFromContext` и работают одинаково что с пулом, что с
транзакцией. Вложенный вызов `Do` внутри `Do` переиспользует уже открытую
транзакцию, а не открывает вторую.

**Запрет двух активных поездок у одного водителя** обеспечен частичным
уникальным индексом `trips_one_active_per_driver_idx` (`driver_id WHERE
status = 'active'`, см. `migrations/20260927181004_create_trips.sql`).
Конкурентная вставка второй активной поездки тому же водителю падает по
`unique_violation`; репозиторий (`internal/repository/trip`) распознаёт
эту ошибку по имени constraint'а и возвращает `ErrDriverBusy`, который
хендлер превращает в `409 driver_busy`.

**Конкурентное завершение:** usecase `finish` в одной транзакции читает
поездку через `SELECT ... FOR UPDATE`, вызывает доменный метод `Trip.Finish`,
сохраняет поездку и пишет строку истории. Блокировка строки выстраивает
конкурентные завершения в очередь: первый переводит поездку в `completed`,
остальные после снятия блокировки видят статус `completed` и получают
`409 trip_completed`. Правило перехода статусов лежит в домене, а не в SQL.

**Проверки состояния:** `/health` отвечает `200`, пока работает процесс, и
не обращается к БД. `/ready` проверяет PostgreSQL с таймаутом и отвечает
`503`, если сервис пока не может обслуживать запросы. Разделение позволяет
убрать временно неготовый экземпляр из трафика, не перезапуская живой процесс.

**Идемпотентность** (`internal/repository/idempotency`,
`internal/usecase/trip/create`) хранит по каждому `Idempotency-Key` SHA-256
хэш тела запроса и `id` созданной поездки. Внутри одной транзакции строка в
`idempotency_keys` вставляется *раньше* строки в `trips`: `PRIMARY KEY` на
`key` — это и уникальность, и защита от гонки (конкурентный `INSERT` с тем
же новым ключом падает по `unique_violation`, а не создаёт вторую поездку).
Порядок вставок важен: если бы ключ фиксировался после создания поездки,
конкурентные запросы с одним и тем же новым ключом сначала натыкались бы на
`trips_one_active_per_driver_idx` (у них у всех один и тот же `driver_id`) и
получали бы `409 driver_busy` вместо честного повторного `200`. Поскольку
на момент вставки ключа строки в `trips` ещё не существует, внешний ключ
`idempotency_keys.trip_id → trips.id` объявлен `DEFERRABLE INITIALLY
DEFERRED` — проверка переносится на `COMMIT`, к которому обе строки уже на
месте. Перед каждым запросом с ключом сервис удаляет записи старше 24 часов;
повтор после этого срока обрабатывается как новый запрос и подчиняется
обычным правилам создания поездки, включая запрет второй активной поездки
водителю.
