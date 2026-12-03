# Smart Warehouse: Event-Driven State Management with Cassandra

Домашнее задание №6. WMS Service публикует складские операции в Kafka (Avro, Schema Registry). Consumer Service читает их с семантикой at-least-once, считает новое состояние и записывает его в кластер Cassandra из трёх нод. Проблемные события уходят в DLQ. Prometheus и Grafana показывают лаг, скорость обработки и ошибки. Сервисы написаны на Python 3.12.

```mermaid
flowchart LR
    Client[curl / Swagger] -->|POST /events| WMS[WMS Service<br/>FastAPI]
    Gen[Генератор] --> WMS
    WMS -->|id схемы| SR[Schema Registry<br/>BACKWARD]
    WMS -->|Avro, key = product_id / order_id| K[(Kafka<br/>warehouse-events, 3 партиции)]
    K --> C[Consumer Service<br/>warehouse-state-consumer]
    SR -.->|схема и версия по id| C
    C -->|чтение QUORUM<br/>LOGGED BATCH QUORUM| CS[(Cassandra: 3 ноды<br/>RF = 3)]
    C -->|после записи: commit offset| K
    C -->|проблемные события, JSON| DLQ[(warehouse-events-dlq)]
    C -->|/metrics| P[Prometheus + алерты]
    L[lag-exporter] -->|/metrics| P
    K -.->|committed / latest offset| L
    P --> G[Grafana]
```

## Запуск

```bash
docker-compose up
```

Старт с нуля занимает около полутора минут (не считая загрузки и сборки образов): ноды Cassandra входят в кольцо по одной, одноразовые контейнеры создают топики, регистрируют схемы и применяют миграции. Docker'у нужно около 5 ГБ памяти (три ноды Cassandra занимают по 1 ГБ). Для Colima: `colima start --cpu 4 --memory 6`.

| Что | Адрес |
| --- | --- |
| WMS Service (Swagger) | http://localhost:8000/docs |
| Consumer: health и метрики | http://localhost:8001/health, http://localhost:8001/metrics |
| lag-exporter | http://localhost:8002/metrics |
| Schema Registry | http://localhost:8081/subjects |
| Prometheus, алерты | http://localhost:9090/alerts |
| Grafana, дашборд Smart Warehouse Consumer | http://localhost:3000 (просмотр без входа, `admin` / `admin`) |

Генератор WMS постоянно публикует около 2 валидных событий в секунду по товарам `GEN-SKU-*` и зонам `GEN-ZONE-*`, с ручными проверками он не пересекается. Управление: `POST /generator/stop`, `POST /generator/start`, `GET /generator`.

Остановка с удалением данных: `docker-compose down -v`.

## Тесты

```bash
docker-compose run --rm tests
```

58 тестов: правила обработки без инфраструктуры ([test_domain.py](tests/test_domain.py), [test_clock.py](tests/test_clock.py)) и E2E-сценарии 1–5, 8 и часть 6–7 на живом стеке ([test_scenarios.py](tests/test_scenarios.py)). Каждый прогон использует свои товары и зоны, запускать можно сколько угодно раз.

Сценарии, которые останавливают контейнеры, запускаются с хоста (нужны bash, curl и docker):

| Скрипт | Что показывает |
| --- | --- |
| [scenario6_cluster.sh](scripts/scenario6_cluster.sh) | сценарий 6: работа без одной ноды, CL ONE / QUORUM / ALL, потеря кворума и восстановление |
| [scenario7_lag.sh](scripts/scenario7_lag.sh) | сценарий 7: остановка consumer'а, рост лага, срабатывание и снятие алерта |
| [crash_recovery.sh](scripts/crash_recovery.sh) | `kill -9` consumer'а посреди потока: ничего не потеряно и не применено дважды |
| [write_errors.sh](scripts/write_errors.sh) | почему запись с CL=ALL плоха; рост `cassandra_write_errors_total` |

## Сценарии вручную

```bash
send() { curl -s -X POST localhost:8000/events -H 'Content-Type: application/json' -d "$1"; echo; }
cql()  { docker exec cassandra-1 cqlsh -k warehouse -e "CONSISTENCY QUORUM; $1"; }
```

`event_id` и `timestamp` можно не передавать, WMS подставит UUID и текущее время.

**1. Базовый цикл**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
cql "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
send '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'
send '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'
send '{"event_type":"ORDER_CREATED","order_id":"ORDER-1","items":[{"product_id":"SKU-001","quantity":15}]}'
cql "SELECT * FROM orders_by_id WHERE order_id='ORDER-1'"
send '{"event_type":"ORDER_COMPLETED","order_id":"ORDER-1"}'
cql "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
```

Итог: ZONE-A available=25, reserved=30; ZONE-B available=20.

**2. Идемпотентность**: отправить дважды, останется 50.

```bash
send '{"event_id":"7c9e6679-7425-40de-944b-e07fc1f90ae7","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
send '{"event_id":"7c9e6679-7425-40de-944b-e07fc1f90ae7","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'"
docker logs consumer 2>&1 | grep outcome=duplicate | tail -1
```

**3. Консистентность таблиц**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A'; SELECT * FROM inventory_by_product WHERE product_id='SKU-003'; SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A'"
```

**4. События вне порядка**: останется 80.

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp":"2026-04-01T12:00:00Z"}'
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp":"2026-04-01T12:05:00Z"}'
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp":"2026-04-01T12:02:00Z"}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'"
cql "SELECT event_ts, event_type, outcome, changes FROM event_history_by_product WHERE product_id='SKU-004' AND month='2026-04'"
```

**5. Dead Letter Queue**

```bash
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
curl -s -X POST localhost:8000/events/raw -d 'not avro at all'; echo
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000 2>/dev/null
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":10}'
cql "SELECT * FROM inventory_by_product WHERE product_id='SKU-005'"
```

**6. Кластер**: `scripts/scenario6_cluster.sh` или вручную `docker exec cassandra-1 nodetool status`, `docker stop cassandra-2`, событие, `docker start cassandra-2`. Уровни консистентности при остановленной ноде:

```bash
for level in ONE QUORUM ALL; do docker exec cassandra-1 cqlsh -k warehouse -e "CONSISTENCY $level; SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"; done
```

**7. Мониторинг**: `scripts/scenario7_lag.sh` или вручную `docker stop consumer`, посмотреть Grafana и http://localhost:9090/alerts, `docker start consumer`.

**8. Эволюция схемы**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":10}'
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-B","quantity":20,"supplier_id":"SUP-001"}'
cql "SELECT zone_id, available_quantity, supplier_id FROM inventory_by_product WHERE product_id='SKU-008'"
curl -s localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions; echo
curl -s localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions/1; echo
curl -s localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions/2; echo
```

## 1. Consumer: at-least-once

Код: [worker.py](consumer/app/worker.py). Group id `warehouse-state-consumer`, `enable.auto.commit=false`, `auto.offset.reset=earliest`.

Порядок действий для каждого сообщения: декодировать → проверить дубль и прочитать состояние → посчитать новое состояние → записать batch в Cassandra → **синхронно закоммитить offset**. Offset коммитится и для событий, результат которых сохранён иначе: устаревшее событие (запись в `processed_events`) и DLQ (после подтверждения брокера). Если процесс упал до коммита, событие придёт снова и будет распознано как дубль. Это проверяет [crash_recovery.sh](scripts/crash_recovery.sh): 500 событий, три `kill -9`, результат ровно 500.

Пример лога:

```
event processed event_id=3a0e17a5-… event_type=PRODUCT_SHIPPED schema_version=1 partition=0 offset=71 outcome=applied duration_ms=19.0
```

Ошибки делятся на два вида:

- **Плохое событие** (невалидное, нарушает бизнес-правило, не декодируется, баг в коде): DLQ, обработка идёт дальше.
- **Плохая инфраструктура** (нет кворума Cassandra, недоступны Schema Registry или DLQ): событие ни в чём не виновато. Consumer ставит партиции на паузу, продолжает делать `poll` (не выпадает из группы) и повторяет то же событие с задержкой 1–15 с. Offset не коммитится, растёт лаг, `/health` отвечает 503.

**Ключ Kafka:** `product_id` для товарных событий и `order_id` для заказов. Все события товара лежат в одной партиции и сохраняют порядок, `ORDER_COMPLETED` не может обогнать свой `ORDER_CREATED`.

Заказ и приёмка его товара лежат в разных партициях, взаимный порядок не гарантирован. Если `ORDER_CREATED` не хватает остатка, consumer приостанавливает только эту партицию и повторяет до 3 раз через 1 с: остальные партиции за это время могут принести приёмку. После этого событие уходит в DLQ с кодом `INSUFFICIENT_STOCK`.

## 2. Модель данных Cassandra

Миграции: [cassandra/migrations](cassandra/migrations), применяются контейнером `cassandra-migrations` ([migrate.sh](cassandra/migrate.sh)), журнал в `warehouse.schema_migrations`.

Одна таблица на один запрос, JOIN нет, остаток намеренно хранится трижды.

| Таблица | Запрос | Partition key | Clustering key | Почему так |
| --- | --- | --- | --- | --- |
| `inventory_by_product_zone` | остаток товара в зоне | `(product_id, zone_id)` | нет | точечное чтение: полный ключ, одна строка, нагрузка равномерно разложена по кольцу |
| `inventory_by_product` | все зоны товара и итоги | `product_id` | `zone_id` | партиция = товар, зон у товара немного. `total_available` и `total_reserved` хранятся в static-колонках: один запрос возвращает и итоги, и разбивку по зонам |
| `inventory_by_zone` | все товары зоны | `zone_id` | `product_id` | партиция = зона, товары отсортированы |
| `orders_by_id` | заказ с позициями | `order_id` | `product_id, zone_id` | шапка заказа в static-колонках, строки: что и откуда зарезервировано. `ORDER_COMPLETED` отгружает ровно это |
| `processed_events` | обработано ли событие | `event_id` | нет | точечное чтение. TTL 14 дней вдвое больше хранения топика (7 дней): Kafka не может повторить событие, о котором таблица уже забыла |
| `event_history_by_product` | аудит товара за месяц | `(product_id, month)` | `event_ts DESC, event_id` | бакет по месяцу ограничивает размер партиции, новые события первыми |

Почему не counter-колонки: counter-обновление не идемпотентно (повтор после таймаута удвоит результат) и не может быть в одном batch с обычными таблицами. Consumer читает текущее состояние и записывает **абсолютные** значения.

Источник истины для расчёта — `inventory_by_product`: всё состояние товара лежит в одной партиции, читается одним запросом и пишется атомарно. Итоги каждый раз пересчитываются из строк зон и не могут с ними разойтись.

## 3. Обработка событий

Правила: [domain.py](consumer/app/domain.py). Это чистые функции «событие + состояние → новое состояние» без ввода-вывода, поэтому результат детерминирован и проверяется unit-тестами.

| Событие | Изменение |
| --- | --- |
| `PRODUCT_RECEIVED` | `available += q` |
| `PRODUCT_SHIPPED` | `available -= q` |
| `PRODUCT_MOVED` | `available -= q` в зоне A, `+= q` в зоне B |
| `PRODUCT_RESERVED` | `available -= q`, `reserved += q` |
| `PRODUCT_RELEASED` | `reserved -= q`, `available += q` |
| `INVENTORY_COUNTED` | `available = counted_quantity`, резерв не меняется |
| `ORDER_CREATED` | заказ `CREATED`, резерв по каждой позиции; если не хватает хотя бы одной, не резервируется ничего |
| `ORDER_COMPLETED` | заказ `COMPLETED`, `reserved -= q` по строкам заказа |

Если в позиции заказа нет `zone_id`, зона выбирается детерминированно: сначала зоны с большим остатком, при равенстве по имени. При нехватке в одной зоне резерв берётся из нескольких. Остаток и резерв не могут стать отрицательными.

## 4. Идемпотентность

- Перед обработкой consumer проверяет `event_id` в `processed_events` и пропускает дубль.
- Отметка об обработке пишется **в том же logged batch**, что и состояние: не бывает состояния без отметки и отметки без состояния.
- Повтор batch после таймаута с неизвестным исходом безопасен: значения абсолютные.
- Отдельный случай: процесс упал, пока batch применён наполовину (партиция товара записана, отметки ещё нет). В строке `inventory_by_product` хранится `last_event_id`: если её уже записало это же событие, изменение второй раз не применяется, а остальные таблицы дописываются. Тест: `test_half_applied_batch_is_completed_and_not_applied_twice`.

## 5. Консистентность денормализованных таблиц

Одно событие = один `LOGGED BATCH` ([store.py](consumer/app/store.py)): три таблицы остатков, заказ, история и отметка об обработке. Таблицы имеют разные partition key, то есть разные реплики, поэтому нужен именно logged batch. Координатор сначала сохраняет batch в batchlog на двух нодах, и если он умрёт на полпути, оставшуюся часть допишут другие. Цена: дополнительная запись в batchlog. Unlogged batch такой гарантии не даёт.

Logged batch даёт атомарность, но не изоляцию: параллельный читатель может на миллисекунды увидеть одну таблицу раньше другой. Сам consumer от этого защищён: он читает одну партицию и обрабатывает события последовательно.

## 6. События вне порядка

Подход: timestamp с проверкой. Для каждой пары (товар, зона) хранится `last_event_ts`. Событие с меньшим временем игнорируется, записывается в `processed_events` и в историю с `outcome = STALE`.

- Равные timestamp не считаются устаревшими: две операции могут произойти в одну миллисекунду, а дубли отсекает `event_id`.
- Зоны одного товара независимы.
- `PRODUCT_MOVED` устарел, если устарел хотя бы для одной из двух зон: половина перемещения создала бы или потеряла товар.
- Заказы сравниваются с последним событием своего заказа и не двигают `last_event_ts` остатка. Они идут в другом потоке (ключ `order_id`), и заказ, обогнавший приёмку, иначе сделал бы её «устаревшей».
- WMS сам ставит время, которое не идёт назад ([clock.py](wms/app/clock.py)). Системные часы могут шагнуть назад: Colima на macOS корректирует часы VM на −140 мс каждые 10 с, и без этой защиты события, опубликованные сразу после шага, отбрасывались бы как устаревшие. Явно переданный `timestamp` не меняется.
- Событие дальше суток в будущем отклоняется (`MAX_EVENT_FUTURE_SECONDS`): иначе оно сделало бы устаревшими все следующие.

## 7. Dead Letter Queue

Топик `warehouse-events-dlq`, JSON, код: [dlq.py](consumer/app/dlq.py). Consumer ждёт подтверждения брокера и только потом коммитит offset.

```json
{
  "original_event": {"event_id": "…", "event_type": "PRODUCT_SHIPPED", "timestamp": "2026-11-24T18:00:20.113Z", "product_id": "SKU-005", "zone_id": "ZONE-A", "quantity": -5},
  "original_message_base64": "AAAAAAlI…",
  "error_reason": "Invalid quantity: -5 (must be positive)",
  "error_code": "VALIDATION_ERROR",
  "error_stacktrace": null,
  "failed_at": "2026-11-24T18:00:20.131Z",
  "kafka_metadata": {"topic": "warehouse-events", "partition": 2, "offset": 41, "key": "SKU-005", "timestamp": "2026-11-24T18:00:20.114Z"},
  "schema": {"subject": "warehouse-events-warehouse.events.ProductShipped", "version": 1, "id": 9}
}
```

`original_message_base64` — точные байты сообщения: их достаточно, чтобы повторить событие, в том числе если оно не декодируется (тогда `original_event` равен `null`).

| Код | Причина |
| --- | --- |
| `DESERIALIZATION_ERROR` | не Avro, неизвестный id схемы, повреждённое тело |
| `UNSUPPORTED_SCHEMA_VERSION` | версия схемы, для которой в consumer нет обработчика |
| `VALIDATION_ERROR` | количество ≤ 0, пустой идентификатор, не UUID, время из далёкого будущего, пустой заказ |
| `INSUFFICIENT_STOCK`, `INSUFFICIENT_RESERVE` | не хватает остатка или резерва |
| `ORDER_NOT_FOUND`, `ORDER_ALREADY_EXISTS`, `INVALID_ORDER_STATE` | недопустимый переход заказа |
| `INTERNAL_ERROR` | непредвиденная ошибка, в сообщении есть stacktrace |

Событие из DLQ не помечается обработанным: после исправления причины его можно отправить повторно с тем же `event_id`. WMS проверяет только структуру запроса, бизнес-правила проверяет consumer, поэтому `quantity = -5` публикуется и гарантированно попадает в DLQ.

## 8. Кластер Cassandra и consistency levels

Три ноды `cassandra-1..3`, `NetworkTopologyStrategy`, `dc1: 3`: каждая строка лежит на всех нодах. Адреса нод фиксированы, чтобы нода сохраняла место в кольце после перезапуска.

- **Запись: QUORUM** (2 из 3). Данные на большинстве нод, потеря одной ноды ничего не останавливает.
- **Чтение: QUORUM.** Consumer делает read-modify-write: новое значение вычисляется из прочитанного. `R + W > RF` (2 + 2 > 3) гарантирует, что чтение увидит последнюю запись. С `ONE` запрос может попасть на реплику, которая пропустила запись (например, только что вернулась после простоя): consumer посчитает остаток от старого значения и перезапишет им новое, а проверка дублей не увидит отметку. Это потеря данных ради небольшого выигрыша в задержке. Чтение `ONE` уместно для отчётов, где допустима небольшая задержка.

| Остановлено нод | ONE | QUORUM | ALL |
| --- | --- | --- | --- |
| 0 | да | да | да |
| 1 | да | да | нет: `required_replicas: 3, alive_replicas: 2` |
| 2 | да | нет: `required_replicas: 2, alive_replicas: 1` | нет |

Результаты получены [scenario6_cluster.sh](scripts/scenario6_cluster.sh). При одной остановленной ноде события обрабатываются, `cassandra_write_errors_total` не растёт. При двух consumer ждёт, `/health` отвечает 503, после возвращения нод накопленные события обрабатываются без потерь. Уровни меняются переменными `CASSANDRA_WRITE_CONSISTENCY` и `CASSANDRA_READ_CONSISTENCY`: [write_errors.sh](scripts/write_errors.sh) показывает, что с записью `ALL` одна упавшая нода останавливает обработку.

## 9. Мониторинг

Метрики consumer'а ([metrics.py](consumer/app/metrics.py), [lag.py](consumer/app/lag.py)):

| Метрика | Тип | Labels |
| --- | --- | --- |
| `consumer_lag` | Gauge | `topic`, `partition` |
| `events_processed_total` | Counter | `event_type` |
| `event_processing_duration_seconds` | Histogram | |
| `cassandra_write_errors_total`, `cassandra_read_errors_total` | Counter | |
| `events_skipped_total` | Counter | `reason`: `duplicate`, `stale` |
| `events_dlq_total` | Counter | `error_code` |
| `event_retries_total` | Counter | `reason` |

`/health` возвращает 200, если брокер отвечает, партиции назначены, цикл обработки жив **и** доступен кворум Cassandra (пробное чтение с QUORUM). Иначе 503 с причиной.

**Зачем lag-exporter.** Остановленный consumer не может сообщить о собственном лаге, а именно тогда лаг и важен. Поэтому `consumer_lag` считает и отдельный процесс на том же коде ([lag_exporter.py](consumer/app/lag_exporter.py)): он спрашивает у брокера committed offsets группы, не вступая в неё. Запросы объединяют источники через `max by (topic, partition)`.

Алерты ([alerts.yml](monitoring/prometheus/alerts.yml)): `ConsumerLagHigh` (сумма лага > 20 дольше 10 с), `ConsumerDown`, `CassandraErrors`, `EventsInDLQ`. Дашборд: лаг по партициям с порогом алерта, throughput по типам событий, ошибки Cassandra, длительность обработки, пропущенные и отклонённые события, состояние алертов.

## 10. Эволюция схем

Схемы: [schemas](schemas), `<событие>/v<N>.avsc`. В одном топике живут разные события, поэтому subject = `<topic>-<имя записи>` (TopicRecordNameStrategy): у каждого события своя история версий. Контейнер `schema-init` ([register_schemas.py](wms/app/register_schemas.py)) выставляет совместимость `BACKWARD`, проверяет и регистрирует каждую версию. Несовместимая схема останавливает запуск.

**BACKWARD** означает, что новая схема умеет читать данные, записанные старой. В топике ещё лежат V1-события, а consumer обновляется первым и должен читать и их, и V2. Допустимо добавить поле с default или удалить поле.

`ProductReceived`: V1 — `product_id, zone_id, quantity`; V2 добавляет `supplier_id: ["null", "string"], default null`. WMS пишет V2, если передан `supplier_id`, иначе V1 (можно указать явно: `schema_version`).

Consumer ([decoder.py](consumer/app/decoder.py), [events.py](consumer/app/events.py)) берёт id схемы из сообщения, узнаёт в Schema Registry номер версии и выбирает обработчик по паре (запись, версия) в таблице `PARSERS`. Обе версии превращаются в одно каноническое событие, у V1 `supplier_id = None`. Поставщик последней приёмки пишется в колонку `supplier_id` таблиц остатков, поставщик каждого события в `event_history_by_product`. Для V1 в колонке null. Неизвестная версия уходит в DLQ с кодом `UNSUPPORTED_SCHEMA_VERSION`, а не обрабатывается наугад.

**Как добавить новую версию события:**

1. Скопировать `schemas/<событие>/v<N>.avsc` в `v<N+1>.avsc` и добавить поле с default.
2. Добавить миграцию `cassandra/migrations/<номер>_<имя>.cql` с `ALTER TABLE … ADD IF NOT EXISTS`.
3. В [events.py](consumer/app/events.py) добавить поле в каноническое событие, написать парсер версии N+1 и внести его в `PARSERS`. В парсерах старых версий задать значение по умолчанию.
4. В [store.py](consumer/app/store.py) записать новую колонку.
5. Обновить consumer раньше продюсера: `docker-compose up -d --build schema-init cassandra-migrations consumer`. Схема пройдёт проверку совместимости, миграция применится, consumer начнёт понимать обе версии.
6. Научить WMS новой версии ([wms/app/events.py](wms/app/events.py)) и обновить его: `docker-compose up -d --build wms`.
7. Проверить версии: `curl localhost:8081/subjects/<subject>/versions`.

## Ограничения

- **Один экземпляр consumer'а** (`container_name` не даёт запустить второй). Read-modify-write без блокировок корректен, пока у товара один писатель. Товарные события это гарантирует ключ `product_id`, но заказ меняет несколько товаров и лежит в другой партиции. Один экземпляр обрабатывает все партиции последовательно, гонки нет. Для масштабирования понадобились бы LWT-блокировки по товару или разбиение заказа на команды с ключом `product_id` (сага).
- Относительный порядок заказов и товарных событий не гарантирован (разные партиции). `INVENTORY_COUNTED`, обогнавший более ранний заказ, посчитает остаток без его резерва.
- Защита от наполовину применённого batch опирается на последнее событие строки. Если сразу после падения раньше прерванного события обработается заказ на тот же товар из другой партиции, она не сработает. Полная защита требует журнала намерений.
- Устаревшее событие отбрасывается целиком, как требует задание, хотя физически операция была. Расхождение исправляет инвентаризация, найти такие события можно по `outcome = STALE`.
- Время разных источников событий (несколько WMS, клиенты со своим `timestamp`) не синхронизировано: при расхождении часов событие может быть признано устаревшим. Этого лишён `sequence_number` на сущность, но его пришлось бы выдавать централизованно.
- Вместимость зоны не проверяется: ни одно событие её не несёт.
- Kafka из одного брокера: отказоустойчивость в задании требуется от Cassandra.
- Подсеть `172.30.60.0/24` занята адресами нод; при конфликте её нужно заменить в [docker-compose.yml](docker-compose.yml).

## Где реализованы требования

| Пункт | Реализация |
| --- | --- |
| Общие | [docker-compose.yml](docker-compose.yml), [migrate.sh](cassandra/migrate.sh), [register_schemas.py](wms/app/register_schemas.py) |
| 1. At-least-once | [worker.py](consumer/app/worker.py) |
| 2. Модель данных | [cassandra/migrations](cassandra/migrations) |
| 3. Обработка событий | [domain.py](consumer/app/domain.py) |
| 4. Идемпотентность | `processed_events`, [store.py](consumer/app/store.py), [domain.py](consumer/app/domain.py) |
| 5. Консистентность | `Store.save` в [store.py](consumer/app/store.py) |
| 6. Вне порядка | `ensure_fresh` в [domain.py](consumer/app/domain.py) |
| 7. DLQ | [dlq.py](consumer/app/dlq.py), [errors.py](consumer/app/errors.py) |
| 8. Кластер | [docker-compose.yml](docker-compose.yml), [scenario6_cluster.sh](scripts/scenario6_cluster.sh) |
| 9. Мониторинг | [metrics.py](consumer/app/metrics.py), [lag.py](consumer/app/lag.py), [main.py](consumer/app/main.py), [monitoring](monitoring) |
| 10. Эволюция схем | [schemas](schemas), [decoder.py](consumer/app/decoder.py), [events.py](consumer/app/events.py), [004_supplier_id.cql](cassandra/migrations/004_supplier_id.cql) |
