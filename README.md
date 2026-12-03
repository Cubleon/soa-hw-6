# Smart Warehouse

WMS принимает складские операции по HTTP и публикует Avro-события в Kafka. Consumer обновляет проекции склада в Cassandra. Для отклонённых событий есть DLQ, для наблюдения за обработкой — Prometheus и Grafana.

## Запуск

Запустите стек из каталога `HW6`.

```bash
docker compose up -d
docker compose ps -a
```

При первом запуске Cassandra последовательно вводит в кластер три узла. После старта кластера контейнер `bootstrap` создаёт топики, применяет CQL-миграции и регистрирует схемы. Успешное завершение `bootstrap` с кодом 0 открывает запуск WMS, consumer и сборщика lag. Данные Cassandra, Kafka, Prometheus и Grafana хранятся в именованных томах.

| Сервис | Адрес по умолчанию |
| --- | --- |
| WMS | `http://localhost:8080/events` |
| Consumer | `http://localhost:8001/health`, `http://localhost:8001/metrics`, `http://localhost:8001/live` |
| Сборщик lag | `http://localhost:8003/metrics` |
| Schema Registry | `http://localhost:8086` |
| Prometheus | `http://localhost:9090/alerts` |
| Grafana | `http://localhost:3000/d/smart-warehouse`, вход `admin` / `warehouse` |

Если порт занят, передайте переменную при запуске, например `GRAFANA_PORT=3306 docker compose up -d`. Для остальных портов есть `WMS_PORT`, `CONSUMER_PORT`, `LAG_EXPORTER_PORT`, `SCHEMA_REGISTRY_PORT` и `PROMETHEUS_PORT`. Kafka и CQL доступны внутри сети Compose.

## Публикация событий

```bash
curl -fsS http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
```

HTTP 202 подтверждает приём сообщения Kafka и возвращает его `event_id`, `partition`, `offset`, `timestamp_us` и версию схемы. Результат обработки виден в Cassandra, DLQ и логах consumer. WMS генерирует UUID и время события при отсутствии этих полей. Для повторной отправки того же события передавайте исходные `event_id` и `timestamp_us`. Время также можно задать через `timestamp` в ISO 8601 с часовым поясом. `schema_version` принимает `1` или `2`, значение по умолчанию — `2`.

| `event_type` | Поля операции | Изменение состояния |
| --- | --- | --- |
| `PRODUCT_RECEIVED` | `product_id`, `zone_id`, `quantity`; в V2 опционально `supplier_id` | Увеличивает доступный остаток и сохраняет поставщика последней приёмки в зоне |
| `PRODUCT_SHIPPED` | `product_id`, `zone_id`, `quantity` | Уменьшает доступный остаток |
| `PRODUCT_MOVED` | `product_id`, `from_zone_id`, `to_zone_id`, `quantity` | Переносит доступный остаток между зонами |
| `PRODUCT_RESERVED` | `product_id`, `zone_id`, `quantity` | Переводит доступные единицы в отдельный резерв вне заказа |
| `PRODUCT_RELEASED` | `product_id`, `zone_id`, `quantity` | Возвращает единицы из резерва вне заказа в доступные |
| `INVENTORY_COUNTED` | `product_id`, `zone_id`, `counted_quantity` | Задаёт доступный остаток, в том числе нулевой |
| `ORDER_CREATED` | `order_id`, `items` из объектов с `product_id`, `zone_id`, `quantity` | Создаёт заказ `CREATED` и резервирует все позиции |
| `ORDER_COMPLETED` | `order_id` | Отгружает резерв по позициям и переводит заказ в `COMPLETED` |

SKU идентифицирует товар. Зона создаётся при первом изменении остатков и получает вместимость из `WAREHOUSE_ZONE_CAPACITY` (по умолчанию 1 000 000 единиц). Занятость зоны учитывает и доступные, и зарезервированные единицы. Заказ может содержать до 20 позиций, чтобы удерживать размер logged batch в пределах Cassandra. Заказы и отдельные резервы используют общий остаток с учётом доли, принадлежащей заказам.

## Модель Cassandra

| Таблица | Partition key | Clustering key | Запрос |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `(product_id, zone_id)` | — | Остаток и резервы одной пары SKU/зона. Составной ключ распределяет пары SKU/зона по токенам |
| `inventory_by_product` | `product_id` | `zone_id` | Все зоны SKU одним запросом. `total_available`, `total_reserved` и `last_event_us` хранятся как `STATIC` на весь SKU |
| `inventory_by_zone` | `zone_id` | `product_id` | Все SKU зоны в одной партиции |
| `zones_by_id` | `zone_id` | — | Вместимость и занятость зоны |
| `orders_by_id` | `order_id` | — | Статус, позиции и время последнего события заказа |
| `events_by_id` | `event_id` | — | Дедупликация и аудит по UUID события |
| `event_plans` | `(kafka_partition, offset_bucket)` | `kafka_offset` | Восстановление записи по координатам Kafka. Один bucket вмещает 10 000 offsets |

```bash
docker exec cassandra-1 cqlsh -e "
  CONSISTENCY QUORUM;
  SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';
  SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';
  SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
```

Все запросы используют первичный ключ. Итоги SKU пересчитываются по изменениям затронутых остатков и доступны без сканирования зон.

## Порядок, повторы и сбои

- В топике `warehouse-events` одна партиция. Заказы могут затрагивать произвольный набор SKU, а перемещения обновляют две зоны. Одна партиция сериализует чтение исходного состояния и запись результата этих операций. Такая схема даёт один активный обработчик склада. Kafka в учебном стенде использует один брокер.
- Группа `warehouse-state-consumer` фиксирует offset синхронно после подтверждённого применения события, проверки существующего UUID или подтверждённой доставки ошибки в DLQ. При сбое Kafka или Cassandra обработчик перечитывает запись с последнего подтверждённого offset. Успешная обработка, дубликаты, пропуски и DLQ видны в логах вместе с UUID, типом, партицией и offset.
- План записи содержит новые абсолютные значения. Consumer сохраняет план по координатам Kafka через `INSERT IF NOT EXISTS` с `SERIAL` и `QUORUM`, затем применяет одним `LOGGED BATCH` остатки, итоги, зону, заказ и аудит. При тайм-ауте consumer повторно применяет сохранённый план с тем же CQL timestamp, даже если строка аудита уже видна. Timestamp записи монотонно растёт по Kafka offset и защищает более новые значения от запоздалого реплея. Доставка того же UUID по другому offset оставляет состояние прежним.
- Cassandra завершает все мутации logged batch, в том числе через replay batchlog после сбоя. Изоляция действует внутри одной партиции. Во время batch и его восстановления отдельные чтения разных партиций могут видеть переходное состояние. Проверка трёх проекций выполняется после commit. [Документация Cassandra о BATCH](https://cassandra.apache.org/doc/stable/cassandra/developing/cql/cql_singlefile.html#batch)
- Для порядка бизнес-событий используется `timestamp_us` по SKU и заказу. Если время события равно или меньше сохранённого времени хотя бы одной затронутой сущности, всё событие получает исход `stale` в аудите. При завершении заказа список затронутых SKU берётся из сохранённых позиций.
- Ошибки формата и бизнес-правил отправляются в `warehouse-events-dlq`. Запись содержит полное декодированное событие, исходные Avro-байты в Base64, причину, код и метаданные Kafka. Для ошибок декодирования доступны исходные байты. DLQ использует at-least-once, при повторе между подтверждением публикации и commit возможны записи с одинаковым ключом `topic:partition:offset`. Инфраструктурный сбой оставляет исходный offset на повторную обработку.

Кластер Cassandra использует три узла в одном DC `warehouse_dc`, разные racks, `NetworkTopologyStrategy` и RF=3. Для чтений и записей используется `QUORUM`. Достаточно двух ответов, поэтому кворумы чтения и последней подтверждённой записи пересекаются. `ONE` может ответить быстрее с одной реплики и вернуть старое значение. `ALL` требует три ответа и теряет доступность при остановке одной ноды. [Документация Cassandra о tunable consistency](https://cassandra.apache.org/doc/4.1/cassandra/architecture/dynamo.html#tunable-consistency)

## Проверка на защите

Запустите проверку после старта стека.

```bash
./tests/demo.sh
```

Скрипт создаёт новые SKU при каждом запуске. Он проверяет все восемь типов событий, три проекции, дубликаты, устаревшие события, запись в DLQ и продолжение обработки после ошибки. Затем скрипт останавливает `cassandra-2`, проводит отгрузку на двух нодах, проверяет `ONE`, `QUORUM`, `ALL` и возвращает третью ноду. Отдельная проверка воспроизводит видимую строку аудита при незакоммиченном offset и проверяет восстановление проекций после рестарта. Скрипт также отправляет V1 и V2 в одном топике.

Для мониторинга скрипт останавливает consumer, отправляет десять событий и ждёт подтверждения алерта `WarehouseConsumerLagHigh`. При возобновлении обработки lag падает до нуля и алерт снимается. Grafana показывает lag по партициям, throughput по типам, ошибки Cassandra и p95 задержки. Lag вычисляется как разность конечного и закоммиченного Kafka offset. Для новой группы без commit используется начальный доступный offset. Независимый сборщик сохраняет наблюдаемость при остановленном consumer. `/health` проверяет назначение партиции, лидер Kafka и доступность чтения Cassandra на `QUORUM`. `/live` проверяет доступность HTTP-процесса.

Чтобы показать DLQ вручную, отправьте событие с отрицательным количеством и прочитайте топик ошибок.

```bash
curl -fsS http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":-5}'

docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000

docker compose logs --tail=30 consumer
```

## Эволюция Avro

Karapace реализует Schema Registry API и Confluent Avro framing. Обе версии используют subject `warehouse-events-value` и одно имя Avro-записи `smartwarehouse.WarehouseEvent`. V2 добавляет поле `supplier_id` типа `["null", "string"]` с `default: null`. Стратегия `BACKWARD` проверяет, что новая схема читает данные предыдущей версии. Consumer определяет версию по ID схемы из Kafka, читает запись её writer schema и явно подставляет `null` для V1. Миграция `002_supplier` добавляет поле в проекции и аудит. [Документация Schema Registry о совместимости](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)

```bash
curl -fsS http://localhost:8086/config/warehouse-events-value
curl -fsS http://localhost:8086/subjects/warehouse-events-value/versions

curl -fsS http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":1,"event_type":"PRODUCT_RECEIVED","product_id":"SCHEMA-1","zone_id":"ZONE-A","quantity":12}'

curl -fsS http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":2,"event_type":"PRODUCT_RECEIVED","product_id":"SCHEMA-2","zone_id":"ZONE-A","quantity":12,"supplier_id":"SUP-001"}'

docker exec cassandra-1 cqlsh -e "
  CONSISTENCY QUORUM;
  SELECT product_id, supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SCHEMA-1' AND zone_id='ZONE-A';
  SELECT product_id, supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id='SCHEMA-2' AND zone_id='ZONE-A';"
```

### Добавление V3

1. Скопируйте V2-схему в `schemas/warehouse-event-v3.avsc`, сохранив полное имя записи. Новому полю назначьте тип и совместимое значение по умолчанию.
2. Добавьте номер версии в `VERSIONS` в `app/registry.py`. `bootstrap` проверит схему через `POST /compatibility/subjects/warehouse-events-value/versions/2` и зарегистрирует её через `POST /subjects/warehouse-events-value/versions`.
3. Если поле нужно хранить, добавьте идемпотентную CQL-миграцию. Расширьте нормализацию события и построение batch, сохранив обработку V1 и V2. Например, при наследовании V3 поля поставщика распространите ветку V2 на V3.
4. Выполните `docker compose up -d --build`. После успешного bootstrap и обновления consumer отправьте записи всех трёх версий и проверьте аудит и проекции.
