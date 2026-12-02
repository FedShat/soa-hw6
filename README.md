# Smart Warehouse

WMS на FastAPI публикует складские события в Kafka. Consumer применяет их к состоянию в Cassandra, предоставляет API чтения и отдаёт метрики в Prometheus.

## Запуск

```bash
docker compose up --build -d
curl -fsS http://localhost:8001/health
```

Compose последовательно подключает три ноды Cassandra к одному кластеру, применяет CQL-миграции, создаёт топики и регистрирует схемы. На первом запуске нужно дождаться завершения инициализации. Статус можно проверить через `docker compose ps -a`. Данные Kafka и Cassandra хранятся в именованных томах. Узлы Cassandra сохраняют адреса в выделенной сети Compose при пересоздании контейнеров.

| Сервис | Адрес |
| --- | --- |
| WMS и OpenAPI | <http://localhost:8000/docs> |
| Consumer и OpenAPI | <http://localhost:8001/docs> |
| Schema Registry | <http://localhost:8081> |
| Prometheus | <http://localhost:9090> |
| Grafana | <http://localhost:3000/d/warehouse-consumer/warehouse-consumer> |

Для локальной Grafana действуют стандартные учётные данные образа `admin/admin`. Все настройки дашборда, источника и алертов загружаются из [JSON в репозитории](monitoring/grafana). Compose монтирует два JSON-файла с расширением `.yaml` внутри контейнера, поскольку Grafana ищет провайдеры дашбордов и источники данных по этому расширению.

## API

```bash
curl -fsS 'http://localhost:8000/events?schema_version=2' \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"receipt-001","event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100,"supplier_id":"SUP-001"}'

curl -fsS http://localhost:8001/events/receipt-001
curl -fsS http://localhost:8001/inventory/products/SKU-001
```

WMS возвращает `202` после подтверждения публикации брокером. Обработка асинхронная. Успешный результат виден в `GET /events/{event_id}` на порту 8001 с `outcome=applied`. WMS генерирует отсутствующие `event_id` и `timestamp`. Для повторной отправки с тем же результатом передайте исходный `event_id`. Свой `timestamp` передавайте в ISO 8601 с часовым поясом. Значение `schema_version` по умолчанию равно 2.

| Событие | Поля помимо `event_id` и `timestamp` |
| --- | --- |
| `PRODUCT_RECEIVED` | `product_id`, `zone_id`, `quantity`, необязательный `supplier_id` в V2 |
| `PRODUCT_SHIPPED` | `product_id`, `zone_id`, `quantity` |
| `PRODUCT_MOVED` | `product_id`, `from_zone_id`, `to_zone_id`, `quantity` |
| `PRODUCT_RESERVED` / `PRODUCT_RELEASED` | `product_id`, `zone_id`, `quantity` |
| `INVENTORY_COUNTED` | `product_id`, `zone_id`, `counted_quantity` |
| `ORDER_CREATED` | `order_id`, `items` с полями `product_id`, `zone_id`, `quantity` |
| `ORDER_COMPLETED` | `order_id` |

`product_id` обозначает SKU. Зона появляется при первой успешной операции. Её вместимость задаёт `DEFAULT_ZONE_CAPACITY` при создании зоны, а занятость равна сумме доступных и зарезервированных единиц. Перемещение и обычная отгрузка расходуют доступный остаток. `ORDER_CREATED` резервирует все позиции, `ORDER_COMPLETED` отгружает их из резерва. Ручное снятие резерва расходует только резерв, созданный через `PRODUCT_RESERVED`. Инвентаризация задаёт доступный остаток и сохраняет резерв.

Состояние читается через следующие маршруты на порту 8001.

- `GET /inventory/products/{product_id}/zones/{zone_id}`
- `GET /inventory/products/{product_id}`
- `GET /inventory/zones/{zone_id}`
- `GET /orders/{order_id}`
- `GET /events/{event_id}`

## Модель Cassandra

Запросы выполняются по ключам. Приложение хранит готовые проекции и агрегаты, чтобы их чтение обходилось без JOIN, `ALLOW FILTERING` и сканирования склада.

| Таблица | Partition key | Clustering key | Запрос |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `product_id` | `zone_id` | Конкретная позиция SKU или все его зоны |
| `inventory_by_product` | `product_id` | — | Общие доступный и зарезервированный остатки SKU |
| `inventory_by_zone` | `zone_id` | `product_id` | Все SKU одной зоны, упорядоченные по SKU |
| `zones` | `zone_id` | — | Вместимость и занятость зоны |
| `orders_by_id` | `order_id` | — | Статус заказа и позиции |
| `event_processing` | `event_id` | — | Идемпотентность, план записи и результат обработки события |

Keyspace `warehouse` использует `NetworkTopologyStrategy` с RF=3 в `warehouse_dc`. Чтения и записи используют `QUORUM`, то есть две реплики из трёх. Кворумы пересекаются, поэтому consumer при вычислении следующего изменения читает подтверждённое состояние. `ONE` требует меньше ответов и может быть быстрее, но чтение с отставшей реплики опасно при вычислении новых остатков. `ALL` требует три ответа и теряет доступность после остановки одной ноды.

## Обработка, повторы и DLQ

Consumer group `warehouse-state-consumer` подтверждает offset синхронно после записи в Cassandra или доставки сообщения в DLQ. В топике `warehouse-events` одна партиция. Она последовательно упорядочивает записи в общие проекции, в том числе перемещения между зонами и заказы с несколькими SKU.

1. Consumer ищет `event_id` в журнале. Подтверждённое событие пропускается.
2. Consumer сравнивает `timestamp` в микросекундах с версией каждой затронутой позиции и, для заказа, с его версией. Если хотя бы одна версия новее или равна, всё событие получает результат `stale`.
3. План записи с абсолютными значениями сохраняется в журнале через `IF NOT EXISTS`. Все проекции, вместимость и состояние заказа обновляются одним `LOGGED BATCH` с `QUORUM`. После подтверждения batch consumer помечает запись журнала завершённой.
4. Если процесс остановится до подтверждения Kafka, consumer при повторе либо пропустит подтверждённую запись, либо продолжит сохранённый план. Повторный batch использует тот же CQL timestamp, вычисленный из исходного offset. Даже запоздавший повтор старого batch не перезапишет ячейки с более высоким offset.

Logged batch даёт атомарное выполнение всех записей за счёт batchlog. При параллельном чтении разных партиций внутри batch читатель может увидеть лишь часть изменений. Дождитесь `applied` в журнале перед проверкой нескольких проекций. При полном сбросе Kafka удаляйте и состояние Cassandra, так как offset входной партиции участвует в выборе CQL timestamp.

Невалидный Avro, ошибки валидации и нарушения складских правил уходят в `warehouse-events-dlq` с причиной, кодом, временем ошибки, метаданными Kafka и полным исходным сообщением. Ошибки доступности Kafka, Cassandra и Schema Registry повторяются с последнего committed offset. Между публикацией в DLQ и коммитом offset возможен повтор DLQ-записи. Её Kafka-ключ содержит исходные topic, partition и offset.

## Мониторинг

`GET /health` проверяет назначение партиции, доступность Kafka и чтение из Cassandra на `QUORUM`. Возвращает `200` при успехе и `503` при потере доступности.

`GET /metrics` отдаёт `consumer_lag` по партициям, `events_processed_total` по типам применённых событий, гистограмму `event_processing_duration_seconds` и счётчик `cassandra_write_errors_total`. Отдельный экземпляр экспортера запрашивает последний offset и committed offset без участия в consumer group. Prometheus использует этот источник lag, поэтому график и алерт продолжают работать при остановленном consumer. Grafana сигнализирует, когда lag превышает пять событий в течение 15 секунд, а также при ошибках записи в Cassandra.

## Эволюция Avro

В subject `warehouse-events-value` действует режим `BACKWARD`. V1 и V2 используют один record `warehouse.events.WarehouseEvent`. V2 добавляет поле `supplier_id` с union `["null", "string"]` и `default: null`. WMS пишет Confluent Avro с ID схемы. Consumer выбирает writer schema по ID и явно обрабатывает V1 без поставщика и V2 с необязательным поставщиком. Миграция 002 добавляет колонку `event_processing.supplier_id`, поэтому её можно проверить как в CQL, так и через `GET /events/{event_id}`.

### Добавление следующей версии

1. Создать новый `.avsc` из предыдущего, задать типы и значения по умолчанию для добавленных полей. Старые схемы оставить в репозитории.
2. Проверить новую схему на локальном Schema Registry. Подставить имя новой схемы вместо `warehouse-event-v3.avsc`. Ожидается ответ `"is_compatible": true`.

   ```bash
   jq -Rs '{schemaType:"AVRO", schema:.}' schemas/warehouse-event-v3.avsc \
     | curl -fsS -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
       --data-binary @- \
       'http://localhost:8081/compatibility/subjects/warehouse-events-value/versions/latest?verbose=true'
   ```

3. При необходимости добавить CQL-миграцию, поддержку нового writer schema в consumer и преобразование новых полей в состояние. Включить новую версию в список схем для bootstrap и в параметр `schema_version` WMS.
4. Собрать и запустить обновлённый стек. Bootstrap регистрирует версии по порядку, миграции завершаются до старта consumer. Публикацией каждой поддерживаемой версии проверить чтение, включая уже записанные события.
