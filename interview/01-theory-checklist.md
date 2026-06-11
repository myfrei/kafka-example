# План проверки теории по Kafka

Структурированный чек-лист для самопроверки после изучения Kafka на этом проекте.
Идти блоками 0 → 8 (от основ к сложному). Каждый блок: **что нужно уметь объяснить**,
**практическая проверка прямо в проекте** и **типичные ошибки понимания**.

> Как отмечать: `[ ]` → `[x]`. Если на пункт не можете ответить вслух за 1–2 минуты своими
> словами + показать в коде/в Kafka UI — пункт не закрыт.

Перед практикой поднимите инфраструктуру:
```bash
docker-compose up -d zookeeper kafka kafka-ui postgres   # Kafka UI: http://localhost:8080
```

---

## Блок 0 — Архитектура и базовые понятия

**Должен уметь объяснить:**
- [ ] Что такое broker, topic, partition, offset, segment, record (key/value/headers/timestamp).
- [ ] Почему Kafka — это **распределённый append-only лог**, а не очередь: сообщения не удаляются при чтении, удаляются по **retention** (время/размер) или **compaction**.
- [ ] Роль ZooKeeper в кластере (этот проект на Confluent Platform 7.9, ZooKeeper-based) и что такое **KRaft** (замена ZooKeeper, CP 8.x — KRaft-only).
- [ ] Репликация: leader/follower, **ISR** (in-sync replicas), replication factor, что значит «партиция доступна для записи».
- [ ] Чем consumer group отличается от одиночного consumer; что один топик читают много независимых групп.
- [ ] Гарантия порядка: **только внутри одной партиции**, не на уровне топика.

**Практическая проверка:**
- [ ] `docker exec kafka kafka-topics --bootstrap-server localhost:9093 --describe --topic orders` — найти Leader, Replicas, Isr, число партиций.
- [ ] В Kafka UI открыть топик и увидеть партиции, lag, сообщения.
- [ ] Объяснить, почему в `docker-compose.yml` `KAFKA_DEFAULT_REPLICATION_FACTOR=1` и `KAFKA_NUM_PARTITIONS=3`.

**Типичные ошибки понимания:**
- «Kafka удаляет сообщение после чтения» — нет, удаляет по retention.
- «Порядок гарантирован в топике» — нет, только в партиции.
- «RF=1 — это нормально для прод» — нет, это только для учебного стенда (нет отказоустойчивости брокера).

---

## Блок 1 — Producer [→ Case 1, 4, 6]

**Должен уметь объяснить:**
- [ ] Путь сообщения: `serializer → partitioner → accumulator (батчи) → sender → broker`.
- [ ] **Сериализация**: в проекте — типизированные records через `JsonSerializer`/`JsonDeserializer`. Зачем `spring.json.add.type.headers=false` у продюсера и `spring.json.value.default.type` у каждого консьюмера (модули не делят пакет).
- [ ] **Партиционирование**: `partition = murmur2(key) % numPartitions`; ключ `null` → распределение по партициям (sticky partitioner). Одинаковый ключ → одна партиция → порядок для ключа.
- [ ] **`acks`**: `0` (fire-and-forget), `1` (leader), `all`/`-1` (все ISR). Связка `acks=all` + `min.insync.replicas` для durability.
- [ ] **`retries`**, `delivery.timeout.ms`, `max.in.flight.requests.per.connection` и риск переупорядочивания при ретраях без идемпотентности.
- [ ] **Идемпотентный продюсер** (`enable.idempotence=true`): PID + sequence number → дедуп на брокере в рамках сессии продюсера и партиции.
- [ ] Батчинг: `linger.ms`, `batch.size`, `compression.type` — баланс throughput/latency.

**Практическая проверка:**
- [ ] Case 4: отправить 5 событий одного `customerId` и убедиться (логи/Kafka UI), что все попали в одну партицию.
- [ ] Case 4: форс-партиция `POST /api/messages/partition/2?customerId=anyone` — сообщение в partition-2 вне зависимости от ключа.
- [ ] Case 1 producer: найти в `application.yml` `acks=all`, `retries=3`, `enable.idempotence=false`.
- [ ] Case 6 producer: найти `enable.idempotence=true`, `acks=all`, `max.in.flight=5`, `retries=Integer.MAX_VALUE`.

**Типичные ошибки понимания:**
- «Без ключа сообщения идут по кругу по одному» — современный клиент использует sticky partitioning (батч на партицию).
- «`retries>0` безопасны всегда» — без идемпотентности возможны дубли и переупорядочивание.

---

## Блок 2 — Consumer и Consumer Group, rebalancing [→ Case 1, 4]

**Должен уметь объяснить:**
- [ ] **Partition assignment**: одна партиция — одному консьюмеру в группе; консьюмеров больше, чем партиций → лишние простаивают.
- [ ] **Rebalancing**: когда происходит (join/leave/падение консьюмера, изменение числа партиций) и кто координирует (group coordinator на брокере).
- [ ] Три таймера и их роль:
  - `heartbeat.interval.ms` (в проекте 3000) — частота heartbeat;
  - `session.timeout.ms` (10000) — нет heartbeat дольше → консьюмер мёртв, ребаланс;
  - `max.poll.interval.ms` (30000) — слишком долгая обработка между `poll()` → консьюмер выкинут из группы.
- [ ] Правило `heartbeat.interval.ms ≤ session.timeout.ms / 3`.
- [ ] **Стратегии назначения**: `RangeAssignor` (по умолчанию, eager — «stop-the-world»), `RoundRobinAssignor`, `StickyAssignor`, `CooperativeStickyAssignor` (инкрементальный кооперативный ребаланс без полной остановки).
- [ ] `auto.offset.reset` = `earliest` / `latest` / `none` — что будет при отсутствии оффсета.
- [ ] Spring `ConsumerSeekAware`: колбэки `onPartitionsAssigned` / `onPartitionsRevoked`, ручной `seek`.

**Практическая проверка:**
- [ ] Case 1: запустить 2 консьюмера, увидеть в логах `REBALANCING COMPLETE — Partitions assigned: [...]`.
- [ ] Case 1: `docker stop case1-consumer-2` → через ~10с partition-2 уходит к consumer-1 (ребаланс по `session.timeout.ms`).
- [ ] Case 4: 3 инстанса × 3 партиции — каждый берёт по одной; остановить один — его партиция переедет.
- [ ] Case 4: увеличить партиции `--alter --topic partitioned-topic --partitions 4` и посмотреть на ребаланс.

**Типичные ошибки понимания:**
- «Можно читать одну партицию двумя консьюмерами в группе для скорости» — нельзя, одна партиция = один консьюмер в группе.
- «Долгая обработка обрывается по `session.timeout.ms`» — нет, по `max.poll.interval.ms`; heartbeat шлётся в фоновом потоке.
- «Добавил инстанс — стало быстрее» — только если есть свободные партиции.

---

## Блок 3 — Оффсеты и коммиты [→ Case 2, 3]

**Должен уметь объяснить:**
- [ ] Где хранятся оффсеты по умолчанию: внутренний топик `__consumer_offsets`.
- [ ] `enable.auto.commit=true` (+ `auto.commit.interval.ms`) vs ручной коммит; чем авто-коммит опасен (можно потерять или передублировать).
- [ ] Spring **AckMode**: `RECORD`, `BATCH`, `TIME`, `COUNT`, `MANUAL`, `MANUAL_IMMEDIATE`. Разница `MANUAL` (коммит при следующем poll) vs `MANUAL_IMMEDIATE` (сразу).
- [ ] **Семантики доставки**: at-most-once (коммит до обработки), at-least-once (коммит после обработки), exactly-once.
- [ ] Зачем хранить оффсет **во внешней БД атомарно с бизнес-данными** (Case 2): одна транзакция БД → либо записались и заказ, и оффсет, либо ничего; replay через изменение оффсета.
- [ ] Что значит «оффсет = позиция следующего сообщения» (поэтому resume с `savedOffset + 1`).

**Практическая проверка:**
- [ ] Case 2: отправить заказы, посмотреть `SELECT * FROM kafka_offsets;` и `case2_processed_orders` — оффсет растёт вместе с заказами.
- [ ] Case 2: `POST /api/offsets/seek {"partition":0,"offset":0}` + `docker restart case2-consumer` → `onPartitionsAssigned` сделает `seek` и перечитает.
- [ ] Case 2: при `APP_CHAOS_FAILURE_RATE=0.25` найти в логах `acknowledge() не вызываем` — оффсет не двинулся, after restart сообщение перечитано (at-least-once).
- [ ] Сбросить группу из CLI: `kafka-consumer-groups ... --reset-offsets --to-earliest --execute`.

**Типичные ошибки понимания:**
- «Ручной коммит = exactly-once» — нет, это at-least-once; нужна ещё идемпотентность.
- «Оффсет — это номер обработанного сообщения» — это позиция следующего к чтению.
- «Внешнее хранение оффсета быстрее» — не про скорость, а про атомарность с бизнес-данными и контролируемый replay.

---

## Блок 4 — Батч-обработка [→ Case 3]

**Должен уметь объяснить:**
- [ ] Параметры набора батча: `max.poll.records` (в проекте 50), `fetch.min.bytes` (1024), `fetch.max.wait.ms` (500) — как они вместе определяют размер/латентность батча.
- [ ] `setBatchListener(true)`: листенер получает `List<ConsumerRecord<K,V>>` вместо одной записи.
- [ ] Коммит **на весь батч**: `acknowledge()` после успешной обработки всего батча; падение в середине → весь батч перечитывается → обработка **обязана быть идемпотентной**.
- [ ] Зачем дедупликация в батче (в проекте — `Collectors.toMap(orderId, …, (a,b)->b)`).
- [ ] Когда батч-обработка выгодна: bulk-insert, агрегация, batch-API; trade-off latency vs throughput.

**Практическая проверка:**
- [ ] Case 3: `curl "http://localhost:8084/api/messages/flood?count=200"` и в логах увидеть `=== BATCH RECEIVED: 50 records ===` с разбивкой по партициям.
- [ ] Case 3: при сбое батча найти `NOT committing offset — batch will be re-read`.
- [ ] В Kafka UI наблюдать, как lag группы `batch-consumer-group` падает шагами по 50.

**Типичные ошибки понимания:**
- «`max.poll.records=50` гарантирует ровно 50 в батче» — это максимум; реальный размер зависит от `fetch.*` и наличия данных.
- «Падение одной записи теряет только её» — нет, при per-batch commit перечитывается весь батч.

---

## Блок 5 — Партиции, ключи, масштабирование [→ Case 4]

**Должен уметь объяснить:**
- [ ] Партиция — единица параллелизма и единица порядка. Потолок параллелизма группы = число партиций.
- [ ] Маршрутизация по ключу `murmur2(key) % N`; одинаковый ключ → одна партиция → порядок для сущности (в проекте ключ = `customerId`).
- [ ] **Hot partition**: перекос ключей → один консьюмер перегружен.
- [ ] Последствия **изменения числа партиций**: ломается соответствие `key→partition` для будущих сообщений (старые ключи могут поехать в другие партиции) → риск нарушения порядка по ключу.
- [ ] Почему «просто добавить партиций» — не бесплатно (нельзя уменьшить число партиций; меняется распределение ключей).

**Практическая проверка:**
- [ ] Case 4: `customer-42` ×5 → один инстанс (детерминизм ключа).
- [ ] Case 4: сравнить срез одного инстанса (`partition-group`) и полную картину `aggregator-service` (`activity-aggregator-group`, видит все партиции).
- [ ] Изменить число партиций и обсудить последствия для порядка.

**Типичные ошибки понимания:**
- «Партиций можно сколько угодно без последствий» — больше партиций = больше открытых файлов, дольше ребаланс, выше нагрузка на контроллер.
- «Число партиций можно уменьшить» — нельзя, только увеличить.

---

## Блок 6 — Обработка ошибок и DLQ [→ Case 1, 5]

**Должен уметь объяснить:**
- [ ] Проблема «отравленного» сообщения: бесконечный retry блокирует партицию → встаёт весь топик.
- [ ] `DefaultErrorHandler` + `BackOff` (в проекте `FixedBackOff(1000L, 3)` — 3 попытки с паузой 1с). Что считается «попыткой».
- [ ] **Retryable vs non-retryable**: `addRetryableExceptions(...)` / `addNotRetryableExceptions(...)`. В Case 5 `PoisonMessageException` — non-retryable, сразу в DLQ; transient — 3 ретрая.
- [ ] **`DeadLetterPublishingRecoverer`**: автопубликация в `<topic>.DLT`, добавляет заголовки `KafkaHeaders.DLT_ORIGINAL_TOPIC/PARTITION/OFFSET`, `DLT_EXCEPTION_FQCN`, `DLT_EXCEPTION_MESSAGE`.
- [ ] **Blocking vs non-blocking retries**: `DefaultErrorHandler` блокирует партицию на время ретраев (Case 5); retry-топики (`@RetryableTopic`) — не блокируют (это Case 7, см. live-coding).
- [ ] Что DLQ — это не «мусорка», а очередь на ручной/автоматический разбор; нужен мониторинг lag DLT.

**Практическая проверка:**
- [ ] Case 5: `POST /api/orders/poison?count=3` → в логах `Sending record to DLQ`, в Kafka UI появится `orders-dlq-demo.DLT`.
- [ ] Case 5: `curl :8093/api/dlq` (сохранённые с метаданными) и `curl :8094/api/alerts` (счётчики по типу ошибки) — два независимых читателя DLT.
- [ ] Case 5: убедиться, что lag основной группы `dlq-consumer-group` = 0 (топик не застрял).
- [ ] Case 1: при transient-ошибке найти `Retries exhausted for record at partition=.. offset=..`.

**Типичные ошибки понимания:**
- «DLQ ретраит сам» — нет, DLT хранит; ретрай/разбор — отдельная логика.
- «`DefaultErrorHandler` не блокирует другие сообщения» — блокирует партицию на время backoff (это и есть мотивация для Case 7).

---

## Блок 7 — Транзакции, идемпотентность, Exactly-Once [→ Case 6]

**Должен уметь объяснить:**
- [ ] Три семантики: at-most-once / at-least-once / exactly-once и их цена.
- [ ] **Idempotent producer** vs **transactional producer**: идемпотентность — дедуп per-partition в сессии; транзакции — атомарность набора сообщений (и оффсетов) через `transactional.id` (в проекте префикс `case6-tx-`).
- [ ] `enable.idempotence=true` обязателен для транзакций; `acks=all`.
- [ ] **`isolation.level`**: `read_committed` (видит только закоммиченные транзакции, до LSO — last stable offset) vs `read_uncommitted` (по умолчанию).
- [ ] **EOS «consume-process-produce»**: оффсеты входного топика коммитятся внутри транзакции продюсера (`sendOffsetsToTransaction`) — классический pattern. **Чем он отличается от подхода Case 6**, где sink — это БД, и используется транзакционный продюсер + `read_committed`-консьюмер + **идемпотентный консьюмер с дедупом в БД**.
- [ ] **Идемпотентный консьюмер**: дедуп по ключу. В Case 6 ключ дедупа = `topic:partition:offset` + `processed_messages` (UNIQUE), бизнес-запись и дедуп-запись в одной `@Transactional`. Почему бизнес-ключ (`orderId`) надёжнее offset-based ключа в общем случае.

**Практическая проверка:**
- [ ] Case 6: `POST /api/orders {"orderId":"order-001","items":[...]}` → консьюмер получает header+items+footer атомарно; `curl :8095/api/processed`, `curl :8096/api/shipments`.
- [ ] Case 6: `POST /api/orders/fail` → транзакция откатилась; `SELECT COUNT(*) FROM orders WHERE order_id='order-fail';` → 0 (консьюмер с `read_committed` не увидел).
- [ ] Case 6: `SELECT message_id, COUNT(*) FROM processed_messages GROUP BY message_id HAVING COUNT(*)>1;` → 0 строк (нет дублей даже при сбоях).

**Типичные ошибки понимания:**
- «`read_committed` = exactly-once» — нет, это лишь видимость закоммиченных; EOS — это связка механизмов.
- «Идемпотентный продюсер = exactly-once end-to-end» — нет, он закрывает только дубли продюсера на партиции.
- «EOS бесплатен» — есть overhead транзакций, LSO задерживает видимость для `read_committed`.

---

## Блок 8 — Эксплуатация и наблюдаемость [→ все кейсы]

**Должен уметь объяснить:**
- [ ] **Consumer lag**: что это, почему растёт, как читать в Kafka UI / `kafka-consumer-groups --describe`.
- [ ] Retention/cleanup: `delete` vs `compact`; `log.retention.hours` (в проекте 24), `log.segment.bytes`.
- [ ] Как сделать **replay**/переобработку: reset-offsets группы или внешнее хранилище оффсетов (Case 2).
- [ ] Как масштабировать консьюмеров и где потолок (число партиций).
- [ ] Базовые метрики здоровья: lag, under-replicated partitions, request latency, rebalance rate.

**Практическая проверка:**
- [ ] `kafka-consumer-groups --bootstrap-server localhost:9093 --describe --group order-processing-group` — прочитать CURRENT-OFFSET / LOG-END-OFFSET / LAG.
- [ ] В Kafka UI найти топики, группы, lag, число сообщений по партициям.
- [ ] Сбросить оффсет группы на earliest и наблюдать переобработку.

**Типичные ошибки понимания:**
- «Lag=0 значит всё хорошо» — может означать и то, что консьюмер не читает (упал), но топик не пишется.
- «Compaction удаляет старое по времени» — нет, оставляет последнее значение по ключу.

---

## Финальная самопроверка (intervью-готовность)

- [ ] Могу нарисовать на бумаге путь сообщения producer → broker(partition/replica) → consumer group.
- [ ] Объясню разницу 3 таймеров консьюмера и что произойдёт при превышении каждого.
- [ ] Объясню, как получить at-least-once и что ещё нужно для exactly-once.
- [ ] Спроектирую DLQ-стратегию и отвечу, когда blocking, а когда non-blocking retry.
- [ ] Объясню, почему порядок только в партиции и как ключ влияет на порядок и на hot partitions.
- [ ] Прошёл все 6 кейсов руками и могу показать соответствующий механизм в коде.
