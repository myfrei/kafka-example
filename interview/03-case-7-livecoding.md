# Case 7 (live-coding) — Non-blocking retries через retry-топики

Задача для технического интервью в стиле существующих кейсов проекта. Кандидат реализует **новый
кейс** Kafka, которого ещё нет среди 1–6.

> **Концепт:** неблокирующие повторы (`@RetryableTopic` / retry-топики + DLT).
> **Контраст с Case 5:** там `DefaultErrorHandler` делает **блокирующие** ретраи — на время backoff
> партиция стоит. Здесь неудачное сообщение уходит в отдельный **retry-топик** с задержкой, а основной
> поток **не блокируется**. Это идиоматичный Spring Kafka и частый прод-паттерн.

Кейс самодостаточен: новой инфраструктуры не нужно (только Kafka, без PostgreSQL).

---

## Учебная/проверочная цель

Кандидат должен показать, что умеет:
1. Настроить неблокирующие повторы с экспоненциальным backoff и конечным числом попыток.
2. Различить **retryable** и **non-retryable** (poison) ошибки — poison сразу в DLT, без ретраев.
3. Объяснить и продемонстрировать, что обработка прочих сообщений **не блокируется**, пока «упавшее»
   ждёт повторов (ключевое отличие от Case 5).
4. Обработать финальный DLT (`@DltHandler`) и достать метаданные сбоя из заголовков.
5. Написать интеграционный тест на `@EmbeddedKafka`.
6. Проговорить trade-offs: потеря глобального порядка, необходимость идемпотентности, дубли.

Ориентир по времени: **ядро 45–75 мин**, дальше — stretch-цели.

---

## Топология

```
Producer ──► [payments-retry-demo] ──► payment-retry-group (consumer, @RetryableTopic)
                                            │  success ─► бизнес-обработка
              poison (bad-*)                │  retryable fail
              сразу в DLT  ◄────────────────┤        │ backoff
                                            ▼        ▼
                         [payments-retry-demo-retry-0] ─► (повтор) ─► -retry-1 ─► -retry-2
                                            │ исчерпаны попытки / poison
                                            ▼
                                [payments-retry-demo-dlt] ──► @DltHandler
```

---

## Доменная модель

Типизированный record (как `OrderEvent`/`ActivityEvent` в других кейсах), сериализация JSON.

```java
public record PaymentEvent(
    String paymentId,
    String orderId,
    String customerId,   // ключ сообщения; "bad-*" => poison
    BigDecimal amount,
    Instant createdAt
) {}
```

Ключ сообщения — `customerId` (порядок платежей покупателя в одной партиции — повод обсудить, что
non-blocking retry этот порядок ломает).

> **Готовый каркас с `TODO` лежит в [../case-7-live-coding/](../case-7-live-coding/README.md)** —
> boilerplate (модель, конфиги, фабрика, REST, chaos, тест-хелперы) реализован, кандидату остаётся
> Kafka-логика в местах `TODO (N)`. Каркас компилируется как есть.

---

## Функциональные требования (ядро, must-have)

1. **Producer** (`case-7-live-coding/producer`, порт 8097):
   - `POST /api/payments/random?count=N` — сгенерировать N случайных `PaymentEvent`.
   - `POST /api/payments/poison?count=N` — отправить N платежей с `customerId="bad-customer"`.
   - `POST /api/payments` — отправить конкретный `PaymentEvent` (JSON-тело).
   - JSON-сериализация, `spring.json.add.type.headers=false`, ключ = `customerId`, топик `payments-retry-demo` (3 партиции).

2. **Consumer** (`case-7-live-coding/consumer`, порт 8098):
   - Листенер с `@RetryableTopic`: **4 попытки** (1 исходная + 3 повтора), **экспоненциальный backoff**
     (старт 2с, multiplier 2.0, maxDelay 16с), `numPartitions=3`, авто-создание retry/dlt-топиков.
   - **Poison** (`PoisonMessageException` для `customerId` `bad-*`) — `exclude` из ретраев → сразу в DLT.
   - **Transient** — `FailureSimulator` (`APP_CHAOS_FAILURE_RATE`, дефолт 0.0; в docker 0.3) бросает
     `TransientProcessingException` → уходит в retry-топики, часть выживает на повторах.
   - `@DltHandler` — финальная обработка: залогировать `paymentId`, исходный топик/партицию/оффсет и
     класс/текст исключения из заголовков; считать в счётчик.
   - `GET /api/retry-stats` — JSON: сколько обработано успешно, сколько ушло в DLT.

3. **Конвенции проекта** (обязательно соблюсти):
   - Раскладка модулей: `pom.xml` + `Dockerfile` (multi-stage, `-DskipTests`) + `CaseNApplication` +
     `model` + `listener`/`config`/`service` + `controller` + `application.yml`.
   - Пакеты `com.kafka.demo.case7.<role>`.
   - Русский Javadoc на классах, объясняющий концепт (как в остальных кейсах).
   - Порт приложения внутри контейнера `8080`, наружу 8097/8098.

---

## Критерии приёмки (acceptance criteria)

- [ ] В Kafka UI после запуска видны топики: `payments-retry-demo`, `payments-retry-demo-retry-0..2`, `payments-retry-demo-dlt`.
- [ ] `POST /api/payments/poison?count=3` → 3 сообщения попадают в `-dlt` **без задержки** и **без повторов** (нет записей в retry-топиках для них).
- [ ] При `APP_CHAOS_FAILURE_RATE>0`: transient-сообщения видны в retry-топиках, часть успешно дообрабатывается, неуспевшие за 4 попытки уходят в `-dlt`.
- [ ] **Non-blocking доказан:** пока упавшее сообщение «отлёживается» в retry-топике, новые сообщения основного топика продолжают обрабатываться (видно по таймингу логов / по тому, что lag основного топика не застревает).
- [ ] `@DltHandler` логирует метаданные сбоя из заголовков (`KafkaHeaders.ORIGINAL_TOPIC`, `EXCEPTION_FQCN` и т.п.).
- [ ] `GET /api/retry-stats` возвращает корректные счётчики.
- [ ] Интеграционный тест на `@EmbeddedKafka` зелёный (см. ниже).

---

## Подсказки по реализации (без готового кода)

- Зависимость не нужна сверх `spring-kafka` — `@RetryableTopic` и `@DltHandler` уже в нём.
- Для публикации в retry/dlt-топики инфраструктуре нужен бин `KafkaTemplate<String, PaymentEvent>`
  (Spring Boot создаёт его из настроек продюсера) — убедиться, что value-сериализатор JSON.
- Классификация ошибок: атрибуты `include`/`exclude` у `@RetryableTopic` (poison → `exclude`).
- Предсказуемые имена retry-топиков: `topicSuffixingStrategy = SUFFIX_WITH_INDEX_VALUE` → `-retry-0/1/2`.
- В DLT-потоке метаданные лежат в `KafkaHeaders.ORIGINAL_TOPIC/ORIGINAL_PARTITION/ORIGINAL_OFFSET`,
  `KafkaHeaders.EXCEPTION_FQCN/EXCEPTION_MESSAGE` (важно: это **не** `DLT_*`, как в Case 5 с
  `DeadLetterPublishingRecoverer` — хороший повод спросить, почему отличаются).
- Консьюмер пинит тип: `spring.json.value.default.type=...PaymentEvent`, `use.type.headers=false`,
  `trusted.packages=com.kafka.demo.*` (как в других кейсах).

---

## Сценарий проверки (ручной)

```bash
docker-compose up -d zookeeper kafka kafka-ui
docker-compose --profile case7 up -d --build
docker logs -f case7-consumer

# 1) Нормальные платежи — обрабатываются сразу
curl -X POST "http://localhost:8097/api/payments/random?count=20"

# 2) Poison — сразу в DLT, без повторов
curl -X POST "http://localhost:8097/api/payments/poison?count=3"
# Логи: @DltHandler получил bad-customer; в retry-топиках их нет

# 3) Статистика
curl http://localhost:8098/api/retry-stats     # {"processed":..,"dlt":..}

# 4) Топики и lag — в Kafka UI
open http://localhost:8080   # payments-retry-demo(+ -retry-0..2, -dlt)
```

---

## Тест (`@EmbeddedKafka`) — что проверить

Детерминированный сценарий (`app.chaos.failure-rate=0.0`):
- Отправить нормальный платёж (`cust-1`) и poison (`bad-customer`).
- Ожидать (Awaitility): `processedCount() == 1` (нормальный обработан) и `dltCount() == 1`
  (poison дошёл до DLT). Poison-путь быстрый — `exclude` означает «без backoff».
- Транзиентный «успех после N повторов» проверять руками/как stretch — он завязан на тайминги backoff.

---

## docker-compose: профиль `case7`

Добавить в `docker-compose.yml`:

```yaml
  case7-producer:
    build: ./case-7-live-coding/producer
    container_name: case7-producer
    networks: [kafka-net]
    depends_on: { kafka: { condition: service_healthy } }
    ports: ["8097:8080"]
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9093
    profiles: ["case7"]

  case7-consumer:
    build: ./case-7-live-coding/consumer
    container_name: case7-consumer
    networks: [kafka-net]
    depends_on: { kafka: { condition: service_healthy } }
    ports: ["8098:8080"]
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9093
      APP_CHAOS_FAILURE_RATE: "0.3"
    profiles: ["case7"]
```

> Не забыть обновить корневой `README.md`, таблицу кейсов и `CLAUDE.md` (конвенция проекта: при
> добавлении сервисов/портов синхронизировать документацию).

---

## Stretch-цели (для сильных кандидатов)

1. **Extra downstream-сервис** (как в каждом кейсе): `dlt-monitor-service` (порт 8099) — отдельная
   группа, читает `-dlt` и агрегирует алерты по типу ошибки (перекликается с Case 5 alerting, но на
   retry-топиках).
2. **Идемпотентность**: показать, что повтор может привести к дублю бизнес-эффекта, и защититься
   (дедуп по `paymentId`).
3. **Фиксированная задержка в один retry-топик** (`SINGLE_TOPIC` стратегия) и обсудить разницу с
   набором retry-топиков по задержкам.
4. **Сохранение порядка**: обсудить/реализовать, что non-blocking retry ломает порядок по ключу, и
   когда это неприемлемо (тогда нужен blocking-вариант).
5. **Ручной reprocess из DLT** обратно в основной топик.

---

## Talking points для интервьюера (что спросить по ходу)

- В чём принципиальная разница с Case 5? Когда выбрать blocking, когда non-blocking? (см. C5 в Q&A)
- Что происходит с **порядком** сообщений одного `customerId` при уходе одного из них в retry-топик?
- Сколько физически создаётся топиков при `attempts=4` и почему (1 основной + 3 retry + 1 dlt)?
- Почему повтор требует **идемпотентной** обработки? Где здесь может появиться дубль?
- Чем заголовки DLT здесь (`ORIGINAL_*`/`EXCEPTION_*`) отличаются от Case 5 (`DLT_*`)?
- Что будет, если обработка одного сообщения дольше `max.poll.interval.ms`? (не путать с retry)
- Как мониторить такую систему (lag по retry/dlt, рост dlt = тревога)?

---

## Рубрика оценки

| Сигнал | Junior | Middle | Senior |
|---|---|---|---|
| Запустил `@RetryableTopic` + `@DltHandler`, кейс работает | ✅ | ✅ | ✅ |
| Разделил poison/transient (`exclude`), poison сразу в DLT | частично | ✅ | ✅ |
| Объяснил non-blocking vs Case 5 и показал на практике | — | ✅ | ✅ |
| Видит потерю порядка и необходимость идемпотентности | — | частично | ✅ |
| Чистые модули по конвенциям + тест на EmbeddedKafka | частично | ✅ | ✅ |
| Trade-offs, мониторинг, reprocess, граничные случаи | — | — | ✅ |

**Красные флаги:** путает `session.timeout.ms` и `max.poll.interval.ms`; считает retry-топики
«бесплатными» по порядку; думает, что `DefaultErrorHandler` не блокирует партицию; не понимает, зачем
нужна идемпотентность при повторах.

---

<details>
<summary><b>⚠️ ЭТАЛОННОЕ РЕШЕНИЕ — только для интервьюера (не показывать кандидату)</b></summary>

Ориентир «как выглядит хорошее решение». Это не единственно верный вариант.

### Listener (`consumer/.../listener/PaymentRetryListener.java`)

```java
package com.kafka.demo.case7.consumer.listener;

import com.kafka.demo.case7.consumer.exception.PoisonMessageException;
import com.kafka.demo.case7.consumer.model.PaymentEvent;
import com.kafka.demo.case7.consumer.service.PaymentProcessingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Case 7 — неблокирующие повторы через retry-топики.
 *
 * В отличие от Case 5 (DefaultErrorHandler — блокирующие ретраи, партиция «стоит»),
 * здесь Spring Kafka перекладывает упавшее сообщение в отдельный retry-топик с задержкой,
 * а основной поток продолжает читать следующие сообщения — обработка не блокируется.
 *
 * attempts=4  → 1 исходная попытка + 3 повтора (3 retry-топика + 1 dlt).
 * exclude     → PoisonMessageException не ретраится, сразу в DLT.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentRetryListener {

    private final PaymentProcessingService processingService;

    @RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 2000, multiplier = 2.0, maxDelay = 16000),
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        dltStrategy = DltStrategy.FAIL_ON_ERROR,
        exclude = { PoisonMessageException.class },
        autoCreateTopics = "true",
        numPartitions = "3"
    )
    @KafkaListener(topics = "payments-retry-demo", groupId = "payment-retry-group")
    public void onPayment(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent payment = record.value();
        log.info("Processing payment {} (partition={} offset={})",
            payment.paymentId(), record.partition(), record.offset());
        processingService.process(payment); // бросит Poison/Transient при сбое
    }

    /** Финальный обработчик: сюда попадают poison и исчерпавшие повторы. */
    @DltHandler
    public void onDlt(ConsumerRecord<String, PaymentEvent> record,
                      @Header(KafkaHeaders.ORIGINAL_TOPIC) String originalTopic,
                      @Header(KafkaHeaders.EXCEPTION_FQCN) String exceptionFqcn,
                      @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage) {
        log.error("DLT payment={} from topic={} cause={}: {}",
            record.value() != null ? record.value().paymentId() : record.key(),
            originalTopic, exceptionFqcn, exceptionMessage);
        processingService.registerDlt();
    }
}
```

### Service (`.../service/PaymentProcessingService.java`)

```java
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentProcessingService {

    private final FailureSimulator failureSimulator; // как в других кейсах
    private final AtomicInteger processed = new AtomicInteger();
    private final AtomicInteger dlt = new AtomicInteger();

    public void process(PaymentEvent payment) {
        if (payment.customerId() != null && payment.customerId().startsWith("bad-")) {
            throw new PoisonMessageException("Poison payment: " + payment.paymentId());
        }
        failureSimulator.maybeFail("payment " + payment.paymentId()); // TransientProcessingException
        processed.incrementAndGet();
        log.info("Payment {} processed OK", payment.paymentId());
    }

    public void registerDlt()   { dlt.incrementAndGet(); }
    public int processedCount() { return processed.get(); }
    public int dltCount()       { return dlt.get(); }
}
```

### Consumer `application.yml` (фрагмент)

```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: payment-retry-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.use.type.headers: false
        spring.json.value.default.type: com.kafka.demo.case7.consumer.model.PaymentEvent
        spring.json.trusted.packages: "com.kafka.demo.*"
    producer:   # нужен для публикации в retry/dlt-топики
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        spring.json.add.type.headers: false
app:
  chaos:
    failure-rate: ${APP_CHAOS_FAILURE_RATE:0.0}
```

### Тест (`consumer/src/test/.../PaymentRetryIntegrationTest.java`)

```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "app.chaos.failure-rate=0.0"
})
@EmbeddedKafka(partitions = 3, topics = {"payments-retry-demo"})
class PaymentRetryIntegrationTest {

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired PaymentProcessingService processingService;

    @Test
    void poisonGoesToDltAndNormalProcessed() {
        Producer<String, PaymentEvent> producer = newJsonProducer();
        producer.send(new ProducerRecord<>("payments-retry-demo", "cust-1",
            new PaymentEvent("pay-1", "ord-1", "cust-1", new BigDecimal("10.00"), Instant.now())));
        producer.send(new ProducerRecord<>("payments-retry-demo", "bad-customer",
            new PaymentEvent("pay-2", "ord-2", "bad-customer", new BigDecimal("20.00"), Instant.now())));
        producer.flush();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(processingService.processedCount()).isEqualTo(1);
            assertThat(processingService.dltCount()).isEqualTo(1);
        });
    }
    // newJsonProducer(): KafkaTestUtils.producerProps + JsonSerializer, ADD_TYPE_INFO_HEADERS=false
}
```

**На что смотреть в решении кандидата:**
- `exclude = {PoisonMessageException.class}` — иначе poison будет зря ретраиться.
- Наличие producer-настроек у консьюмера (иначе recoverer не сможет публиковать в retry/dlt).
- Понимание, что `attempts=4` → 3 retry-топика + 1 dlt.
- В `@DltHandler` берёт `ORIGINAL_*`/`EXCEPTION_*` (а не `DLT_*`).
- Тест детерминирован (`failure-rate=0.0`, проверяет poison→DLT, а не тайминги backoff).

</details>

---

## Альтернативные варианты Case 7 (если non-blocking retry уже знаком кандидату)

| Вариант | Концепт | Почему хорош для live-coding | Объём/риски |
|---|---|---|---|
| **Transactional Outbox** | Атомарно писать бизнес-данные и «исходящее событие» в одну таблицу БД, отдельный relay публикует в Kafka | Развивает Case 2/6 (БД+Kafka), решает реальную проблему dual-write | Нужна БД (H2/PG), чуть больше кода |
| **Kafka Streams агрегация** | `KStream`/`KTable`, windowed-агрегация выручки по региону | Другой стиль (DSL), проверяет stateful-мышление | Доп. зависимость `kafka-streams`, новый API |
| **Request–Reply** | `ReplyingKafkaTemplate` + listener, синхронный ответ поверх Kafka | Маленький, цельный, проверяет correlation/reply-топики | Нюансы reply-партиций |
| **Schema evolution** | Avro + Schema Registry, обратная/прямая совместимость | Очень «прод», обсуждение совместимости схем | Нужен Schema Registry в compose |

Рекомендация по умолчанию — **non-blocking retry** (выше): без новой инфраструктуры, цельный концепт,
прямой контраст с уже пройденным Case 5, хорошо масштабируется по сложности от junior до senior.
