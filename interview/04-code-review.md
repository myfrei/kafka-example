# 04 — Code review по Kafka (задание для интервью)

> **Этот файл — для ИНТЕРВЬЮЕРА.** Здесь разбор всех заложенных ошибок, эталонная версия,
> рубрика оценки и углубляющие вопросы. Кандидату давайте только папку
> [`code-review/`](code-review/) — там код и инструкция **без ответов**.

Упражнение проверяет не знание API, а **инженерное чутьё**: видит ли кандидат за невинным на вид
кодом потерю сообщений, дубли, нарушение порядка, утечки и просадку throughput. Хорошо отделяет
Junior от Middle/Senior.

---

## Как проводить

- **Время:** 25–40 минут. Дайте файлы или ссылку на онлайн-редактор (onecompiler/JDoodle/Replit).
- **Задача кандидату:** найти проблемы, объяснить *чем грозит в проде* и *как починить*. Можно править код.
- **Ваша роль:** не подсказывайте сразу. Если застрял — направляйте вопросом: «что будет с этим
  сообщением, если сервис упадёт *вот здесь*?», «а если ребаланс?», «сколько Kafka-продюсеров вы
  создадите при 1000 RPS?».
- Отмечайте находки по карте ниже и **задавайте углубляющий вопрос** на каждую (раздел в конце) —
  важно не только «увидел», но и «понимает почему».
- Код намеренно **правдоподобный**: так пишет добросовестный, но не набивший шишек разработчик
  («ack сразу, чтобы не перечитывать», «обработку в пул, чтобы не блокировать консьюмер»). Это не
  набор очевидных багов, а типичные заблуждения.

---

## Карта проблем

Серьёзность: 🔴 critical (потеря/порча данных) · 🟠 major · 🟡 minor. Колонка «уровень» — на каком
грейде это ожидаемо заметить.

| # | Где | 🔥 | Проблема | Уровень |
|---|---|---|---|---|
| **C1** | `ack.acknowledge()` в начале | 🔴 | Коммит оффсета **до** обработки → at-most-once, потеря при сбое | Junior+ |
| **C2** | `pool.submit(...)` | 🔴 | Обработка в своём пуле ломает гарантии, порядок и backpressure | Middle |
| **C3** | `catch (Exception) { ... }` | 🟠 | Проглатывание исключения → нет retry/DLQ, тихая потеря | Junior+ |
| **C4** | `order.amount()...` | 🟠 | Нет проверки `value()==null` → NPE на tombstone/битом JSON | Middle |
| **C5** | `chargeCustomer(order)` | 🔴 | Неидемпотентный побочный эффект (деньги) при at-least-once → двойное списание | Middle/Senior |
| **C6** | `System.out.println` | 🟡 | Логирование в stdout вместо логгера; теряется stacktrace | Junior |
| **C7** | `pool` без `shutdown()` | 🟡 | Нет `@PreDestroy` → задачи теряются при остановке | Middle |
| **P1** | `new KafkaProducer(...)` на каждый вызов | 🔴 | Создание продюсера на сообщение → нет батчинга, тонны соединений | Middle |
| **P2** | `producer` без `close()` | 🟠 | Утечка потоков/соединений + буфер может не отправиться\* | Middle |
| **P3** | `acks=0` | 🔴 | Fire-and-forget на брокере → тихая потеря | Junior+ |
| **P4** | `retries=5` без идемпотентности | 🟠 | Ретраи без `enable.idempotence` → дубли и переупорядочивание | Senior |
| **P5** | `send(...)` без обработки результата | 🟠 | Async-ошибки отправки не видны | Middle |
| **P6** | `ProducerRecord("notifications", order)` без ключа | 🟠 | Нет ключа → потерян порядок по заказу, перекос партиций | Middle |
| **P7** | `bootstrap.servers=localhost` хардкод | 🟡 | Конфиг не вынесен в env → ломается в контейнере/проде | Junior |
| **Y1** | `enable-auto-commit: true` + `ack-mode: manual` | 🟠 | Противоречие: ручной ack игнорируется, оффсет коммитится сам | Middle/Senior |
| **Y2** | `auto-offset-reset: latest` | 🟠 | Новая группа/после retention молча пропускает backlog | Middle |
| **Y3** | `trusted.packages: "*"` | 🟠 | Небезопасная десериализация (любой класс) | Middle/Senior |
| **Y4** | `max.poll.records: 2000` | 🟠 | Большой батч + тяжёлая обработка → срыв `max.poll.interval.ms`, ребаланс | Senior |
| **Y5** | нет `ErrorHandlingDeserializer` | 🔴 | Битое сообщение валит десериализацию → партиция встаёт навсегда | Senior |

\* буфер продюсера может не успеть отправиться (нет `flush()`/`close()`).

---

## Разбор по пунктам

### Консьюмер

<details><summary>▸ <b>C1 — <code>ack.acknowledge()</code> вызывается ПЕРВОЙ строкой 🔴</b></summary>

**Что.** Оффсет коммитится сразу, до `chargeCustomer`/`publishNotification`.
Комментарий в коде («чтобы не перечитать») выдаёт суть заблуждения.

**Чем грозит.** Это превращает обработку в **at-most-once**. Если процесс упадёт (или произойдёт
ребаланс) после коммита, но до завершения работы — сообщение уже «прочитано», и заказ **потеряется
навсегда**: деньги не списаны, уведомление не ушло, перечитать нечем.

**Как починить.** Коммитить **только после успешной обработки**:

```java
OrderEvent order = record.value();
process(order);
ack.acknowledge();   // ← в самом конце, на happy-path
```
Это даёт **at-least-once** (ценой возможных повторов — см. C5). 🔗 Контраст: Case 2 коммитит оффсет
атомарно с записью заказа в БД.
</details>

<details><summary>▸ <b>C2 — обработка уходит в свой <code>ExecutorService</code> 🔴</b></summary>

**Что.** `pool.submit(...)` — листенер мгновенно возвращается, а работа идёт в фоне.

**Чем грозит — сразу несколько бед:**
- **Гарантии.** Вместе с C1 это гарантированная потеря: оффсет закоммичен, задача в очереди пула,
  падение — задача пропала.
- **Порядок.** Партиция гарантирует порядок, только пока её читают **последовательно**. Пул из 10
  потоков обрабатывает заказы одной партиции вперемешку → порядок по ключу разрушен.
- **Backpressure.** Листенер не ждёт — `poll()` тянет новые записи бесконечно, очередь пула пухнет
  → **OOM** под нагрузкой. Контейнер больше не сдерживает потребление.
- **Дубли при ребалансе.** Партицию заберёт другой инстанс и перечитает с незакоммиченного оффсета,
  пока фоновые задачи ещё доделывают старое.

**Как починить.** Обрабатывать **синхронно** в листенере. Параллелизм в Kafka даётся **партициями +
`concurrency`** у контейнера, а не самодельным пулом:

```java
@KafkaListener(topics = "orders", concurrency = "3")  // не больше числа партиций
public void onOrder(ConsumerRecord<String, OrderEvent> rec, Acknowledgment ack) { ... }
```
🔗 Case 4 показывает правильное масштабирование: 3 партиции → 3 инстанса.
</details>

<details><summary>▸ <b>C3 — <code>catch (Exception) { println }</code> проглатывает ошибку 🟠</b></summary>

**Что.** Любая ошибка обработки гасится и логируется в stdout; сообщение считается «обработанным».

**Чем грозит.** Нет ни ретраев, ни DLQ. Транзиентный сбой биллинга (таймаут) → заказ молча потерян.
«Ядовитое» сообщение никто не заметит. Вместе с C1 потеря двойная.

**Как починить.** **Не глушить** — пробросить исключение, чтобы его поймал `DefaultErrorHandler`
(retry → DLT). Гасить можно только то, что осознанно решено игнорировать, и желательно с метрикой.
🔗 Case 5: исключение намеренно пробрасывается, дальше работает DLQ.
</details>

<details><summary>▸ <b>C4 — нет проверки <code>record.value() == null</code> 🟠</b></summary>

**Что.** `order.amount()` упадёт с NPE, если `value()` вернул `null` — это бывает у tombstone-записей
и (при `ErrorHandlingDeserializer`) у битого JSON.

**Чем грозит.** NPE улетает в C3 и тихо гасится → запись пропущена; без C3 — бесконечный реретрай.
Плюс `amount().doubleValue() > 0` молча отбрасывает заказы с нулевой/отрицательной суммой — это
бизнес-решение, а не место для тихого `if`.

**Как починить.** Явно проверять `null`, решать судьбу таких записей осознанно:
```java
OrderEvent order = record.value();
if (order == null) { ack.acknowledge(); return; }   // tombstone — пропускаем намеренно
```
</details>

<details><summary>▸ <b>C5 — неидемпотентное списание денег при at-least-once 🔴</b></summary>

**Что.** `chargeCustomer` — внешний побочный эффект (деньги), не привязанный к коммиту оффсета и
без ключа идемпотентности.

**Чем грозит.** Как только мы чиним C1 и получаем честный at-least-once, **повтор сообщения =
повторное списание**. Ребаланс, реролл пода, ретрай — и клиента спишут дважды. В Kafka доставка
«хотя бы один раз», поэтому **обработчик обязан быть идемпотентным**.

**Как починить.** Дедуп по бизнес-ключу: уникальный индекс на `orderId` в таблице обработанных,
идемпотентный ключ в запрос к биллингу, либо транзакционный паттерн (Case 6 — `processed_messages`
+ дедуп в БД). 🔗 Case 6: idempotent consumer + transactional producer (EOS).
</details>

<details><summary>▸ <b>C6 — <code>System.out.println</code> вместо логгера 🟡</b></summary>

**Что/чем грозит.** Нет уровней, нет корреляции, печатается только `getMessage()` без stacktrace —
в инциденте нечем разбираться. **Как починить.** `@Slf4j` + `log.error("...", e)` (со всем
исключением). В проекте уже принят `lombok @Slf4j`.
</details>

<details><summary>▸ <b>C7 — <code>ExecutorService</code> не закрывается 🟡</b></summary>

**Что/чем грозит.** Нет `@PreDestroy`/`shutdown()` — при остановке приложения задачи в очереди
теряются, потоки висят. (Актуально, только если пул вообще оставлять — а по C2 его лучше убрать.)
</details>

### Продюсер

<details><summary>▸ <b>P1 — <code>new KafkaProducer(...)</code> на каждое сообщение 🔴</b></summary>

**Что.** Продюсер создаётся внутри `publishNotification`, на каждый вызов.

**Чем грозит.** `KafkaProducer` **тяжёлый и потокобезопасный** — он задуман как долгоживущий
синглтон. Создание на каждое сообщение = новые TCP-соединения к брокерам, заново metadata fetch,
свой IO-поток и буфер — **никакого батчинга и сжатия**, дикий оверхед и резкий рост latency под
нагрузкой.

**Как починить.** Один общий продюсер на приложение. В Spring — инжектить общий
`KafkaTemplate<String, OrderEvent>` (бин), как во всех кейсах проекта:
```java
private final KafkaTemplate<String, OrderEvent> kafkaTemplate;   // singleton
```
</details>

<details><summary>▸ <b>P2 — продюсер не закрывается 🟠</b></summary>

**Что/чем грозит.** Нет `producer.close()` — утечка потоков/соединений (усугубляет P1), а
буферизованные записи могут не отправиться, т.к. нет ни `flush()`, ни `close()`.
**Как починить.** Общий бин закрывает Spring сам; при ручном создании — `try (KafkaProducer<...> p = ...)`.
</details>

<details><summary>▸ <b>P3 — <code>acks=0</code> 🔴</b></summary>

**Что.** Продюсер не ждёт подтверждения брокера.

**Чем грозит.** **Fire-and-forget на уровне брокера**: при любом сбое (лидер переключается, пакет
потерян) сообщение исчезает молча — продюсер считает, что всё хорошо. Для уведомлений ещё спорно,
но рядом тот же код мог бы слать важное.

**Как починить.** `acks=all` (+ на брокере `min.insync.replicas≥2` в проде) — запись подтверждается
после репликации в ISR. 🔗 Case 6 опирается на `acks=all` (через идемпотентность/транзакции).
</details>

<details><summary>▸ <b>P4 — <code>retries=5</code> без идемпотентного продюсера 🟠</b></summary>

**Что/чем грозит.** Ретраи без `enable.idempotence=true` дают **дубли** (ack потерялся, продюсер
переслал) и **переупорядочивание** (при `max.in.flight>1` повтор уезжает за следующим). А вместе с
`acks=0` ретраи вообще бессмысленны — подтверждать нечего.
**Как починить.** `enable.idempotence=true` (тянет `acks=all`, дедуп по producer id/sequence,
безопасный порядок). 🔗 Case 6.
</details>

<details><summary>▸ <b>P5 — результат <code>send()</code> игнорируется 🟠</b></summary>

**Что/чем грозит.** `send()` асинхронный; без колбэка/обработки `CompletableFuture` ошибка отправки
не видна — вместе с `acks=0` сообщение исчезает бесследно.
**Как починить.**
```java
kafkaTemplate.send("notifications", order.orderId(), order)
    .whenComplete((res, ex) -> { if (ex != null) log.error("send failed {}", order.orderId(), ex); });
```
</details>

<details><summary>▸ <b>P6 — <code>ProducerRecord</code> без ключа 🟠</b></summary>

**Что.** `new ProducerRecord<>("notifications", order)` — передан только value, ключа нет.

**Чем грозит.** Без ключа записи раскидываются по партициям (sticky/round-robin) → **порядок
уведомлений по одному заказу/клиенту не гарантирован**, возможен перекос. Порядок в Kafka — только
внутри партиции, а в одну партицию попадают записи с одинаковым ключом.
**Как починить.** Ключевать по `orderId` (или `customerId`): `send("notifications", order.orderId(), order)`.
🔗 Case 4 — ключ определяет партицию.
</details>

<details><summary>▸ <b>P7 — <code>bootstrap.servers=localhost:9092</code> захардкожен 🟡</b></summary>

**Что/чем грозит.** В контейнере брокер доступен как `kafka:9093`, а не `localhost` — в проде
сломается. **Как починить.** Брать из конфигурации/env (`${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}`),
как в `application.yml` всех кейсов.
</details>

### Конфигурация (`application.yml`)

<details><summary>▸ <b>Y1 — <code>enable-auto-commit: true</code> вместе с <code>ack-mode: manual</code> 🟠</b></summary>

**Что/чем грозит.** Противоречие. При `enable-auto-commit=true` Spring не включает ручной ack-режим
толком — оффсеты коммитятся фоном по таймеру **независимо от обработки**, а `ack.acknowledge()` в
коде по сути не управляет коммитом. Получаем неявную потерю/непредсказуемость.
**Как починить.** Раз используем `Acknowledgment` — `enable-auto-commit: false` и
`ack-mode: manual` (или `MANUAL_IMMEDIATE`). Одна модель коммита, не две.
</details>

<details><summary>▸ <b>Y2 — <code>auto-offset-reset: latest</code> 🟠</b></summary>

**Что/чем грозит.** Сработает, когда у группы **нет сохранённого оффсета** (первый деплой) или
оффсет «протух» после retention: консьюмер начнёт с конца и **молча пропустит весь backlog** —
накопленные заказы не обработаются.
**Как починить.** Для бизнес-обработки обычно `earliest`. `latest` — осознанный выбор для «только
новое». 🔗 Во всех кейсах проекта — `earliest`.
</details>

<details><summary>▸ <b>Y3 — <code>spring.json.trusted.packages: "*"</code> 🟠</b></summary>

**Что/чем грозит.** `JsonDeserializer` будет инстанцировать **любой** класс из заголовка типа —
классический вектор небезопасной десериализации, если в топик попадут чужие данные.
**Как починить.** Сузить до своих пакетов (`com.kafka.demo.*`) и пинить целевой тип
(`spring.json.value.default.type`) — в проекте так и сделано.
</details>

<details><summary>▸ <b>Y4 — <code>max.poll.records: 2000</code> при тяжёлой обработке 🟠</b></summary>

**Что/чем грозит.** Каждый `poll` отдаёт до 2000 записей, а на каждую — HTTP к биллингу. Если
обработка пачки не уложится в `max.poll.interval.ms` (по умолчанию 5 мин), брокер сочтёт консьюмер
мёртвым → **исключение из группы и ребаланс** → «застрявший» консьюмер по кругу. **Как починить.**
Снизить `max.poll.records`, либо поднять/настроить `max.poll.interval.ms` под реальное время
обработки, либо ускорить обработку. 🔗 Case 3 — батч + ручной коммит осознанно.
</details>

<details><summary>▸ <b>Y5 — нет <code>ErrorHandlingDeserializer</code> 🔴</b></summary>

**Что/чем грозит.** Если в `orders` прилетит битый JSON, голый `JsonDeserializer` бросит исключение
**внутри контейнера, до вашего кода**. Оффсет не сдвинется, контейнер будет перечитывать ту же
запись бесконечно → **партиция встанет колом** (poison pill блокирует всех за собой).
**Как починить.** Обернуть в `ErrorHandlingDeserializer` (delegate = `JsonDeserializer`); битые
записи тогда отдаются error-handler'у/DLT, а не валят поток. 🔗 Тема Case 5 (DLQ).
</details>

---

## Эталонная версия

<details><summary>▸ Показать исправленный <code>OrderNotificationService.java</code></summary>

```java
package com.kafka.demo.review;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderNotificationService {

    /** Один общий потокобезопасный продюсер на приложение (P1, P2). */
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final BillingClient billing;          // идемпотентный (C5)

    @KafkaListener(topics = "orders", groupId = "notification-service", concurrency = "3")
    public void onOrder(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        OrderEvent order = record.value();
        if (order == null) {                      // tombstone/битый JSON (C4)
            ack.acknowledge();
            return;
        }

        // Синхронно: порядок и backpressure держит контейнер, а не свой пул (C2).
        // Исключения НЕ глушим — их подхватит DefaultErrorHandler → DLT (C3).
        billing.chargeIdempotent(order.orderId(), order.amount());   // дедуп по orderId (C5)
        publishNotification(order);

        ack.acknowledge();                        // коммит ТОЛЬКО после успеха (C1)
    }

    public void publishNotification(OrderEvent order) {
        // Ключ = orderId → порядок по заказу + равномерные партиции (P6).
        // Результат обрабатываем, ошибки видим (P5).
        kafkaTemplate.send("notifications", order.orderId(), order)
            .whenComplete((res, ex) -> {
                if (ex != null) log.error("Не отправили уведомление по заказу {}", order.orderId(), ex);
            });
    }
}
```

И конфиг:
```yaml
spring:
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}   # P7
    consumer:
      group-id: notification-service
      auto-offset-reset: earliest          # Y2
      enable-auto-commit: false            # Y1
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      # Битые сообщения не валят поток (Y5):
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.value.default.type: com.kafka.demo.review.OrderEvent
        spring.json.trusted.packages: "com.kafka.demo.*"   # Y3
        max.poll.records: 100                              # Y4
    producer:
      acks: all                            # P3
      properties:
        enable.idempotence: true           # P4 (тянет acks=all, безопасный порядок)
    listener:
      ack-mode: manual                     # Y1
```
</details>

---

## Рубрика оценки

Считаем не «сколько строк нашёл», а **глубину объяснения** (что → чем грозит → как починить).

| Грейд | Ожидаемо | Маркеры |
|---|---|---|
| **Junior** | 4–7 находок, в основном 🟡/очевидные 🔴 | Видит `acks=0` (P3), eager-ack (C1), хардкод (P7), `println` (C6). Объясняет «потеряется», но не всегда *почему*. |
| **Middle** | 9–13, уверенно про гарантии | Ловит «продюсер на каждое сообщение» (P1), отсутствие ключа (P6), проглоченное исключение (C3), `latest` (Y2). Формулирует в терминах at-least/at-most-once. |
| **Senior** | 14+, включая тонкие | Видит проблему с пулом (C2) **целиком** (порядок + backpressure + гарантии), идемпотентность побочного эффекта (C5), `idempotence` vs `retries` (P4), poison pill без `ErrorHandlingDeserializer` (Y5), `max.poll.records` ↔ `max.poll.interval.ms` (Y4). Сразу предлагает правильную модель масштабирования. |

**Красные флаги:** «ack в начале — это правильно, чтобы не было дублей»; «продюсер каждый раз
создавать нормально»; «`acks=0` ок, Kafka же надёжная»; не отличает потерю от дублей; не понимает,
зачем ключ.

**Зелёные флаги:** сам формулирует «а что при ребалансе/падении вот здесь»; различает at-least-once
и идемпотентность как **разные** задачи; знает, что параллелизм даётся партициями; думает про
poison pill и обратное давление.

---

## Углубляющие вопросы по мотивам ревью

Задавайте после соответствующей находки — проверяют понимание, а не везение.

1. **(C1)** Вы перенесли `ack` в конец. Какую гарантию доставки получили? Чем платим? *(at-least-once; возможны дубли → нужна идемпотентность.)*
2. **(C2)** Нужно ускорить консьюмер. Почему пул потоков — плохой ответ и как масштабировать правильно? *(партиции + `concurrency`; один поток на партицию сохраняет порядок.)*
3. **(C2)** Что произойдёт при ребалансе, если фоновые задачи ещё не доделаны? *(другой инстанс перечитает с незакоммиченного оффсета → дубли/гонки.)*
4. **(C5)** at-least-once гарантирует доставку «хотя бы раз». Как тогда не списать деньги дважды? *(идемпотентность: дедуп по `orderId`, уникальный индекс, idempotency key.)*
5. **(C3/Y5)** Чем «ядовитое» сообщение отличается от транзиентного сбоя и как обработать каждое? *(retry для транзиентного, DLQ для poison; deser-ошибка — через `ErrorHandlingDeserializer`.)*
6. **(P1)** Сколько TCP-соединений и потоков при 1000 RPS в текущем коде? Почему продюсер — синглтон? *(потокобезопасен, батчит; пересоздание убивает батчинг.)*
7. **(P3/P4)** Сравните `acks=0/1/all`. Что добавляет `enable.idempotence=true` поверх `acks=all`? *(дедуп по producer id + sequence, безопасный порядок при ретраях.)*
8. **(P6)** Зачем ключ, если можно слать без него? Когда без ключа — нормально? *(ключ = порядок и co-partitioning; без ключа — когда порядок не нужен.)*
9. **(Y2)** `earliest` vs `latest` — когда какой и что выберет новый consumer group? *(reset срабатывает при отсутствии/протухании оффсета.)*
10. **(Y4)** Консьюмера выкидывает из группы каждые несколько минут под нагрузкой. Где копать? *(`max.poll.interval.ms` vs время обработки пачки `max.poll.records`.)*
11. **(C1+C5, дизайн)** Списание в биллинге и коммит оффсета — как сделать «всё или ничего»? *(внешний эффект неоткатываем → идемпотентность + ретраи; либо transactional outbox; чистый EOS — только внутри Kafka, Case 6.)*

---

## Быстрый разогрев (rapid-fire)

Короткие вопросы на 5–10 минут перед ревью (полный банк — в [02-interview-qa.md](02-interview-qa.md)):

1. Topic, partition, offset — в двух словах каждый.
2. Что гарантирует порядок в Kafka? *(только внутри партиции.)*
3. Консьюмеров в группе больше, чем партиций — что будет? *(лишние простаивают.)*
4. at-most-once / at-least-once / exactly-once — в чём разница на пальцах.
5. Что такое ребаланс и что его триггерит?
6. `acks=0/1/all` — отличие одной фразой на каждый.
7. Зачем сообщению ключ?
8. Что такое DLQ и когда туда отправлять?
9. `enable.idempotence` у продюсера — что чинит?
10. Consumer лагает. Первое, что проверите/покрутите?

---

**Дальше:** живой код — [Case 7 (live-coding)](03-case-7-livecoding.md). Полный банк теории —
[01-theory-checklist.md](01-theory-checklist.md) и [02-interview-qa.md](02-interview-qa.md).
