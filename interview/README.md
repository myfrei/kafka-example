# Материалы для проверки знаний по Apache Kafka

Учебно-проверочный комплект к этому проекту (6 кейсов на Java 21 + Spring Boot 3.5 + Spring Kafka).
Помогает закрепить теорию после прохождения кейсов и провести техническое интервью.

## Состав

| Файл | Назначение | Кому |
|---|---|---|
| [01-theory-checklist.md](01-theory-checklist.md) | План проверки теории — 9 блоков от основ до EOS, с практическими проверками прямо в проекте | Самопроверка / ментор |
| [02-interview-qa.md](02-interview-qa.md) | Вопросы и ответы от Junior до Senior + блок вопросов по коду этого проекта (ответы под спойлером) | Интервьюер / самотест |
| [03-case-7-livecoding.md](03-case-7-livecoding.md) | Задача «Case 7» для live-coding в стиле существующих кейсов + эталон и критерии оценки | Интервьюер |
| [04-code-review.md](04-code-review.md) | Code-review **#1 (Middle)** — сервис уведомлений: гарантии доставки, жизненный цикл продюсера, многопоточность. Разбор ~19 ошибок, эталон, рубрика, вопросы | Интервьюер |
| [05-code-review-junior.md](05-code-review-junior.md) | Code-review **#2 (Junior)** — регистрация: блокирующая отправка, ручные ретраи, потокобезопасность, утечка пароля. Короткое, более очевидное | Интервьюер |
| [06-code-review-senior.md](06-code-review-senior.md) | Code-review **#3 (Senior)** — платежи с *ложным* exactly-once: атомарность БД↔Kafka↔offset, идемпотентность, outbox. Дизайн-разбор | Интервьюер |
| [code-review/](code-review/) · [code-review-2/](code-review-2/) · [code-review-3/](code-review-3/) | Что даёшь кандидату: «плохой» код + (для #1/#3) `application.yml` + инструкция **без ответов** (грузится в онлайн-редактор) | Кандидат |

## Как пользоваться

**Для самопроверки после изучения Kafka:**
1. Пройдите [план проверки теории](01-theory-checklist.md) блок за блоком, отмечая галочки. Каждый блок привязан к конкретному кейсу — поднимите его (`docker-compose --profile caseN up -d`) и выполните «практические проверки».
2. Прогоните себя по [вопросам и ответам](02-interview-qa.md), не раскрывая спойлеры с ответами.
3. Попробуйте реализовать [Case 7](03-case-7-livecoding.md) с нуля по спецификации.

**Для проведения интервью:**
1. Тёплый старт — 5–10 вопросов из разделов A/B [Q&A](02-interview-qa.md) (или rapid-fire из [04](04-code-review.md)).
2. Углубление — раздел C (Senior) и раздел D (вопросы по коду проекта).
3. Code-review — дайте кандидату папку с «плохим» кодом по нужному уровню: **Junior** → [code-review-2/](code-review-2/) ([разбор](05-code-review-junior.md)), **Middle** → [code-review/](code-review/) ([разбор](04-code-review.md)), **Senior** → [code-review-3/](code-review-3/) ([разбор](06-code-review-senior.md)). Кандидат ищет проблемы и/или правит код; в каждом разборе — карта ошибок, эталон, рубрика и углубляющие вопросы (для интервьюера).
4. Live-coding — [Case 7](03-case-7-livecoding.md): кандидат пишет код, в файле есть рубрика оценки и эталонное решение для интервьюера.

## Карта «концепт → кейс»

| Концепт | Кейс | Файл/материал |
|---|---|---|
| Consumer group, rebalancing, failover | Case 1 | Блок 2, 6 |
| Manual offset, replay, внешнее хранение оффсетов | Case 2 | Блок 3 |
| Batch consumption | Case 3 | Блок 4 |
| Партиции, ключи, масштабирование | Case 4 | Блок 5 |
| DLQ, обработка ошибок (blocking retry) | Case 5 | Блок 6 |
| Transactions, idempotence, EOS, `read_committed` | Case 6 | Блок 7 |
| **Non-blocking retries (retry topics)** | **Case 7 (live-coding)** | [03-case-7-livecoding.md](03-case-7-livecoding.md) |
| **Гарантии доставки, идемпотентность, типичные ошибки** | сквозной | Code-review: [04 (Middle)](04-code-review.md) · [05 (Junior)](05-code-review-junior.md) · [06 (Senior)](06-code-review-senior.md) |
