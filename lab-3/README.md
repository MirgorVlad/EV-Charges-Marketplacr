# Лабораторна робота 3: розподілені транзакції (outbox, DLQ, сага)

Розширює систему з ЛР2 надійною обробкою розподілених транзакцій:

- **Transactional outbox** — подія пишеться в таблицю `outbox` у тій самій транзакції, що й дані;
  ретранслятор публікує її в RabbitMQ (at-least-once). Таблиця `processed_messages` (inbox) робить
  споживачів ідемпотентними.
- **Повтори та DLQ** — 3 спроби з паузою, далі повідомлення йде через `ev.dlx` у `<queue>.dlq`.
- **Сага бронювання/оплати** (хореографія): `Pending` → `payment.authorized` → `Confirmed`
  або `payment.declined` → `Rejected`. Компенсація (`Cancelled` + `booking.cancelled`, billing знімає
  блокування коштів) запускається повідомленням у `billing.booking-events.dlq` або тайм-аутом саги
  (`BOOKING_SAGA_TIMEOUT`, 30 с) — що настане раніше.
- **Ін'єкція збою** — запис оплати для водія з id, що починається з `fault-`, падає (тригер БД);
  запис, що чекає на блокування довше за `BILLING_WRITE_LOCK_TIMEOUT` (12 с), теж падає.

| Контейнер | Роль | Порт на хості |
|---|---|---|
| api-gateway (Traefik v3.1) | edge-сервіс, серверне балансування | 8080 (API), 8090 (dashboard) |
| consul (1.19) | реєстр сервісів, health checks | 8500 (UI) |
| rabbitmq (3.13) | брокер, `ev.events`, DLX `ev.dlx` | 15672 (UI, ev / ev) |
| postgres (16) | окрема база та роль для кожного сервісу | — |
| catalog-service | каталог зарядних станцій: `/api/chargers` | через шлюз |
| booking-service | бронювання і сага: `/api/bookings`, `/api/bookings/{id}/saga` | через шлюз |
| billing-service | ціни та оплата: `/api/quotes`, `/api/payments` | через шлюз |
| notification-service | сповіщення: `/api/notifications` | через шлюз |

## Запуск

Для запуску системи потрібен лише Docker (Compose v2): `docker compose up -d --build`.
Якщо запущено брокер із ЛР2, почніть з `docker compose down -v` (змінились аргументи черг).

## Сценарні тести (`system-tests/`)

Кожен сценарій — окремий JUnit-тест «чорної скриньки»: він звертається до шлюзу, Consul, Traefik і
RabbitMQ на `localhost` та керує `docker compose` (масштабування, stop/kill/pause, psql), друкує
хід сценарію і перевіряє результат твердженнями. Потрібні JDK 17+ і Maven. Якщо стек не запущено,
тести піднімають його самі (`docker compose up -d --build --wait`) і залишають запущеним.

```bash
mvn -P system-tests -pl system-tests test                                   # усі сценарії (~6 хв)
mvn -P system-tests -pl system-tests test -Dtest='Lab3ScenariosTest#dlq'    # один сценарій
```

| Тест | Сценарій |
|---|---|
| `Lab2ScenariosTest#status` | реєстр Consul і маршрути Traefik |
| `Lab2ScenariosTest#trace` | синхронний ланцюг gateway → booking → billing → catalog |
| `Lab2ScenariosTest#saga` | події сутностей; бронювання Confirmed / 409 / Rejected / Cancelled |
| `Lab2ScenariosTest#queues` | exchange, прив'язки, черги, DLX і DLQ |
| `Lab2ScenariosTest#balance` | балансування в Traefik і клієнтське (catalog ×3, billing ×2) |
| `Lab2ScenariosTest#consumers` | конкурентні споживачі однієї черги (notification ×2) |
| `Lab2ScenariosTest#failover` | `docker kill` репліки catalog: Consul, шлюз, повтор на клієнті |
| `Lab2ScenariosTest#breaker` | billing на паузі → circuit breaker Open → Half-open → Closed |
| `Lab3ScenariosTest#outbox` | брокер зупинено → подія чекає в outbox; дублікат відкидає inbox |
| `Lab3ScenariosTest#dlq` | запис billing падає → 3 спроби → DLQ → компенсація |
| `Lab3ScenariosTest#timeoutLockOutlastsRetries` | блокування 45 с → компенсація за тайм-аутом, пізній DLQ ігнорується |
| `Lab3ScenariosTest#timeoutLateVerdict` | блокування 35 с → пізній вердикт ігнорується, кошти розблоковуються |
| `Lab3ScenariosTest#consistency` | 30 саг паралельно (booking ×2, billing ×2), узгодженість баз |
| `Lab3ScenariosTest#tables` | outbox / inbox / saga_log / payments; усі події опубліковані |

Хід кожного сценарію зберігається в `system-tests/target/scenario-logs/<Клас>.<метод>.log`
(інша тека: `-Dscenario.logs=<шлях>`) — це матеріал для протоколу. Зупинка: `docker compose down -v`.

## Структура

- `pom.xml` — батьківський Maven-проєкт (Spring Boot 3.4.13, Spring Cloud 2024.0.3, Resilience4j 2.2.0).
- `evlib/` — спільна бібліотека `ua.evcharge.lib`: discovery, `ServiceClient`, `/health`, `Messaging`
  (топологія з DLX/DLQ, publisher confirms, повтори, dead-letter recoverer), `db/Database`
  (міграція схеми, outbox із ретранслятором, inbox `processed_messages`).
- Доступ до БД — Spring Data JDBC (без JPA): сутності-записи з `@Table`, репозиторії
  `ListCrudRepository`; специфічний для PostgreSQL SQL (`ON CONFLICT`, `RETURNING`, `FOR UPDATE SKIP
  LOCKED`, advisory locks, jsonb) — через `@Query`. Репозиторії evlib: `OutboxRepository`,
  `InboxRepository`; `PersistenceConfig` вмикає сканування репозиторіїв у `ua.evcharge`.
- `services/<name>/` — код сервісу, три шари:
  - вхідні адаптери — `*Controller` (HTTP: валідація, форма відповіді) і `*Listener` (RabbitMQ,
    таймер саги); бізнес-логіки не містять;
  - сервіси (`@Service`, межі транзакцій `@Transactional`) — `ChargerService`, `BookingService`,
    `BookingSaga` (сторона саги в booking-service: вердикти оплати, компенсація за DLQ і тайм-аутом,
    `saga_log`), `PricingService`, `PaymentService`; порушення правил — `DomainException`
    (evlib), яку `WebConfig` перетворює на 404 / 409 / 422;
  - доступ до даних — сутності (`Charger`, `Booking`, `SagaStep`, `Payment`) і репозиторії.
  `BookingService.create` виконує синхронні виклики catalog і billing поза транзакцією БД, а
  локальну транзакцію відкриває лише для запису бронювання, outbox і кроку саги.
- `infra/postgres/init.sql` — бази даних і ролі.
- `system-tests/` — сценарні тести (Maven-профіль `system-tests`; не входить у звичайну збірку й
  образи): `Apis` (виклики HTTP API), `Stack` (docker compose), `Lab2ScenariosTest`, `Lab3ScenariosTest`.
