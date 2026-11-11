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

Потрібні Docker (Compose v2) і, для демо-клієнта, JDK 17+. Maven на хості не потрібен.
Якщо запущено брокер із ЛР2, почніть з `docker compose down -v` (змінились аргументи черг).

```bash
docker compose up -d --build

java demo/Demo.java saga              # щасливий шлях саги
java demo/Demo.java queues            # exchange, черги, DLX і DLQ
java demo/Demo.java outbox            # брокер зупинено -> подія чекає в outbox; дублікат відкидає inbox
java demo/Demo.java dlq               # запис billing падає -> 3 спроби -> DLQ -> компенсація
java demo/Demo.java timeout 45        # billing заблоковано -> компенсація за тайм-аутом, пізній DLQ ігнорується
java demo/Demo.java timeout 35        # billing встигає після тайм-ауту -> блокування коштів знімається

docker compose up -d --no-build --scale booking-service=2 --scale billing-service=2
java demo/Demo.java consistency 30    # 30 саг паралельно, перевірка узгодженості між базами
java demo/Demo.java tables            # вміст outbox / inbox / saga_log / payments

docker compose down -v
```

Команди з ЛР2 (`status`, `trace`, `balance`, `consumers`, `failover`, `breaker`) теж працюють.

## Структура

- `pom.xml` — батьківський Maven-проєкт (Spring Boot 3.4.13, Spring Cloud 2024.0.3, Resilience4j 2.2.0).
- `evlib/` — спільна бібліотека `ua.evcharge.lib`: discovery, `ServiceClient`, `/health`, `Messaging`
  (топологія з DLX/DLQ, publisher confirms, повтори, dead-letter recoverer), `db/Database`
  (міграція схеми, outbox із ретранслятором, inbox `processed_messages`).
- `services/<name>/` — код сервісу; `booking/BookingSaga.java` — сторона саги в booking-service
  (вердикти оплати, компенсація за DLQ і тайм-аутом, `saga_log`).
- `infra/postgres/init.sql` — бази даних і ролі.
- `demo/Demo.java` — консольний клієнт для демонстрації (лише JDK).
