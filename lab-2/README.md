# Лабораторна робота 2: мікросервісна архітектура P2P-маркетплейсу зарядних станцій

Чотири сервіси на Java 17 / Spring Boot 3.4 (за обмеженими контекстами з ЛР1) та інфраструктура:
реєстр сервісів, API-шлюз, брокер повідомлень, окрема БД для кожного сервісу.

| Контейнер | Роль | Порт на хості |
|---|---|---|
| api-gateway (Traefik v3.1) | edge-сервіс, серверне балансування | 8080 (API), 8090 (dashboard) |
| consul (1.19) | реєстр сервісів, health checks | 8500 (UI) |
| rabbitmq (3.13) | брокер, topic exchange `ev.events` | 15672 (UI, ev / ev) |
| postgres (16) | окрема база та роль для кожного сервісу | — |
| catalog-service | каталог зарядних станцій: `/api/chargers` | через шлюз |
| booking-service | бронювання: `/api/bookings`, `/api/trace` | через шлюз |
| billing-service | ціни та оплата: `/api/quotes`, `/api/payments` | через шлюз |
| notification-service | сповіщення (споживач подій): `/api/notifications` | через шлюз |

Стек: Spring Cloud Consul Discovery, Spring Cloud LoadBalancer (клієнтський round-robin),
Resilience4j (circuit breaker), Spring AMQP, Spring JDBC, transactional outbox.

## Запуск

Потрібні Docker (Compose v2) і, для демо-клієнта, JDK 17+. Образи збираються всередині Docker,
Maven на хості не потрібен.

```bash
docker compose up -d --build
docker compose up -d --no-build --scale catalog-service=3 --scale booking-service=2 \
  --scale billing-service=2 --scale notification-service=3

java demo/Demo.java status          # реєстр Consul і таблиця маршрутів Traefik
java demo/Demo.java trace hello     # синхронний ланцюг gateway -> booking -> billing -> catalog
java demo/Demo.java saga            # створення/зміна сутностей -> події -> споживачі
java demo/Demo.java balance 30      # серверне та клієнтське балансування
java demo/Demo.java consumers 30    # competing consumers на одній черзі
java demo/Demo.java failover        # падіння репліки, реакція Consul і трафік
java demo/Demo.java breaker         # пауза billing, circuit breaker
java demo/Demo.java queues          # черги та прив'язки RabbitMQ

docker compose down -v              # зупинити і видалити дані
```

Приклад запиту без демо-клієнта:

```bash
curl -s localhost:8080/api/chargers
curl -s -X POST localhost:8080/api/bookings -H 'Content-Type: application/json' \
  -d '{"charger_id":"ch-001","driver_id":"drv-1","start_at":"2026-12-01T10:00:00+02:00","end_at":"2026-12-01T12:00:00+02:00"}'
```

## Структура

- `pom.xml` — батьківський Maven-проєкт (Spring Boot 3.4.13, Spring Cloud 2024.0.3, Resilience4j 2.2.0).
- `evlib/` — спільна бібліотека `ua.evcharge.lib`: реєстрація в Consul, `ServiceClient` (виклики з
  балансуванням, повтором і circuit breaker), `/health`, обробка помилок, `Messaging` (топологія RabbitMQ,
  publisher confirms, обгортка споживача), `db/Database` (міграція схеми, transactional outbox, ідемпотентність).
- `services/<name>/` — код сервісу (application, controller, `db/schema.sql`); `services/Dockerfile`
  збирає будь-який сервіс (`--build-arg SERVICE=<name>`).
- `infra/postgres/init.sql` — бази даних і ролі.
- `demo/Demo.java` — консольний клієнт для демонстрації (лише JDK).
