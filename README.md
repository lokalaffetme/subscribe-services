# Subscription Service

Сервис управления **тарифными планами** и **подписками** (PostgreSQL + Kafka) с интеграциями:
- **UsersService (gRPC)**: подгрузка пользователя при создании подписки + обработка user-событий из Kafka.
- **BillingService (HTTP)**: списание средств при создании подписки (с идемпотентностью).
- **Kafka (outbox)**: надёжная доставка доменных событий через таблицу `to_send_events`.

## Что умеет

- **Тарифные планы**: хранение и выдача списка планов (`GET /plans`).
- **Подписки**:
  - создание подписки (`POST /subscriptions`) с проверками (роль, активная подписка, списание в биллинге);
  - получение подписок пользователя (`GET /subscriptions/{user_id}`).
- **Outbox / события**:
  - события пишутся в `to_send_events` со статусом `waiting_for_send`;
  - отдельный фоновой процесс отправляет пачки событий в Kafka и помечает их как `sent`.
- **Фоновая обработка подписок**:
  - события “скоро закончится” за N дней до конца;
  - события “подписка закончилась” + аудит при деактивации.
- **Потребление user-событий из Kafka**: NewUser / BlockUser / UnBlockUser / DeletedUser.


- **Outbox sender**: каждые `workers.send_events_interval_seconds` секунд отправляет пачку до `workers.send_events_batch_limit`.
- **Cleanup**: раз в сутки чистит старые outbox-события старше `workers.cleanup_old_events_days` дней.
- **Expiration worker**: каждые `workers.subscribe_expiration_interval_hours` часов:
  - создаёт “ending soon” события;
  - деактивирует истёкшие подписки + создаёт “end”/audit события.