-- Idempotency ledger: one row per (event, consumer) that this service has fully processed.
-- Written in the same transaction as the handler's business changes (see IdempotentConsumer), so a
-- redelivered event hits the primary key and is skipped, while a failed attempt rolls the row back.
create table processed_events (
    event_id     uuid         not null,
    consumer     varchar(100) not null,
    event_type   varchar(100) not null,
    processed_at timestamptz  not null,
    primary key (event_id, consumer)
);

create index idx_processed_events_processed_at on processed_events (processed_at);
