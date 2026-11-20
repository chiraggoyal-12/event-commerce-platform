create table payments (
    id             uuid primary key,
    order_id       uuid           not null unique,
    amount         numeric(12, 2) not null,
    status         varchar(16)    not null,
    failure_reason varchar(500),
    created_at     timestamptz    not null
);
