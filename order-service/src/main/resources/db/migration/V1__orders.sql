create table orders (
    id             uuid primary key,
    customer_email varchar(255)  not null,
    status         varchar(32)   not null,
    total_amount   numeric(12, 2),
    failure_reason varchar(500),
    created_at     timestamptz   not null,
    updated_at     timestamptz   not null,
    version        bigint        not null default 0
);

create index idx_orders_status_created on orders (status, created_at desc);
create index idx_orders_created on orders (created_at desc);

create table order_items (
    id         bigserial primary key,
    order_id   uuid         not null references orders (id) on delete cascade,
    sku        varchar(64)  not null,
    quantity   int          not null check (quantity > 0),
    unit_price numeric(12, 2)
);

create index idx_order_items_order on order_items (order_id);
