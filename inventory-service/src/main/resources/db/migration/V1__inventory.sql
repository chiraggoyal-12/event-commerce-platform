create table products (
    sku                varchar(64) primary key,
    name               varchar(255)   not null,
    price              numeric(12, 2) not null check (price >= 0),
    available_quantity int            not null check (available_quantity >= 0),
    reserved_quantity  int            not null default 0 check (reserved_quantity >= 0),
    updated_at         timestamptz    not null,
    version            bigint         not null default 0
);

create table reservations (
    id         uuid primary key,
    order_id   uuid        not null unique,
    status     varchar(16) not null,
    created_at timestamptz not null,
    updated_at timestamptz not null,
    version    bigint      not null default 0
);

create table reservation_items (
    id             bigserial primary key,
    reservation_id uuid           not null references reservations (id) on delete cascade,
    sku            varchar(64)    not null references products (sku),
    quantity       int            not null check (quantity > 0),
    unit_price     numeric(12, 2) not null
);

create index idx_reservation_items_reservation on reservation_items (reservation_id);
