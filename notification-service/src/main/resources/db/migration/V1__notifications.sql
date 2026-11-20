create table notifications (
    id         bigserial primary key,
    order_id   uuid          not null,
    event_type varchar(64)   not null,
    channel    varchar(16)   not null,
    recipient  varchar(255)  not null,
    subject    varchar(255)  not null,
    body       varchar(2000) not null,
    created_at timestamptz   not null
);

create index idx_notifications_order on notifications (order_id);
create index idx_notifications_created on notifications (created_at desc);
