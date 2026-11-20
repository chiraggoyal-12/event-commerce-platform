-- One Postgres instance, one database per service. Each service only ever connects to its own
-- database, so service boundaries are enforced at the connection level (no cross-service joins).
create database orders;
create database inventory;
create database payments;
create database notifications;
