-- Demo catalog. SKU-001..SKU-010 have deep stock (good for load tests);
-- SKU-LIMITED has 2 units so the "insufficient stock" path is easy to demo.
insert into products (sku, name, price, available_quantity, reserved_quantity, updated_at)
values ('SKU-001', 'Mechanical Keyboard', 89.99, 100000, 0, now()),
       ('SKU-002', 'Wireless Mouse', 24.50, 100000, 0, now()),
       ('SKU-003', '27in Monitor', 279.00, 100000, 0, now()),
       ('SKU-004', 'USB-C Hub', 39.95, 100000, 0, now()),
       ('SKU-005', 'Laptop Stand', 45.00, 100000, 0, now()),
       ('SKU-006', 'Noise Cancelling Headphones', 199.00, 100000, 0, now()),
       ('SKU-007', 'Webcam 1080p', 59.99, 100000, 0, now()),
       ('SKU-008', 'Desk Mat', 19.99, 100000, 0, now()),
       ('SKU-009', 'Portable SSD 1TB', 109.00, 100000, 0, now()),
       ('SKU-010', 'Ergonomic Chair', 349.00, 100000, 0, now()),
       ('SKU-LIMITED', 'Limited Edition Figurine', 499.00, 2, 0, now());
