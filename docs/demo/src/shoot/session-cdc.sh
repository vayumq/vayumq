#!/bin/bash
# Scene 6: built-in Postgres CDC. psql is `docker exec` into the vayu-demo-pg container.
source "$(dirname "$0")/lib.sh"
sleep 0.5
run "psql -c 'SELECT count(*) AS orders FROM orders'"
run vayu cdc add store postgres://cdc@localhost:55462/shop --tables public.orders
sleep 2
run vayu cdc list
sleep 1
run "psql -c \"INSERT INTO orders (customer, city, amount_inr) VALUES ('asha', 'Pune', 1499.00)\""
sleep 1.5
run "psql -c \"UPDATE orders SET status = 'PAID' WHERE id = 1001\""
sleep 1.5
run "psql -c \"UPDATE orders SET status = 'SHIPPED' WHERE id = 1001\""
sleep 1.5
run "psql -q < bulk-changes.sql"
sleep 3
run cdc-verify store.public.orders
sleep 3
