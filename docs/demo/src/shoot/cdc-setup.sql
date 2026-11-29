-- demo Postgres: an orders table with 1000 rows, owned by the cdc role (REPLICATION, see docs/cdc.md)
CREATE TABLE orders (id serial PRIMARY KEY, customer text NOT NULL, city text NOT NULL,
  amount_inr numeric(10,2) NOT NULL, status text NOT NULL DEFAULT 'PLACED', created timestamptz NOT NULL DEFAULT now());
INSERT INTO orders (customer, city, amount_inr)
  SELECT (ARRAY['ravi','priya','arjun','meera','kabir','ananya'])[1 + i % 6],
         (ARRAY['Bengaluru','Mumbai','Delhi','Hyderabad','Chennai','Kolkata'])[1 + i % 6], 199 + (i * 37) % 9000
  FROM generate_series(1, 1000) i;
