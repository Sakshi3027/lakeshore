-- The source database lakeshore copies from: a small shop that never stops changing.

create table customers (
    id          bigserial primary key,
    email       text not null unique,
    name        text,
    address     jsonb,
    tier        text not null default 'standard',
    created_at  timestamptz not null default now()
);

create table orders (
    id           uuid primary key,
    customer_id  bigint not null references customers (id),
    status       text not null,
    total        numeric(12, 2) not null,
    items        jsonb not null,
    notes        text,
    placed_at    timestamptz not null
);

create table payments (
    id           bigint primary key,
    order_id     uuid not null references orders (id),
    amount       numeric(12, 2) not null,
    currency     char(3) not null,
    method       varchar(16) not null,
    captured_at  timestamptz
);

create index on orders (customer_id);
create index on payments (order_id);

-- Deletes and key changes must carry the whole old row, not just the key.
alter table customers replica identity full;
alter table orders replica identity full;
alter table payments replica identity full;

create publication lakeshore for table customers, orders, payments;
