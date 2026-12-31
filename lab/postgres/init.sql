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

-- Schema changes as data. Postgres doesn't put DDL in the logical replication stream, and
-- only describes a table's new shape alongside that table's next change. This event trigger
-- writes every ALTER TABLE on a published table into a published table of its own, inside
-- the same transaction, with the table's columns as they are now and the values Postgres
-- keeps for rows that existed before a column was added. So the change arrives in the stream
-- at exactly the commit where it happened.
create table lakeshore_ddl (
    id          bigserial primary key,
    at          timestamptz not null default now(),
    command     text not null,
    object      text not null,
    table_name  text not null,
    columns     jsonb not null,
    missing     jsonb not null default '{}'
);
alter table lakeshore_ddl replica identity full;

create function lakeshore_record_ddl() returns event_trigger language plpgsql as $$
declare
    r record;
    cols jsonb;
    miss jsonb;
begin
    -- A rename reports the column it renamed, everything else the table itself.
    for r in select distinct on (objid) * from pg_event_trigger_ddl_commands()
             where object_type in ('table', 'table column') loop
        if not exists (select 1 from pg_publication_rel pr join pg_publication p on p.oid = pr.prpubid
                       where p.pubname = 'lakeshore' and pr.prrelid = r.objid) then
            continue;
        end if;
        select jsonb_agg(jsonb_build_object('name', attname, 'type', atttypid::int, 'mod', atttypmod) order by attnum),
               coalesce(jsonb_object_agg(attname, attmissingval::text) filter (where atthasmissing), '{}')
          into cols, miss
          from pg_attribute
         where attrelid = r.objid and attnum > 0 and not attisdropped;
        insert into lakeshore_ddl (command, object, table_name, columns, missing)
        values (r.command_tag, r.object_identity, (select relname from pg_class where oid = r.objid), cols, miss);
    end loop;
end $$;

create event trigger lakeshore_ddl on ddl_command_end when tag in ('ALTER TABLE')
    execute function lakeshore_record_ddl();

alter publication lakeshore add table lakeshore_ddl;
