create schema if not exists raw;

create table if not exists raw.ingestion_batches (
    batch_id bigint generated always as identity primary key,
    loaded_at timestamptz not null default clock_timestamp(),
    mode text not null check (mode in ('backfill', 'refresh')),
    start_year integer not null,
    end_year integer not null check (end_year >= start_year),
    source_releases jsonb not null,
    entities_fetched integer not null check (entities_fetched > 0),
    indicators_fetched integer not null check (indicators_fetched > 0),
    observations_fetched integer not null check (observations_fetched > 0),
    observations_changed integer not null default 0,
    flow_run_id uuid,
    check (observations_changed between 0 and observations_fetched)
);

create table if not exists raw.entities (
    entity_code text primary key,
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    last_changed_batch_id bigint not null references raw.ingestion_batches (batch_id)
);

create table if not exists raw.indicators (
    indicator_code text primary key,
    display_unit text not null,
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    last_changed_batch_id bigint not null references raw.ingestion_batches (batch_id)
);

create table if not exists raw.observations (
    entity_code text not null references raw.entities (entity_code),
    indicator_code text not null references raw.indicators (indicator_code),
    observation_year integer not null check (observation_year >= 1960),
    indicator_value numeric,
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    last_changed_batch_id bigint not null references raw.ingestion_batches (batch_id),
    primary key (entity_code, indicator_code, observation_year)
);

create index if not exists observations_changed_idx
    on raw.observations (last_changed_batch_id);
