-- Read-only login for Grafana. Runs once, when the Postgres container initialises its volume.
create role grafana_ro login password 'grafana_ro';
grant usage on schema raw, marts, monitoring, quarantine to grafana_ro;
grant select on all tables in schema raw, marts, monitoring, quarantine to grafana_ro;
alter default privileges in schema raw, marts, monitoring, quarantine grant select on tables to grafana_ro;
