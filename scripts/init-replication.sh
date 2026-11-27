#!/bin/sh
set -eu
psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replica_dev';
SQL
# A replication role needs an explicit 'replication' pg_hba.conf rule.
printf '\nhost replication replicator all scram-sha-256\n' >> "$PGDATA/pg_hba.conf"
