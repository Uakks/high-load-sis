#!/bin/sh
set -eu
mkdir -p "$PGDATA"
chmod 700 "$PGDATA"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo 'Initializing read replica using pg_basebackup...'
  until pg_basebackup -h primary -U replicator -D "$PGDATA" -Fp -Xs -R -P; do
    echo 'Waiting for replication base backup...'
    find "$PGDATA" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
    sleep 2
  done
  # Local dev password only; in production use a secret store.
  sed -i "s#^primary_conninfo = .*#primary_conninfo = 'host=primary port=5432 user=replicator password=replica_dev application_name=replica'#" "$PGDATA/postgresql.auto.conf"
fi
exec postgres -D "$PGDATA" -c hot_standby=on -c max_connections=150
