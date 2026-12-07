#!/bin/sh
# goal: create the lake buckets and one user per service (own key + policy) once rustfs is healthy
# executed by: rustfs-init
# every command may run again: existing buckets are ignored, users and policies are updated

# stop at the first error
set -eu

# log in as admin (root key)
rc alias set rustfs http://rustfs:9000 "$RUSTFS_ACCESS_KEY" "$RUSTFS_SECRET_KEY"

rc bucket create rustfs/checkpoint --ignore-existing
rc bucket create rustfs/bronze --ignore-existing
rc bucket create rustfs/quarantine --ignore-existing
rc bucket create rustfs/silver --ignore-existing
rc bucket create rustfs/gold --ignore-existing

# create_user <access key> <secret key> <policy>: the user gets only the rights of rustfs/policies/<policy>.json
create_user() {
  rc admin user add rustfs "$1" "$2"
  rc admin policy create rustfs "$3" "/init/policies/$3.json"
  rc admin policy attach rustfs "$3" --user "$1"
}

# spark: read + write on all buckets
create_user "$RUSTFS_SPARK_ACCESS_KEY" "$RUSTFS_SPARK_SECRET_KEY" spark-readwrite
# clickhouse: read gold only
create_user "$RUSTFS_CLICKHOUSE_ACCESS_KEY" "$RUSTFS_CLICKHOUSE_SECRET_KEY" clickhouse-readgold
# duckdb: read all buckets (debugging)
create_user "$RUSTFS_DUCKDB_ACCESS_KEY" "$RUSTFS_DUCKDB_SECRET_KEY" duckdb-readonly