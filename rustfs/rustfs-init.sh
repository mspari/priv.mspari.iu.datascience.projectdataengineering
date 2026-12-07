#!/bin/sh
# goal: create the buckets and one user per service (own key + policy)
# executed by: rustfs-init (once rustfs is healthy)

# stop at the first error
set -eu

# log in as admin (root key)
rc alias set rustfs "$RUSTFS_ENDPOINT_URL" "$RUSTFS_ADMIN_ACCESS_KEY" "$RUSTFS_ADMIN_SECRET_KEY"

# function to create a bucket in rustfs
# -> usage: create_bucket <name>
create_bucket() {
  rc bucket create "rustfs/$1" \
    --ignore-existing
}

# one bucket per stage, plus checkpoint and quarantine
create_bucket checkpoint
create_bucket bronze
create_bucket quarantine
create_bucket silver
create_bucket gold

# function to create a user in rustfs (rights via /policies)
# -> usage: create_user <access key> <secret key> <policy>
create_user() {
  rc admin user add rustfs "$1" "$2"
  rc admin policy create rustfs "$3" "/init/policies/$3.json"
  rc admin policy attach rustfs "$3" --user "$1"
}

# create one user per service (own key + policy)
create_user "$RUSTFS_DUCKDB_ACCESS_KEY" "$RUSTFS_DUCKDB_SECRET_KEY" duckdb-readonly
create_user "$RUSTFS_SPARK_ACCESS_KEY" "$RUSTFS_SPARK_SECRET_KEY" spark-readwrite
create_user "$RUSTFS_CLICKHOUSE_ACCESS_KEY" "$RUSTFS_CLICKHOUSE_SECRET_KEY" clickhouse-readgold

# show the result in the log
rc bucket list rustfs/
rc admin user ls rustfs