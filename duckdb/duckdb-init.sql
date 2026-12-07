-- goal: allow querying the buckets of rustfs
-- executed by: duckdb

INSTALL httpfs;
LOAD httpfs;

-- log in as duckdb user (read-only), via the s3 api of rustfs
CREATE OR REPLACE SECRET datalake (
    TYPE s3,
    KEY_ID getenv('RUSTFS_DUCKDB_ACCESS_KEY'),
    SECRET getenv('RUSTFS_DUCKDB_SECRET_KEY'),
    ENDPOINT getenv('RUSTFS_ENDPOINT'),
    USE_SSL false,
    URL_STYLE 'path'
);