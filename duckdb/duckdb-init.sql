-- S3 support
INSTALL httpfs;
LOAD httpfs;

CREATE OR REPLACE SECRET datalake (
    TYPE s3,
    KEY_ID getenv('RUSTFS_DUCKDB_ACCESS_KEY'),
    SECRET getenv('RUSTFS_DUCKDB_SECRET_KEY'),
    ENDPOINT getenv('RUSTFS_ENDPOINT_URL'),
    USE_SSL false,
    URL_STYLE 'path'
);