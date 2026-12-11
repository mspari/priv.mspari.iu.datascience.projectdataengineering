# goal: load one gold version (YYYY-Qn) into clickhouse
# executed by: airflow
import base64
import os
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass

# the clickhouse database that serves the gold tables
DATABASE = "machinelearning"

# the gold tables, loaded and swapped together (both always hold the same version)
GOLD_TABLES = [
    "training",
    "features"
]

# max. seconds one query may take (loading a whole gold version takes a while)
QUERY_TIMEOUT_SECONDS = 1800


## ENV & CLI

@dataclass(frozen=True)
class EnvConfig:
    clickhouse_address: str
    clickhouse_user: str
    clickhouse_password: str


# invalid usage of the script (i.e. missing or invalid command line argument)
class UsageError(ValueError):
    pass


# missing or invalid value in the .env file
class ConfigError(Exception):
    pass


# clickhouse answered a query with an error
class ClickHouseError(Exception):
    pass


# the loaded table has not the same row count as gold
class RowCountError(Exception):
    pass


# there is no complete older version to roll back to
class RollbackError(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    clickhouse_address = os.environ.get("CLICKHOUSE_ADDRESS")
    if not clickhouse_address:
        raise ConfigError("CLICKHOUSE_ADDRESS not set in .env file")

    clickhouse_user = os.environ.get("CLICKHOUSE_ADMIN_USER")
    if not clickhouse_user:
        raise ConfigError("CLICKHOUSE_ADMIN_USER not set in .env file")

    clickhouse_password = os.environ.get("CLICKHOUSE_ADMIN_PASSWORD")
    if not clickhouse_password:
        raise ConfigError("CLICKHOUSE_ADMIN_PASSWORD not set in .env file")

    return EnvConfig(
        clickhouse_address=clickhouse_address,
        clickhouse_user=clickhouse_user,
        clickhouse_password=clickhouse_password
    )


# read the command (and for "all" the version) from command line
# format: load-gold.py all YYYY-Qn | load-gold.py rollback
def read_command_from_cli() -> tuple[str, str]:
    usage = "usage: load-gold.py all YYYY-Qn | load-gold.py rollback"

    if len(sys.argv) == 2 and sys.argv[1] == "rollback":
        return "rollback", ""

    if len(sys.argv) != 3:
        raise UsageError(f"invalid number of arguments! {usage}")

    if sys.argv[1] != "all":
        raise UsageError(f"unknown command '{sys.argv[1]}'! {usage}")

    version = sys.argv[2]
    if not re.fullmatch(r"\d{4}-Q[1-4]", version):
        raise UsageError(f"invalid version '{version}'! {usage}")

    return "all", version


## CLICKHOUSE

# run one sql statement over http and return the answer as text
def query(env_config: EnvConfig,
          sql_statement: str) -> str:
    # the password goes into a header, never into the url
    login = base64.b64encode(f"{env_config.clickhouse_user}:{env_config.clickhouse_password}".encode()).decode()
    request = urllib.request.Request(
        f"http://{env_config.clickhouse_address}/?wait_end_of_query=1",
        data=sql_statement.encode(),
        method="POST",
        headers={"Authorization": f"Basic {login}"})
    try:
        with urllib.request.urlopen(request, timeout=QUERY_TIMEOUT_SECONDS) as response:
            return response.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise ClickHouseError(e.read().decode().strip()) from e


# the gold files of one table version, read through the named collection rustfs_gold (no key in the query)
def get_gold_source(table: str,
                    version: str) -> str:
    return f"s3(rustfs_gold, filename='{table}/year_quarter={version}/*.parquet')"


# the version a table holds
# -> only one version is allowed to be live at a time, therefore any is fine
def get_loaded_version(env: EnvConfig,
                       table: str) -> str:
    return query(env, f"SELECT any(gold_version) FROM {DATABASE}.{table}")


## LOAD

# load version into _next and compare the row counts
def load_next(env_config: EnvConfig,
              table: str,
              version: str) -> None:
    # read number of rows in gold
    gold_rows = int(query(env_config, f"SELECT count() FROM {get_gold_source(table, version)}"))

    # ensure the _next table exists
    query(env_config, f"CREATE TABLE IF NOT EXISTS {DATABASE}.{table}_next AS {DATABASE}.{table}")
    # ensure the _next table is empty
    query(env_config, f"TRUNCATE TABLE {DATABASE}.{table}_next")

    # load the gold into _next
    query(env_config, f"INSERT INTO {DATABASE}.{table}_next SELECT * FROM {get_gold_source(table, version)}")

    # check the row counts match
    loaded_rows = int(query(env_config, f"SELECT count() FROM {DATABASE}.{table}_next"))
    if loaded_rows != gold_rows:
        raise RowCountError(f"{DATABASE}.{table}_next has {loaded_rows} rows, gold has {gold_rows}")

    print(f"load_gold: {version}: {loaded_rows} rows loaded into {DATABASE}.{table}_next (gold has {gold_rows})")


## SWAP

# swap the live table and <table>_next
def swap(env: EnvConfig,
         table: str) -> None:
    query(env, f"EXCHANGE TABLES {DATABASE}.{table} AND {DATABASE}.{table}_next")
    rows = query(env, f"SELECT count() FROM {DATABASE}.{table}")
    print(f"load_gold: {DATABASE}.{table} now serves {get_loaded_version(env, table)} ({rows} rows)")


# rule: roll back only to one complete older version
def check_rollback_possible(env: EnvConfig) -> None:
    versions = []
    for table in GOLD_TABLES:
        exists = query(env, f"EXISTS TABLE {DATABASE}.{table}_next")
        if exists != "1":
            raise RollbackError(f"{DATABASE}.{table}_next does not exist")
        version = get_loaded_version(env, f"{table}_next")
        if not version:
            raise RollbackError(f"{DATABASE}.{table}_next is empty")
        versions.append(version)

    if versions[0] != versions[1]:
        raise RollbackError(f"the older tables hold different versions {versions}")


def main() -> int:
    try:
        env = validate_env()
        command, version = read_command_from_cli()

        if command == "all":
            for table in GOLD_TABLES:
                load_next(env, table, version)
            for table in GOLD_TABLES:
                swap(env, table)
        elif command == "rollback":
            check_rollback_possible(env)
            for table in GOLD_TABLES:
                swap(env, table)

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except RowCountError as e:
        print(f"row count check failed: {e}")
        return os.EX_DATAERR

    except RollbackError as e:
        print(f"no rollback possible: {e}")
        return os.EX_DATAERR

    except ClickHouseError as e:
        print(f"error from clickhouse: {e}")
        return os.EX_SOFTWARE

    except Exception as e:
        print(f"error running load_gold: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
