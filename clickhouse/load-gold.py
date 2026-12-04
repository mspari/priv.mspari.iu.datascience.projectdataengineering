# goal: load one gold version (YYYY-Qn) into clickhouse
# executed by: python3 (on the host)
import base64
import os
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

TABLES = ["training", "features"]
DATABASE = "machinelearning"

ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
CLICKHOUSE_URL = "http://127.0.0.1:8123/?wait_end_of_query=1"


## ENV & CLI

@dataclass(frozen=True)
class EnvConfig:
    clickhouse_user: str
    clickhouse_password: str


class UsageError(ValueError):
    pass


class ClickHouseException(Exception):
    pass


class CheckFailedException(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    clickhouse_user = ""
    clickhouse_password = ""
    if ENV_FILE.is_file():
        for line in ENV_FILE.read_text().splitlines():
            if line.startswith("CLICKHOUSE_USER="):
                clickhouse_user = line.split("=", 1)[1].strip()
            if line.startswith("CLICKHOUSE_PASSWORD="):
                clickhouse_password = line.split("=", 1)[1].strip()

    if not clickhouse_user:
        raise ValueError("CLICKHOUSE_USER not set in .env file")

    if not clickhouse_password:
        raise ValueError("CLICKHOUSE_PASSWORD not set in .env file")

    return EnvConfig(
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
def query(env: EnvConfig,
          sql: str) -> str:
    # the password goes into a header, never into the url
    login = base64.b64encode(f"{env.clickhouse_user}:{env.clickhouse_password}".encode()).decode()
    request = urllib.request.Request(
        CLICKHOUSE_URL,
        data=sql.encode(),
        method="POST",
        headers={"Authorization": f"Basic {login}"})
    try:
        with urllib.request.urlopen(request, timeout=1800) as response:
            return response.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise ClickHouseException(e.read().decode().strip())


# the gold files of one table version, read through the named collection gold_s3 (no key in the query)
def gold(table: str,
         version: str) -> str:
    return f"s3(gold_s3, filename='{table}/year_quarter={version}/*.parquet')"


# the version a table holds ("" when it is empty)
def version_of(env: EnvConfig,
               table: str) -> str:
    return query(env, f"SELECT any(gold_version) FROM {DATABASE}.{table}")


## LOAD

# load one gold version into machinelearning.<table>_next (next to the live table), then compare the row counts
def load_next(env: EnvConfig,
              table: str,
              version: str) -> None:
    # read gold first: a missing version fails here, before anything is changed
    gold_rows = int(query(env, f"SELECT count() FROM {gold(table, version)}"))

    # <table>_next has the same columns as the live table (created on the first load)
    query(env, f"CREATE TABLE IF NOT EXISTS {DATABASE}.{table}_next AS {DATABASE}.{table}")
    query(env, f"TRUNCATE TABLE {DATABASE}.{table}_next")
    # clickhouse reads the parquet columns by name with the types of the table, year_quarter is left out
    query(env, f"INSERT INTO {DATABASE}.{table}_next SELECT * FROM {gold(table, version)}")

    loaded_rows = int(query(env, f"SELECT count() FROM {DATABASE}.{table}_next"))
    if loaded_rows != gold_rows:
        raise CheckFailedException(f"{DATABASE}.{table}_next has {loaded_rows} rows, gold has {gold_rows}")

    print(f"load_gold: {version}: {loaded_rows} rows loaded into {DATABASE}.{table}_next (gold has {gold_rows})")


## SWAP

# swap the live table and <table>_next: the new version goes live, the old one stays in <table>_next
def swap(env: EnvConfig,
         table: str) -> None:
    query(env, f"EXCHANGE TABLES {DATABASE}.{table} AND {DATABASE}.{table}_next")
    rows = query(env, f"SELECT count() FROM {DATABASE}.{table}")
    print(f"load_gold: {DATABASE}.{table} now serves {version_of(env, table)} ({rows} rows)")


# rule: roll back only to one complete older version (both <table>_next filled, with the same version)
def check_rollback_possible(env: EnvConfig) -> None:
    versions = []
    for table in TABLES:
        exists = query(env, f"EXISTS TABLE {DATABASE}.{table}_next")
        if exists != "1":
            raise CheckFailedException(f"nothing to roll back to: {DATABASE}.{table}_next does not exist")
        version = version_of(env, f"{table}_next")
        if not version:
            raise CheckFailedException(f"nothing to roll back to: {DATABASE}.{table}_next is empty")
        versions.append(version)

    if versions[0] != versions[1]:
        raise CheckFailedException(f"the older tables hold different versions {versions}, no rollback")


def main() -> int:
    try:
        env = validate_env()
        command, version = read_command_from_cli()

        if command == "all":
            # load and check both tables first, swap only when both passed
            for table in TABLES:
                load_next(env, table, version)
            for table in TABLES:
                swap(env, table)
        else:
            check_rollback_possible(env)
            for table in TABLES:
                swap(env, table)

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except CheckFailedException as e:
        print(f"check failed: {e}")
        return os.EX_DATAERR

    except ValueError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except ClickHouseException as e:
        print(f"error from clickhouse: {e}")
        return os.EX_SOFTWARE

    except Exception as e:
        print(f"error running load_gold: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
