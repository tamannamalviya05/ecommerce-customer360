"""Perform controlled, one-time Bronze reconciliation in DEV."""

import argparse
import os
from uuid import uuid4

import snowflake.connector

from src.common.snowflake_auth import resolve_snowflake_auth
from src.ingestion.snowflake_bronze_loader import (
    TABLES,
    get_key_expression,
    validate_file,
)

DATABASE = "C360_DEV"
ROLE = "C360_DEV_ROLE"

EXPECTED_COUNTS = {
    "payments": 5000,
    "clickstream": 20000,
    "vendor_catalog": 10000,
}

BACKUP_SUFFIX = "_BACKUP_20261125"


def reconcile_bronze(confirm=False):
    """Validate and replace corrected Bronze data atomically."""

    database = os.environ["SNOWFLAKE_DATABASE"].strip().upper()
    role = os.environ["SNOWFLAKE_ROLE"].strip().upper()

    if database != DATABASE or role != ROLE:
        raise PermissionError("Reconciliation is restricted to C360_DEV and C360_DEV_ROLE.")

    connection = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        **resolve_snowflake_auth(os.environ),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        role=role,
        database=database,
        schema="BRONZE",
    )

    run_id = uuid4().hex
    prepared = []

    try:
        with connection.cursor() as cursor:
            cursor.execute("USE SECONDARY ROLES NONE")

            cursor.execute("SELECT CURRENT_ROLE(), CURRENT_DATABASE()")

            if cursor.fetchone() != (ROLE, DATABASE):
                raise PermissionError("Unexpected Snowflake session configuration.")

            for source, expected_count in EXPECTED_COUNTS.items():
                path, table = TABLES[source]
                path = path.resolve()

                target = f"{DATABASE}.BRONZE.{table}"
                backup = f"{target}{BACKUP_SUFFIX}"

                staging = f"{DATABASE}.BRONZE.RECON_{table}_{run_id}"

                stage = f"@{DATABASE}.BRONZE.BRONZE_UPLOAD_STAGE/reconciliation/{run_id}/{source}/"

                local_count = validate_file(path)

                if local_count != expected_count:
                    raise ValueError(f"{source}: unexpected local count {local_count}")

                cursor.execute(f"SELECT COUNT(*) FROM {backup}")

                backup_count = cursor.fetchone()[0]

                if backup_count != expected_count:
                    raise RuntimeError(f"{source}: backup count mismatch")

                cursor.execute(f"SELECT COUNT(*) FROM {target}")

                if cursor.fetchone()[0] != backup_count:
                    raise RuntimeError(f"{source}: target count changed since backup")

                cursor.execute(f"CREATE TEMPORARY TABLE {staging} LIKE {target}")

                cursor.execute(
                    f"PUT 'file://{path.as_posix()}' {stage} AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
                )

                cursor.execute(
                    f"""
                    COPY INTO {staging} (
                        RAW_PAYLOAD,
                        _INGESTED_AT,
                        _SOURCE_SYSTEM,
                        _BATCH_ID
                    )
                    FROM (
                        SELECT
                            $1:raw_payload,
                            TRY_TO_TIMESTAMP_TZ(
                                $1:_ingested_at::STRING
                            ),
                            $1:_source_system::STRING,
                            $1:_batch_id::STRING
                        FROM {stage}
                    )
                    FILES = ('{path.name}.gz')
                    FILE_FORMAT = (
                        FORMAT_NAME =
                        '{DATABASE}.BRONZE.BRONZE_JSONL_FORMAT'
                    )
                    ON_ERROR = ABORT_STATEMENT
                    """
                )

                key = get_key_expression(source, "s")

                cursor.execute(
                    f"""
                    SELECT
                        COUNT(*),
                        COUNT(DISTINCT {key}),
                        COUNT_IF(
                            {key} IS NULL
                            OR RAW_PAYLOAD IS NULL
                            OR _INGESTED_AT IS NULL
                            OR _SOURCE_SYSTEM IS NULL
                            OR _BATCH_ID IS NULL
                        )
                    FROM {staging} s
                    """
                )

                total, unique_keys, invalid = cursor.fetchone()

                if total != expected_count or unique_keys != expected_count or invalid != 0:
                    raise RuntimeError(f"{source}: staging validation failed")

                if source == "vendor_catalog":
                    cursor.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM {staging}
                        WHERE RAW_PAYLOAD:product_id IS NULL
                           OR TRIM(
                               RAW_PAYLOAD:product_id::STRING
                           ) = ''
                        """
                    )

                    if cursor.fetchone()[0] != 0:
                        raise RuntimeError("Missing vendor product IDs")

                prepared.append((source, target, staging, expected_count))

                print(f"\nSource: {source}")
                print(f"Local records: {local_count}")
                print(f"Backup records: {backup_count}")
                print(f"Staged records: {total}")
                print(f"Unique keys: {unique_keys}")
                print(f"Invalid metadata: {invalid}")
                print("Validation: PASSED")

            if not confirm:
                print("\nDRY RUN: All validations passed.")
                print("No target records modified.")
                return

            try:
                cursor.execute("BEGIN")

                for source, target, staging, expected in prepared:
                    cursor.execute(f"DELETE FROM {target}")

                    cursor.execute(
                        f"""
                        INSERT INTO {target} (
                            RAW_PAYLOAD,
                            _INGESTED_AT,
                            _SOURCE_SYSTEM,
                            _BATCH_ID
                        )
                        SELECT
                            RAW_PAYLOAD,
                            _INGESTED_AT,
                            _SOURCE_SYSTEM,
                            _BATCH_ID
                        FROM {staging}
                        """
                    )

                    cursor.execute(f"SELECT COUNT(*) FROM {target}")

                    actual = cursor.fetchone()[0]

                    if actual != expected:
                        raise RuntimeError(f"{source}: replacement count {actual} != {expected}")

                    print(f"{source}: {actual} records replaced")

                connection.commit()
                print("\nRECONCILIATION COMMITTED SUCCESSFULLY")

            except Exception:
                connection.rollback()
                print("\nRECONCILIATION ROLLED BACK")
                raise

    finally:
        connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Execute DEV Bronze replacement",
    )

    args = parser.parse_args()

    reconcile_bronze(confirm=args.confirm)
