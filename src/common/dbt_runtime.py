"""Prepare secure runtime environments for dbt subprocesses."""

from collections.abc import Mapping

from src.common.snowflake_auth import resolve_snowflake_auth


def build_dbt_environment(
    runtime: Mapping[str, str],
) -> dict[str, str]:
    """Prepare dbt credentials without modifying the parent environment."""

    environment = dict(runtime)

    mode = runtime.get("SNOWFLAKE_AUTH_MODE", "password")

    auth = resolve_snowflake_auth(runtime)

    if mode == "keypair":
        environment["DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"] = auth[
            "private_key_file_pwd"
        ]

        environment["DBT_PROFILES_DIR"] = "/opt/airflow/dbt/ecommerce/config/keypair"

    return environment
