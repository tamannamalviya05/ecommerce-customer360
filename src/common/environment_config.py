"""Centralize environment configuration and deployment safety validation."""

from collections.abc import Mapping
from dataclasses import dataclass

from src.common.snowflake_auth import resolve_snowflake_auth

ENVIRONMENT_DATABASES = {
    "dev": "C360_DEV",
    "test": "C360_TEST",
    "prod": "C360_PROD",
}

DATABASE_ROLES = {database: f"{database}_ROLE" for database in ENVIRONMENT_DATABASES.values()}

SUPPORTED_ENVIRONMENTS = tuple(ENVIRONMENT_DATABASES)

DEFAULT_WAREHOUSE = "ECOMMERCE_WH"

REQUIRED_RUNTIME_VARIABLES = (
    "DBT_TARGET",
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
)


@dataclass(frozen=True)
class EnvironmentConfig:
    """Represent validated, non-secret environment configuration."""

    environment: str
    database: str
    role: str
    warehouse: str


def resolve_environment(
    environment: str,
    confirm_prod: bool = False,
) -> EnvironmentConfig:
    """Resolve environment settings without accessing credentials."""

    if not isinstance(environment, str) or environment not in SUPPORTED_ENVIRONMENTS:
        raise ValueError("Unsupported environment.")

    if not isinstance(confirm_prod, bool):
        raise ValueError("confirm_prod must be a boolean.")

    if environment == "prod" and not confirm_prod:
        raise ValueError("Production execution requires confirm_prod=true.")

    database = ENVIRONMENT_DATABASES[environment]

    return EnvironmentConfig(
        environment=environment,
        database=database,
        role=DATABASE_ROLES[database],
        warehouse=DEFAULT_WAREHOUSE,
    )


def validate_runtime_environment(
    environment: str,
    runtime: Mapping[str, str],
    confirm_prod: bool = False,
) -> EnvironmentConfig:
    """Validate deployment configuration before pipeline execution."""

    config = resolve_environment(
        environment=environment,
        confirm_prod=confirm_prod,
    )

    missing = [name for name in REQUIRED_RUNTIME_VARIABLES if not runtime.get(name, "").strip()]

    if missing:
        raise ValueError("Missing required environment variables: " + ", ".join(missing))

    expected_settings = {
        "DBT_TARGET": config.environment,
        "SNOWFLAKE_DATABASE": config.database,
        "SNOWFLAKE_ROLE": config.role,
        "SNOWFLAKE_WAREHOUSE": config.warehouse,
    }

    for name, expected in expected_settings.items():
        if runtime[name] != expected:
            raise ValueError(f"Runtime configuration mismatch: {name}.")

    mode = runtime.get("SNOWFLAKE_AUTH_MODE", "password")

    resolve_snowflake_auth(runtime)

    if mode == "password":
        password = runtime.get("SNOWFLAKE_PASSWORD", "")
        dbt_password = runtime.get("DBT_ENV_SECRET_SNOWFLAKE_PASSWORD", "")

        if not dbt_password.strip():
            raise ValueError("Missing required credential: DBT_ENV_SECRET_SNOWFLAKE_PASSWORD.")

        if password != dbt_password:
            raise ValueError("Conflicting Snowflake password variables.")

    return config
