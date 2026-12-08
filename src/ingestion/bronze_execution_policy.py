"""Define environment and execution safety policies for Bronze ingestion."""

ENVIRONMENT_DATABASES = {
    "dev": "C360_DEV",
    "test": "C360_TEST",
    "prod": "C360_PROD",
}

DATABASE_ROLES = {
    "C360_DEV": "C360_DEV_ROLE",
    "C360_TEST": "C360_TEST_ROLE",
    "C360_PROD": "C360_PROD_ROLE",
}


def validate_execution(
    environment: str,
    confirm_prod: bool = False,
    validation_mode: bool = False,
) -> str:
    """Validate execution settings and return the target database."""

    if environment not in ENVIRONMENT_DATABASES:
        raise ValueError(f"Unsupported environment: {environment}")

    if not isinstance(confirm_prod, bool):
        raise ValueError("confirm_prod must be a boolean.")

    if not isinstance(validation_mode, bool):
        raise ValueError("validation_mode must be a boolean.")

    if validation_mode and environment != "dev":
        raise ValueError("Validation mode is restricted to the dev environment.")

    if environment == "prod" and not confirm_prod:
        raise ValueError("Production execution requires confirm_prod=true.")

    return ENVIRONMENT_DATABASES[environment]


def should_ingest(validation_mode: bool) -> bool:
    """Determine whether external ingestion should execute."""

    if not isinstance(validation_mode, bool):
        raise ValueError("validation_mode must be a boolean.")

    return not validation_mode


def resolve_loader_settings(
    database: str,
    validation_mode: bool = False,
) -> tuple[str, bool]:
    """Return the Snowflake role and dry-run setting."""

    if database not in DATABASE_ROLES:
        raise ValueError(f"Unsupported database: {database}")

    if not isinstance(validation_mode, bool):
        raise ValueError("validation_mode must be a boolean.")

    if validation_mode and database != "C360_DEV":
        raise ValueError("Validation mode is restricted to C360_DEV.")

    return DATABASE_ROLES[database], validation_mode
