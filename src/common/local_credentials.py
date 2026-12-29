"""Explicit opt-in loading of local development credentials."""

import os
from pathlib import Path

from dotenv import dotenv_values, load_dotenv


def load_local_dev_credentials() -> bool:
    """Load local credentials only for explicitly enabled DEV execution."""
    enabled = os.environ.get("ALLOW_LOCAL_DEV_DOTENV", "false")

    if enabled != "true":
        return False

    expected = {
        "DBT_TARGET": "dev",
        "SNOWFLAKE_DATABASE": "C360_DEV",
        "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
    }

    if os.environ.get("DBT_TARGET") != "dev":
        raise ValueError("Local credential loading is permitted only for DEV.")

    for key, value in expected.items():
        if os.environ.get(key, value) != value:
            raise ValueError("Local credential loading requires DEV database and role.")

    project_root = Path(__file__).resolve().parents[2]
    credential_file = project_root / ".env.snowflake"

    if not credential_file.is_file():
        raise ValueError("Local DEV credential file is missing.")

    values = dotenv_values(credential_file)

    for key, value in expected.items():
        if values.get(key) != value:
            raise ValueError(f"Local credential file has invalid DEV configuration: {key}")

    return load_dotenv(
        credential_file,
        override=False,
    )
