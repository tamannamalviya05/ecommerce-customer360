"""Resolve Snowflake authentication without exposing credentials."""

from collections.abc import Mapping
from pathlib import Path


def resolve_snowflake_auth(
    runtime: Mapping[str, str],
) -> dict[str, str]:
    """Return validated Snowflake authentication arguments."""
    mode = runtime.get("SNOWFLAKE_AUTH_MODE", "password")

    if mode == "password":
        password = runtime.get("SNOWFLAKE_PASSWORD", "")

        if not password.strip():
            raise ValueError("Missing required credential: SNOWFLAKE_PASSWORD.")

        return {"password": password}

    if mode != "keypair":
        raise ValueError("Unsupported Snowflake authentication mode.")

    if runtime.get("SNOWFLAKE_PASSWORD") or runtime.get("DBT_ENV_SECRET_SNOWFLAKE_PASSWORD"):
        raise ValueError("Password credentials are not permitted in keypair mode.")

    key_path = runtime.get("SNOWFLAKE_PRIVATE_KEY_PATH", "")
    passphrase_path = runtime.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE", "")

    if not key_path.strip():
        raise ValueError("Missing SNOWFLAKE_PRIVATE_KEY_PATH.")

    if not passphrase_path.strip():
        raise ValueError("Missing SNOWFLAKE_PRIVATE_KEY_PASSPHRASE_FILE.")

    if not Path(key_path).is_file():
        raise ValueError("Snowflake private key file is missing.")

    if not Path(passphrase_path).is_file():
        raise ValueError("Private key passphrase file is missing.")

    passphrase = Path(passphrase_path).read_text(encoding="utf-8").rstrip("\r\n")

    if not passphrase.strip():
        raise ValueError("Private key passphrase is empty.")

    return {
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": key_path,
        "private_key_file_pwd": passphrase,
    }
