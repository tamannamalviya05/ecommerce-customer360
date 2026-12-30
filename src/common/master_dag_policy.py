"""Control Master DAG scheduling and live execution safely."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timezone

SCHEDULE_ENABLED_VAR = "MASTER_DAG_SCHEDULE_ENABLED"
CRON_VAR = "MASTER_DAG_CRON"
LIVE_EXECUTION_VAR = "MASTER_DAG_ALLOW_LIVE_EXECUTION"


@dataclass(frozen=True)
class MasterDagPolicy:
    """Represent validated Master DAG execution settings."""

    schedule_enabled: bool
    schedule: str | None
    allow_live_execution: bool


def _read_boolean(
    runtime: Mapping[str, str],
    variable: str,
) -> bool:
    """Read an explicit boolean value with a safe default."""
    value = runtime.get(variable, "false")

    if value == "true":
        return True

    if value == "false":
        return False

    raise ValueError(f"{variable} must be 'true' or 'false'.")


def resolve_master_dag_policy(
    runtime: Mapping[str, str],
) -> MasterDagPolicy:
    """Resolve scheduling settings without accessing external services."""
    schedule_enabled = _read_boolean(runtime, SCHEDULE_ENABLED_VAR)
    allow_live_execution = _read_boolean(runtime, LIVE_EXECUTION_VAR)

    cron = runtime.get(CRON_VAR, "").strip()

    if schedule_enabled:
        if not allow_live_execution:
            raise ValueError("Master DAG scheduling requires live execution authorization.")

        if not cron:
            raise ValueError("MASTER_DAG_CRON is required when scheduling is enabled.")

        if len(cron.split()) != 5:
            raise ValueError("MASTER_DAG_CRON must contain five cron fields.")

    return MasterDagPolicy(
        schedule_enabled=schedule_enabled,
        schedule=cron if schedule_enabled else None,
        allow_live_execution=allow_live_execution,
    )


def require_live_execution(
    runtime: Mapping[str, str],
) -> None:
    """Reject unauthorized Master DAG execution."""
    policy = resolve_master_dag_policy(runtime)

    if not policy.allow_live_execution:
        raise ValueError("Master DAG live execution is disabled.")


def resolve_vendor_feed_config(
    *,
    policy: MasterDagPolicy,
    run_type: str,
    validation_mode: bool,
    vendor_feed_date: str,
    data_interval_start: datetime | None = None,
) -> tuple[bool, str]:
    """Resolve deterministic vendor feed settings for Master DAG runs."""
    if not policy.allow_live_execution:
        raise ValueError("Master DAG live execution is disabled.")

    if not isinstance(validation_mode, bool):
        raise ValueError("validation_mode must be a boolean.")

    if not isinstance(vendor_feed_date, str):
        raise ValueError("vendor_feed_date must be a string.")

    vendor_feed_date = vendor_feed_date.strip()

    if run_type == "scheduled":
        if not policy.schedule_enabled:
            raise ValueError("Scheduled Master DAG execution is disabled.")

        if not isinstance(data_interval_start, datetime):
            raise ValueError("Scheduled execution requires a data interval start.")

        if data_interval_start.tzinfo is None or data_interval_start.utcoffset() is None:
            raise ValueError("Data interval start must be timezone-aware.")

        resolved_date = data_interval_start.astimezone(timezone.utc).date().isoformat()

        if vendor_feed_date and vendor_feed_date != resolved_date:
            raise ValueError("Scheduled vendor feed date conflicts with data interval.")

        return False, resolved_date

    if run_type != "manual":
        raise ValueError(f"Unsupported Master DAG run type: {run_type}")

    if not validation_mode:
        if not vendor_feed_date:
            raise ValueError("vendor_feed_date is required for live ingestion.")

        try:
            parsed_date = date.fromisoformat(vendor_feed_date)
        except ValueError as exc:
            raise ValueError("vendor_feed_date must use YYYY-MM-DD.") from exc

        if parsed_date.isoformat() != vendor_feed_date:
            raise ValueError("vendor_feed_date must use YYYY-MM-DD.")

    return validation_mode, vendor_feed_date
