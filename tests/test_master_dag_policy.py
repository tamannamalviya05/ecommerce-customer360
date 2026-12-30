"""Regression tests for controlled Master DAG automation."""

from datetime import datetime, timedelta, timezone

import pytest

from src.common.master_dag_policy import (
    require_live_execution,
    resolve_master_dag_policy,
    resolve_vendor_feed_config,
)


@pytest.fixture
def manual_policy():
    """Return an authorized manual execution policy."""
    return resolve_master_dag_policy(
        {
            "MASTER_DAG_ALLOW_LIVE_EXECUTION": "true",
        }
    )


@pytest.fixture
def scheduled_policy():
    """Return a synthetic authorized scheduling policy."""
    return resolve_master_dag_policy(
        {
            "MASTER_DAG_ALLOW_LIVE_EXECUTION": "true",
            "MASTER_DAG_SCHEDULE_ENABLED": "true",
            "MASTER_DAG_CRON": "0 2 * * *",
        }
    )


@pytest.fixture
def interval_start():
    """Return a deterministic timezone-aware interval."""
    return datetime(2026, 12, 29, 2, tzinfo=timezone.utc)


def test_default_policy_is_disabled():
    policy = resolve_master_dag_policy({})

    assert policy.schedule_enabled is False
    assert policy.schedule is None
    assert policy.allow_live_execution is False


def test_default_live_execution_is_blocked():
    with pytest.raises(ValueError, match="disabled"):
        require_live_execution({})


def test_authorized_manual_execution(manual_policy):
    assert manual_policy.allow_live_execution is True
    assert manual_policy.schedule_enabled is False
    assert manual_policy.schedule is None

    require_live_execution(
        {
            "MASTER_DAG_ALLOW_LIVE_EXECUTION": "true",
        }
    )


def test_authorized_scheduling(scheduled_policy):
    assert scheduled_policy.schedule_enabled is True
    assert scheduled_policy.allow_live_execution is True
    assert scheduled_policy.schedule == "0 2 * * *"


def test_schedule_requires_live_authorization():
    with pytest.raises(ValueError, match="authorization"):
        resolve_master_dag_policy(
            {
                "MASTER_DAG_SCHEDULE_ENABLED": "true",
                "MASTER_DAG_ALLOW_LIVE_EXECUTION": "false",
                "MASTER_DAG_CRON": "0 2 * * *",
            }
        )


@pytest.mark.parametrize(
    "variable",
    [
        "MASTER_DAG_SCHEDULE_ENABLED",
        "MASTER_DAG_ALLOW_LIVE_EXECUTION",
    ],
)
@pytest.mark.parametrize(
    "value",
    ["TRUE", "yes", "1", "", "invalid"],
)
def test_invalid_boolean_configuration(variable, value):
    with pytest.raises(ValueError, match=variable):
        resolve_master_dag_policy({variable: value})


@pytest.mark.parametrize(
    "cron",
    ["", "   ", "0 2 * *", "0 2 * * * *"],
)
def test_missing_or_invalid_cron_field_count(cron):
    with pytest.raises(ValueError, match="MASTER_DAG_CRON"):
        resolve_master_dag_policy(
            {
                "MASTER_DAG_SCHEDULE_ENABLED": "true",
                "MASTER_DAG_ALLOW_LIVE_EXECUTION": "true",
                "MASTER_DAG_CRON": cron,
            }
        )


def test_disabled_schedule_ignores_cron():
    policy = resolve_master_dag_policy(
        {
            "MASTER_DAG_SCHEDULE_ENABLED": "false",
            "MASTER_DAG_CRON": "0 2 * * *",
        }
    )

    assert policy.schedule is None


def test_manual_validation_mode(manual_policy):
    result = resolve_vendor_feed_config(
        policy=manual_policy,
        run_type="manual",
        validation_mode=True,
        vendor_feed_date="",
    )

    assert result == (True, "")


def test_manual_fresh_ingestion(manual_policy):
    result = resolve_vendor_feed_config(
        policy=manual_policy,
        run_type="manual",
        validation_mode=False,
        vendor_feed_date="2026-12-29",
    )

    assert result == (False, "2026-12-29")


def test_manual_feed_date_whitespace(manual_policy):
    result = resolve_vendor_feed_config(
        policy=manual_policy,
        run_type="manual",
        validation_mode=False,
        vendor_feed_date=" 2026-12-29 ",
    )

    assert result == (False, "2026-12-29")


@pytest.mark.parametrize(
    "feed_date",
    ["", "invalid", "2026-02-30", "20261229"],
)
def test_invalid_manual_feed_date(manual_policy, feed_date):
    with pytest.raises(ValueError, match="vendor_feed_date"):
        resolve_vendor_feed_config(
            policy=manual_policy,
            run_type="manual",
            validation_mode=False,
            vendor_feed_date=feed_date,
        )


def test_scheduled_fresh_ingestion(
    scheduled_policy,
    interval_start,
):
    result = resolve_vendor_feed_config(
        policy=scheduled_policy,
        run_type="scheduled",
        validation_mode=True,
        vendor_feed_date="",
        data_interval_start=interval_start,
    )

    assert result == (False, "2026-12-29")


def test_scheduled_matching_feed_date(
    scheduled_policy,
    interval_start,
):
    result = resolve_vendor_feed_config(
        policy=scheduled_policy,
        run_type="scheduled",
        validation_mode=True,
        vendor_feed_date="2026-12-29",
        data_interval_start=interval_start,
    )

    assert result == (False, "2026-12-29")


def test_scheduled_conflicting_feed_date(
    scheduled_policy,
    interval_start,
):
    with pytest.raises(ValueError, match="conflicts"):
        resolve_vendor_feed_config(
            policy=scheduled_policy,
            run_type="scheduled",
            validation_mode=True,
            vendor_feed_date="2026-12-28",
            data_interval_start=interval_start,
        )


def test_scheduled_execution_requires_enabled_schedule(
    manual_policy,
    interval_start,
):
    with pytest.raises(ValueError, match="disabled"):
        resolve_vendor_feed_config(
            policy=manual_policy,
            run_type="scheduled",
            validation_mode=True,
            vendor_feed_date="",
            data_interval_start=interval_start,
        )


@pytest.mark.parametrize(
    "run_type",
    ["manual", "scheduled"],
)
def test_unauthorized_feed_resolution(run_type):
    policy = resolve_master_dag_policy({})

    with pytest.raises(ValueError, match="disabled"):
        resolve_vendor_feed_config(
            policy=policy,
            run_type=run_type,
            validation_mode=True,
            vendor_feed_date="",
        )


@pytest.mark.parametrize(
    "interval",
    [None, datetime(2026, 12, 29, 2)],
)
def test_scheduled_interval_must_be_timezone_aware(
    scheduled_policy,
    interval,
):
    with pytest.raises(ValueError):
        resolve_vendor_feed_config(
            policy=scheduled_policy,
            run_type="scheduled",
            validation_mode=True,
            vendor_feed_date="",
            data_interval_start=interval,
        )


def test_scheduled_feed_uses_utc_date(scheduled_policy):
    interval = datetime(
        2026,
        12,
        29,
        2,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )

    result = resolve_vendor_feed_config(
        policy=scheduled_policy,
        run_type="scheduled",
        validation_mode=True,
        vendor_feed_date="",
        data_interval_start=interval,
    )

    assert result == (False, "2026-12-28")


@pytest.mark.parametrize(
    "run_type",
    ["backfill", "dataset_triggered", "", None],
)
def test_unsupported_run_types(manual_policy, run_type):
    with pytest.raises(ValueError, match="Unsupported"):
        resolve_vendor_feed_config(
            policy=manual_policy,
            run_type=run_type,
            validation_mode=True,
            vendor_feed_date="",
        )


@pytest.mark.parametrize(
    "validation_mode",
    ["true", 1, None],
)
def test_invalid_validation_mode(
    manual_policy,
    validation_mode,
):
    with pytest.raises(ValueError, match="validation_mode"):
        resolve_vendor_feed_config(
            policy=manual_policy,
            run_type="manual",
            validation_mode=validation_mode,
            vendor_feed_date="",
        )


@pytest.mark.parametrize(
    "feed_date",
    [None, 20261229, []],
)
def test_invalid_vendor_feed_date_type(
    manual_policy,
    feed_date,
):
    with pytest.raises(ValueError, match="vendor_feed_date"):
        resolve_vendor_feed_config(
            policy=manual_policy,
            run_type="manual",
            validation_mode=True,
            vendor_feed_date=feed_date,
        )


def test_scheduled_resolution_is_deterministic(
    scheduled_policy,
    interval_start,
):
    arguments = {
        "policy": scheduled_policy,
        "run_type": "scheduled",
        "validation_mode": True,
        "vendor_feed_date": "",
        "data_interval_start": interval_start,
    }

    first = resolve_vendor_feed_config(**arguments)
    second = resolve_vendor_feed_config(**arguments)

    assert first == second == (False, "2026-12-29")
