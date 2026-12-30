"""Offline regression tests for Master DAG orchestration."""

import ast
from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml
from jinja2.nativetypes import NativeEnvironment

from src.common.environment_config import validate_runtime_environment
from src.common.master_dag_policy import (
    require_live_execution,
    resolve_master_dag_policy,
    resolve_vendor_feed_config,
)

ROOT = Path(__file__).resolve().parents[1]

MASTER_PATH = ROOT / "airflow/dags/ecommerce_master_pipeline.py"

CHILDREN = {
    "bronze_ingestion": "trigger_bronze",
    "staging_quarantine": "trigger_staging",
    "silver_transformation": "trigger_silver",
    "gold_transformation": "trigger_gold",
}

CHAIN = [
    "start",
    "configuration",
    "trigger_bronze",
    "trigger_staging",
    "trigger_silver",
    "trigger_gold",
    "success",
]


class AirflowFailException(Exception):
    """Offline substitute for the Airflow exception."""


def options(node):
    """Return keyword arguments from an AST call."""
    return {keyword.arg: keyword.value for keyword in node.keywords}


@pytest.fixture
def tree():
    return ast.parse(MASTER_PATH.read_text(encoding="utf-8"))


@pytest.fixture
def dag_options(tree):
    node = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "dag"
    )

    return options(node)


@pytest.fixture
def operators(tree):
    result = {}

    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "GuardedTriggerDagRunOperator"
        ):
            values = options(node)

            child = ast.literal_eval(values["trigger_dag_id"])

            assert child not in result

            result[child] = values

    return result


def test_safe_master_dag_defaults(dag_options):
    assert ast.unparse(dag_options["schedule"]) == "resolve_master_schedule()"

    expected = {
        "catchup": False,
        "is_paused_upon_creation": True,
        "max_active_runs": 1,
        "max_active_tasks": 4,
        "render_template_as_native_obj": True,
    }

    for key, value in expected.items():
        assert ast.literal_eval(dag_options[key]) == value

    assert ast.unparse(dag_options["dagrun_timeout"]) == "timedelta(hours=14)"


def test_all_child_operators_are_guarded(tree, operators):
    assert set(operators) == set(CHILDREN)

    assert not any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "TriggerDagRunOperator"
        for node in ast.walk(tree)
    )


@pytest.mark.parametrize("child", list(CHILDREN))
def test_child_trigger_safeguards(operators, child):
    values = operators[child]

    expected = {
        "retries": 0,
        "reset_dag_run": False,
        "wait_for_completion": True,
        "deferrable": False,
        "poke_interval": 30,
        "allowed_states": ["success"],
        "failed_states": ["failed"],
    }

    for key, value in expected.items():
        assert ast.literal_eval(values[key]) == value


@pytest.mark.parametrize(
    ("child", "timeout"),
    [
        ("bronze_ingestion", "timedelta(hours=3)"),
        ("staging_quarantine", "timedelta(hours=3)"),
        (
            "silver_transformation",
            "timedelta(hours=4, minutes=30)",
        ),
        ("gold_transformation", "timedelta(hours=2)"),
    ],
)
def test_child_timeout_configuration(
    operators,
    child,
    timeout,
):
    assert ast.unparse(operators[child]["execution_timeout"]) == timeout


def test_deterministic_child_run_ids(operators):
    environment = NativeEnvironment()

    rendered_ids = []

    for values in operators.values():
        template = ast.literal_eval(values["trigger_run_id"])

        first = environment.from_string(template).render(run_id="synthetic-run-001")

        second = environment.from_string(template).render(run_id="synthetic-run-001")

        assert first == second
        assert first.startswith("master__synthetic-run-001__")

        rendered_ids.append(first)

    assert len(set(rendered_ids)) == 4


def flatten_chain(node):
    """Flatten an explicit Airflow dependency chain."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
        return flatten_chain(node.left) + flatten_chain(node.right)

    return [ast.unparse(node)]


def test_sequential_dependency_chain(tree):
    chains = [
        flatten_chain(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.BinOp)
        and isinstance(node.value.op, ast.RShift)
    ]

    assert CHAIN in chains


def test_failure_callback_wiring(dag_options):
    assert ast.unparse(dag_options["on_failure_callback"]) == "report_master_dag_failure"

    defaults = dag_options["default_args"]

    values = {
        ast.literal_eval(key): value
        for key, value in zip(
            defaults.keys,
            defaults.values,
        )
    }

    assert ast.literal_eval(values["retries"]) == 0

    assert ast.unparse(values["on_failure_callback"]) == "report_master_task_failure"


@pytest.fixture
def harness(tree, tmp_path, monkeypatch):
    """Load selected application definitions without Airflow."""
    runtime = {
        "DBT_TARGET": "dev",
        "SNOWFLAKE_ACCOUNT": "synthetic_account",
        "SNOWFLAKE_USER": "synthetic_user",
        "SNOWFLAKE_DATABASE": "C360_DEV",
        "SNOWFLAKE_ROLE": "C360_DEV_ROLE",
        "SNOWFLAKE_WAREHOUSE": "ECOMMERCE_WH",
        "SNOWFLAKE_AUTH_MODE": "password",
        "SNOWFLAKE_PASSWORD": "synthetic-test-value",
        "DBT_ENV_SECRET_SNOWFLAKE_PASSWORD": "synthetic-test-value",
        "MASTER_DAG_ALLOW_LIVE_EXECUTION": "true",
        "MASTER_DAG_SCHEDULE_ENABLED": "false",
        "MASTER_DAG_CRON": "",
    }

    connection = Mock(side_effect=AssertionError("Unexpected Snowflake connection"))

    monkeypatch.setattr(
        "snowflake.connector.connect",
        connection,
    )

    parent = Mock(return_value="success")
    logger = Mock()

    class TriggerDagRunOperator:
        """Offline parent operator substitute."""

        def execute(self, context):
            return parent(self.trigger_dag_id, self.conf)

    cron = Mock()

    cron.is_valid.side_effect = lambda value: value == "0 2 * * *"

    names = {
        "resolve_master_schedule",
        "validate_pipeline_config",
        "report_master_task_failure",
        "report_master_dag_failure",
    }

    definitions = []

    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in names:
            copied = deepcopy(node)
            copied.decorator_list = []
            definitions.append(copied)

        elif isinstance(node, ast.ClassDef) and node.name == "GuardedTriggerDagRunOperator":
            definitions.append(deepcopy(node))

    assert len(definitions) == 5

    module = ast.Module(
        body=definitions,
        type_ignores=[],
    )

    ast.fix_missing_locations(module)

    namespace = {
        "os": SimpleNamespace(environ=runtime),
        "date": date,
        "PROJECT_DIR": tmp_path,
        "LOGGER": logger,
        "croniter": cron,
        "AirflowFailException": AirflowFailException,
        "TriggerDagRunOperator": TriggerDagRunOperator,
        "require_live_execution": require_live_execution,
        "resolve_master_dag_policy": resolve_master_dag_policy,
        "resolve_vendor_feed_config": resolve_vendor_feed_config,
        "validate_runtime_environment": validate_runtime_environment,
    }

    exec(
        compile(module, "<offline-master-dag>", "exec"),
        namespace,
    )

    yield SimpleNamespace(
        runtime=runtime,
        parent=parent,
        logger=logger,
        cron=cron,
        namespace=namespace,
        project=tmp_path,
    )

    connection.assert_not_called()


def context_for(
    run_type="manual",
    validation_mode=True,
    vendor_feed_date="",
    environment="dev",
):
    """Build a synthetic Airflow execution context."""
    return {
        "params": {
            "environment": environment,
            "validation_mode": validation_mode,
            "vendor_feed_date": vendor_feed_date,
        },
        "dag_run": SimpleNamespace(
            dag_id="ecommerce_master_pipeline",
            run_id="synthetic-run-001",
            run_type=run_type,
            state="running",
        ),
        "data_interval_start": datetime(
            2026,
            12,
            29,
            2,
            tzinfo=timezone.utc,
        ),
    }


def enable_synthetic_schedule(harness):
    harness.runtime.update(
        {
            "MASTER_DAG_SCHEDULE_ENABLED": "true",
            "MASTER_DAG_CRON": "0 2 * * *",
        }
    )


def test_schedule_resolver_disabled(harness):
    resolve = harness.namespace["resolve_master_schedule"]

    assert resolve() is None

    harness.cron.is_valid.assert_not_called()


def test_schedule_resolver_validates_cron(harness):
    enable_synthetic_schedule(harness)

    resolve = harness.namespace["resolve_master_schedule"]

    assert resolve() == "0 2 * * *"

    harness.cron.is_valid.assert_called_once_with("0 2 * * *")


def test_schedule_resolver_rejects_invalid_cron(harness):
    enable_synthetic_schedule(harness)

    harness.runtime["MASTER_DAG_CRON"] = "99 99 * * *"

    resolve = harness.namespace["resolve_master_schedule"]

    with pytest.raises(ValueError, match="invalid cron"):
        resolve()


def test_manual_configuration_validation(harness):
    validator = harness.namespace["validate_pipeline_config"]

    assert validator(**context_for()) == {
        "environment": "dev",
        "validation_mode": True,
        "vendor_feed_date": "",
    }


def test_unauthorized_configuration_blocked(harness):
    harness.runtime["MASTER_DAG_ALLOW_LIVE_EXECUTION"] = "false"

    validator = harness.namespace["validate_pipeline_config"]

    with pytest.raises(
        AirflowFailException,
        match="disabled",
    ):
        validator(**context_for())

    harness.parent.assert_not_called()


@pytest.mark.parametrize(
    "environment",
    ["test", "prod"],
)
def test_non_dev_requests_blocked(
    harness,
    environment,
):
    validator = harness.namespace["validate_pipeline_config"]

    with pytest.raises(AirflowFailException):
        validator(**context_for(environment=environment))

    harness.parent.assert_not_called()


def test_scheduled_vendor_feed_resolution(harness):
    enable_synthetic_schedule(harness)

    feed = harness.project / "data/vendor/feeds/vendor_catalog_2026-12-29.json"

    feed.parent.mkdir(parents=True)
    feed.write_text("[]", encoding="utf-8")

    validator = harness.namespace["validate_pipeline_config"]

    assert validator(**context_for(run_type="scheduled")) == {
        "environment": "dev",
        "validation_mode": False,
        "vendor_feed_date": "2026-12-29",
    }


def test_missing_scheduled_feed_blocks_execution(harness):
    enable_synthetic_schedule(harness)

    validator = harness.namespace["validate_pipeline_config"]

    with pytest.raises(
        AirflowFailException,
        match="Vendor feed not found",
    ):
        validator(**context_for(run_type="scheduled"))

    harness.parent.assert_not_called()


def build_operator(harness, operators, child):
    """Construct a guarded operator using native XCom rendering."""
    context = context_for()

    config = {
        "environment": "dev",
        "validation_mode": True,
        "vendor_feed_date": "",
    }

    context["ti"] = SimpleNamespace(xcom_pull=Mock(return_value=config))

    operator = harness.namespace["GuardedTriggerDagRunOperator"]()

    operator.trigger_dag_id = child

    templates = ast.literal_eval(operators[child]["conf"])

    environment = NativeEnvironment()

    operator.conf = {
        key: (
            environment.from_string(value).render(ti=context["ti"])
            if isinstance(value, str)
            else value
        )
        for key, value in templates.items()
    }

    return operator, context


@pytest.mark.parametrize("child", list(CHILDREN))
def test_authorized_guarded_child(
    harness,
    operators,
    child,
):
    operator, context = build_operator(
        harness,
        operators,
        child,
    )

    assert operator.conf["environment"] == "dev"

    assert operator.execute(context) == "success"

    harness.parent.assert_called_once_with(
        child,
        operator.conf,
    )


@pytest.mark.parametrize("child", list(CHILDREN))
def test_revoked_authorization_blocks_child(
    harness,
    operators,
    child,
):
    operator, context = build_operator(
        harness,
        operators,
        child,
    )

    harness.runtime["MASTER_DAG_ALLOW_LIVE_EXECUTION"] = "false"

    with pytest.raises(
        AirflowFailException,
        match="disabled",
    ):
        operator.execute(context)

    harness.parent.assert_not_called()


@pytest.mark.parametrize("child", list(CHILDREN))
def test_runtime_environment_mismatch_blocks_child(
    harness,
    operators,
    child,
):
    operator, context = build_operator(
        harness,
        operators,
        child,
    )

    harness.runtime["SNOWFLAKE_DATABASE"] = "C360_PROD"

    with pytest.raises(
        AirflowFailException,
        match="Runtime configuration mismatch",
    ):
        operator.execute(context)

    harness.parent.assert_not_called()


@pytest.mark.parametrize("child", list(CHILDREN))
def test_tampered_child_environment_blocked(
    harness,
    operators,
    child,
):
    operator, context = build_operator(
        harness,
        operators,
        child,
    )

    operator.conf["environment"] = "prod"

    with pytest.raises(AirflowFailException):
        operator.execute(context)

    harness.parent.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("validation_mode", False),
        ("validation_mode", "true"),
        ("vendor_feed_date", "2026-12-29"),
        ("confirm_prod", True),
    ],
)
def test_tampered_bronze_settings_blocked(
    harness,
    operators,
    field,
    value,
):
    operator, context = build_operator(
        harness,
        operators,
        "bronze_ingestion",
    )

    operator.conf[field] = value

    with pytest.raises(AirflowFailException):
        operator.execute(context)

    harness.parent.assert_not_called()


def test_missing_validated_configuration_blocked(
    harness,
    operators,
):
    operator, context = build_operator(
        harness,
        operators,
        "bronze_ingestion",
    )

    context["ti"].xcom_pull.return_value = None

    with pytest.raises(AirflowFailException):
        operator.execute(context)

    harness.parent.assert_not_called()


def test_child_failure_propagates(
    harness,
    operators,
):
    operator, context = build_operator(
        harness,
        operators,
        "silver_transformation",
    )

    harness.parent.side_effect = RuntimeError("Synthetic child failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic child failure",
    ):
        operator.execute(context)

    harness.parent.assert_called_once()


def test_failure_reporting_excludes_sensitive_values(
    harness,
):
    context = context_for()

    context["dag_run"].state = "failed"

    context["task_instance"] = SimpleNamespace(
        dag_id="ecommerce_master_pipeline",
        task_id="trigger_silver",
        try_number=1,
    )

    context["exception"] = RuntimeError("SYNTHETIC_SECRET_EXCEPTION")

    context["params"]["password"] = "SYNTHETIC_SECRET_PARAMETER"

    harness.namespace["report_master_task_failure"](context)

    harness.namespace["report_master_dag_failure"](context)

    messages = [call.args[0] % call.args[1:] for call in harness.logger.error.call_args_list]

    combined = " ".join(messages)

    assert "MASTER_TASK_FAILED" in combined
    assert "MASTER_DAG_FAILED" in combined
    assert "trigger_silver" in combined
    assert "RuntimeError" in combined
    assert "SYNTHETIC_SECRET_EXCEPTION" not in combined
    assert "SYNTHETIC_SECRET_PARAMETER" not in combined


@pytest.mark.parametrize(
    "service",
    [
        "airflow-init",
        "airflow-webserver",
        "airflow-scheduler",
    ],
)
def test_docker_automation_defaults(service):
    compose = yaml.safe_load((ROOT / "docker/docker-compose.yml").read_text(encoding="utf-8"))

    environment = compose["services"][service]["environment"]

    expected = {
        "MASTER_DAG_SCHEDULE_ENABLED": "${MASTER_DAG_SCHEDULE_ENABLED:-false}",
        "MASTER_DAG_CRON": "${MASTER_DAG_CRON:-}",
        "MASTER_DAG_ALLOW_LIVE_EXECUTION": "${MASTER_DAG_ALLOW_LIVE_EXECUTION:-false}",
    }

    for key, value in expected.items():
        assert environment[key] == value


@pytest.mark.parametrize(
    "filename",
    [
        "docker/.env.example",
        "docker/config/docker.dev.env.example",
    ],
)
def test_environment_template_defaults(filename):
    values = {}

    for line in (ROOT / filename).read_text(encoding="utf-8").splitlines():
        if line.startswith("MASTER_DAG_"):
            key, value = line.split("=", 1)

            assert key not in values

            values[key] = value

    assert values == {
        "MASTER_DAG_SCHEDULE_ENABLED": "false",
        "MASTER_DAG_CRON": "",
        "MASTER_DAG_ALLOW_LIVE_EXECUTION": "false",
    }
