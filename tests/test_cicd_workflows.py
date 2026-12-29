"""Regression tests for CI/CD workflow configuration and safety."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"


def load_workflow(filename):
    """Load workflow YAML without converting the on key to a boolean."""
    content = (WORKFLOWS / filename).read_text(encoding="utf-8")
    return yaml.load(content, Loader=yaml.BaseLoader)


@pytest.fixture
def ci_workflow():
    return load_workflow("ci.yml")


def get_steps(job):
    return {step["name"]: step for step in job["steps"]}


def test_ci_workflow_triggers(ci_workflow):
    triggers = ci_workflow["on"]

    assert set(triggers) == {
        "push",
        "pull_request",
        "workflow_dispatch",
    }

    assert set(triggers["push"]["branches"]) == {
        "main",
        "feature/**",
        "fix/**",
    }

    assert triggers["pull_request"]["branches"] == ["main"]


def test_ci_workflow_permissions(ci_workflow):
    assert ci_workflow["permissions"] == {"contents": "read"}


def test_ci_workflow_jobs(ci_workflow):
    assert set(ci_workflow["jobs"]) == {
        "quality-checks",
        "deployment-validation",
        "security-checks",
    }


@pytest.mark.parametrize(
    ("job_name", "timeout"),
    [
        ("quality-checks", "20"),
        ("deployment-validation", "10"),
        ("security-checks", "15"),
    ],
)
def test_ci_job_execution_safety(ci_workflow, job_name, timeout):
    job = ci_workflow["jobs"][job_name]

    assert job["runs-on"] == "ubuntu-latest"
    assert job["timeout-minutes"] == timeout
    assert "environment" not in job
    assert "permissions" not in job
    assert "continue-on-error" not in job

    for step in job["steps"]:
        assert "continue-on-error" not in step

    checkout = get_steps(job)["Checkout repository"]

    assert checkout["with"]["persist-credentials"] == "false"


@pytest.mark.parametrize(
    "command",
    [
        "python -m pip check",
        "ruff check .",
        "ruff format --check .",
        "python -m pytest -ra",
    ],
)
def test_ci_python_quality_checks(ci_workflow, command):
    job = ci_workflow["jobs"]["quality-checks"]

    commands = "\n".join(step.get("run", "") for step in job["steps"])

    assert command in commands


def test_ci_deployment_validation(ci_workflow):
    job = ci_workflow["jobs"]["deployment-validation"]
    steps = get_steps(job)

    assert (
        steps["Validate Docker and deployment configuration"]["run"]
        == "bash scripts/validate-ci-deployment.sh"
    )

    assert "Parser]::ParseFile" in (steps["Validate PowerShell deployment script syntax"]["run"])


def test_ci_sensitive_file_validation(ci_workflow):
    job = ci_workflow["jobs"]["security-checks"]
    steps = get_steps(job)

    assert (
        steps["Validate sensitive tracked files"]["run"] == "bash scripts/validate-ci-security.sh"
    )


def test_ci_gitleaks_configuration(ci_workflow):
    job = ci_workflow["jobs"]["security-checks"]
    steps = get_steps(job)

    assert steps["Checkout repository"]["with"]["fetch-depth"] == "0"

    install = steps["Install Gitleaks CLI"]

    assert install["env"]["GITLEAKS_VERSION"]
    assert "sha256sum --check" in install["run"]

    scan = steps["Scan repository history for secrets"]["run"]

    assert "gitleaks git ." in scan
    assert "--redact=100" in scan
    assert "--exit-code 1" in scan


def test_ci_dependency_audit_configuration(ci_workflow):
    job = ci_workflow["jobs"]["security-checks"]
    steps = get_steps(job)

    install = steps["Install dependency audit tool"]["run"]

    assert "pip-audit==" in install

    audit = steps["Audit Python dependencies"]["run"]

    assert "--strict" in audit
    assert "--requirement requirements.txt" in audit
    assert "--requirement requirements-dev.txt" in audit
    assert "--fix" not in audit
    assert "--ignore-vuln" not in audit


@pytest.mark.parametrize(
    "step_name",
    [
        "Install dependency audit tool",
        "Verify dependency audit tool",
        "Audit Python dependencies",
    ],
)
def test_ci_dependency_audit_conditions(ci_workflow, step_name):
    job = ci_workflow["jobs"]["security-checks"]
    steps = get_steps(job)

    setup = steps["Set up Python for security scanning"]

    assert setup["id"] == "security-python"
    assert "!cancelled()" in setup["if"]

    condition = steps[step_name]["if"]

    assert "!cancelled()" in condition
    assert "steps.security-python.outcome == 'success'" in condition


@pytest.mark.parametrize(
    "forbidden",
    [
        "azure/login",
        "az deployment",
        "docker compose up",
        "docker compose start",
        "--apply",
        "${{ secrets.",
        "pull_request_target",
        "continue-on-error",
    ],
)
def test_ci_prohibited_operations(forbidden):
    content = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")

    assert forbidden not in content


@pytest.fixture
def deployment_workflow():
    return load_workflow("deployment-plan.yml")


def test_deployment_workflow_triggers(deployment_workflow):
    assert set(deployment_workflow["on"]) == {"workflow_dispatch"}


def test_deployment_workflow_inputs(deployment_workflow):
    inputs = deployment_workflow["on"]["workflow_dispatch"]["inputs"]

    assert set(inputs) == {"environment"}

    environment = inputs["environment"]

    assert environment["required"] == "true"
    assert environment["default"] == "DEV"
    assert environment["type"] == "choice"
    assert environment["options"] == ["DEV", "TEST", "PROD"]


def test_deployment_workflow_permissions(deployment_workflow):
    assert deployment_workflow["permissions"] == {"contents": "read"}


def test_deployment_workflow_job_safety(deployment_workflow):
    assert set(deployment_workflow["jobs"]) == {"deployment-plan"}

    job = deployment_workflow["jobs"]["deployment-plan"]

    assert job["runs-on"] == "ubuntu-latest"
    assert job["timeout-minutes"] == "15"
    assert "permissions" not in job
    assert "continue-on-error" not in job

    for step in job["steps"]:
        assert "continue-on-error" not in step


def test_deployment_environment_integration(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]

    assert job["environment"] == {"name": "${{ inputs.environment }}"}


def test_deployment_execution_variables(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]

    assert job["env"] == {
        "TARGET_ENVIRONMENT": "${{ inputs.environment }}",
        "TARGET_REF": "${{ github.ref }}",
        "EXECUTION_MODE": "plan",
    }


def test_deployment_execution_policy_order(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]

    assert job["steps"][0]["name"] == "Validate execution policy"
    assert job["steps"][0]["shell"] == "bash"
    assert "if" not in job["steps"][0]


def test_deployment_secure_checkout(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    assert steps["Checkout repository"]["with"]["persist-credentials"] == "false"


def test_deployment_security_validation(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    assert steps["Validate repository security"]["run"] == ("bash scripts/validate-ci-security.sh")

    assert "if" not in steps["Validate repository security"]


def test_deployment_configuration_validation(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    assert steps["Validate deployment configuration"]["run"] == (
        "bash scripts/validate-ci-deployment.sh"
    )

    assert "if" not in steps["Validate deployment configuration"]


@pytest.mark.parametrize(
    "template",
    [
        "snowflake.dev.keypair.env.example",
        "snowflake.test.env.example",
        "snowflake.prod.env.example",
    ],
)
def test_deployment_environment_templates(deployment_workflow, template):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    command = steps["Validate target environment template"]["run"]

    assert template in command

    path = ROOT / "docker" / "config" / template

    assert path.is_file()
    assert path.stat().st_size > 0


def test_deployment_dev_infrastructure_plan(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    step = steps["Generate DEV infrastructure plan"]

    assert step["if"] == "${{ inputs.environment == 'DEV' }}"
    assert step["shell"] == "pwsh"
    assert step["run"] == "./scripts/provision-azure.ps1 -Mode Plan"


def test_deployment_test_prod_limitations(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    step = steps["Report TEST and PROD planning limitations"]

    assert step["if"] == "${{ inputs.environment != 'DEV' }}"
    assert "Configuration-only planning" in step["run"]
    assert "Live deployment is not authorized" in step["run"]


def test_deployment_plan_summary(deployment_workflow):
    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    command = steps["Deployment plan summary"]["run"]

    assert "GITHUB_STEP_SUMMARY" in command
    assert "Azure provisioning: not performed" in command
    assert "Application services: not started" in command
    assert "Live Snowflake execution: not performed" in command


@pytest.mark.parametrize(
    "forbidden",
    [
        "azure/login",
        "az deployment",
        "-Mode Deploy",
        "-Mode WhatIf",
        "--apply",
        "docker compose up",
        "docker compose start",
        "dbt run",
        "dbt build",
        "${{ secrets.",
        "pull_request_target",
        "continue-on-error",
    ],
)
def test_deployment_prohibited_operations(forbidden):
    content = (WORKFLOWS / "deployment-plan.yml").read_text(encoding="utf-8")

    assert forbidden not in content


@pytest.fixture
def policy_bash():
    """Locate Bash on Windows or Linux."""
    import shutil

    windows_bash = Path("C:/Program Files/Git/bin/bash.exe")

    if windows_bash.is_file():
        return str(windows_bash)

    executable = shutil.which("bash")

    assert executable is not None, "Bash is required for policy tests"

    return executable


@pytest.mark.parametrize(
    ("environment", "ref", "mode", "allowed"),
    [
        ("DEV", "refs/heads/main", "plan", True),
        ("DEV", "refs/heads/feature/example", "plan", True),
        ("DEV", "refs/heads/fix/example", "plan", True),
        ("DEV", "refs/heads/develop", "plan", False),
        ("DEV", "refs/tags/v1.0", "plan", False),
        ("TEST", "refs/heads/main", "plan", True),
        ("TEST", "refs/heads/feature/example", "plan", False),
        ("TEST", "refs/heads/fix/example", "plan", False),
        ("PROD", "refs/heads/main", "plan", True),
        ("PROD", "refs/heads/feature/example", "plan", False),
        ("PROD", "refs/heads/fix/example", "plan", False),
        ("PROD", "refs/tags/v1.0", "plan", False),
        ("QA", "refs/heads/main", "plan", False),
        ("DEV", "refs/heads/main", "apply", False),
        ("TEST", "refs/heads/main", "apply", False),
        ("PROD", "refs/heads/main", "apply", False),
        ("TEST", "refs/tags/v1.0", "plan", False),
        ("", "refs/heads/main", "plan", False),
        ("DEV", "", "plan", False),
        ("DEV", "refs/heads/main", "", False),
        ("dev", "refs/heads/main", "plan", False),
        ("DEV", "refs/heads/main", "validate", False),
        ("DEV", "refs/pull/1/merge", "plan", False),
        ("PROD", "refs/heads/main-backup", "plan", False),
    ],
)
def test_deployment_branch_policy(
    deployment_workflow,
    policy_bash,
    environment,
    ref,
    mode,
    allowed,
):
    import os
    import subprocess

    job = deployment_workflow["jobs"]["deployment-plan"]
    steps = get_steps(job)

    policy = steps["Validate execution policy"]["run"]

    env = os.environ.copy()

    env.pop("BASH_ENV", None)
    env.pop("ENV", None)

    env.update(
        {
            "TARGET_ENVIRONMENT": environment,
            "TARGET_REF": ref,
            "EXECUTION_MODE": mode,
        }
    )

    result = subprocess.run(
        [policy_bash, "--noprofile", "--norc", "-c", policy],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    expected_code = 0 if allowed else 1

    assert result.returncode == expected_code, (
        result.stdout,
        result.stderr,
    )

    if allowed:
        assert "[PASS] Execution mode: plan" in result.stdout
    else:
        assert "[FAIL]" in result.stdout
