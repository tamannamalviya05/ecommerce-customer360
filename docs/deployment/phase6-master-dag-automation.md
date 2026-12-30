# Phase 6 - Automated Master DAG Execution

## 1. Overview

Project: E-commerce Customer 360 and Personalization POC

Phase: 6 - Automated Master DAG Execution

Feature branch: feature/automated-master-dag

Approved source baseline: 1f7479f

Implementation environment: DEV

Implementation date: 2026-12-30

Status: Implementation and local validation completed.
Hosted CI validation and formal phase closure remain pending.

This phase introduces controlled Master DAG automation,
environment isolation, execution authorization, deterministic
vendor feed resolution, failure handling and permanent
regression coverage.

Live scheduling and execution have not been authorized
or activated as part of this phase.

## 2. Scope

Completed implementation:

- Centralized Master DAG execution policy.
- Disabled-by-default scheduling configuration.
- Explicit live execution authorization.
- DEV-only Master DAG execution.
- Deterministic scheduled vendor feed resolution.
- Validated XCom configuration propagation.
- Per-child execution authorization checks.
- Sequential child DAG orchestration.
- Explicit timeout and retry configuration.
- Task and DAG failure reporting.
- Docker environment configuration.
- Persistent policy and orchestration tests.

Excluded from the approved scope:

- Live schedule activation.
- Live Snowflake transformations.
- Azure resource provisioning.
- TEST or PROD Master DAG execution.
- Automatic vendor feed generation or delivery.
- Branch merging.
- Git history rewriting.

## 3. Master DAG Architecture

Master DAG identifier:

    ecommerce_master_pipeline

Execution sequence:

    start
      |
    validate_pipeline_config
      |
    trigger_bronze
      |
    trigger_staging
      |
    trigger_silver
      |
    trigger_gold
      |
    pipeline_success

Child DAG identifiers:

| Stage | Child DAG |
| --- | --- |
| Bronze | bronze_ingestion |
| Staging | staging_quarantine |
| Silver | silver_transformation |
| Gold | gold_transformation |

Airflow TaskFlow also creates an implicit XCom dependency
from validate_pipeline_config to pipeline_success.

This additional dependency was confirmed through actual
Airflow DAG construction. It does not bypass Gold execution.

All tasks use the all_success trigger rule.

## 4. Centralized Automation Policy

Policy module:

    src/common/master_dag_policy.py

Configuration variables:

| Variable | Safe default | Purpose |
| --- | --- | --- |
| MASTER_DAG_SCHEDULE_ENABLED | false | Enables scheduling |
| MASTER_DAG_CRON | empty | Defines the cron schedule |
| MASTER_DAG_ALLOW_LIVE_EXECUTION | false | Authorizes execution |

Boolean configuration accepts only lowercase true or false.

Scheduling requires explicit live execution authorization
and a valid five-field cron expression.

The policy validates the cron field count. The Master DAG
schedule resolver validates cron syntax using croniter.

Invalid scheduling configuration fails closed and may
prevent the DAG from parsing until corrected.

The default schedule resolves to None.

## 5. Execution Modes

| Scheduling | Authorization | Result |
| --- | --- | --- |
| false | false | Manual-only DAG; execution blocked |
| false | true | Authorized manual execution |
| true | false | Invalid configuration |
| true | true | Scheduling permitted with valid cron |

The safe deployment configuration remains:

    MASTER_DAG_SCHEDULE_ENABLED=false
    MASTER_DAG_CRON=
    MASTER_DAG_ALLOW_LIVE_EXECUTION=false

The Master DAG is configured to be paused upon creation.

This setting applies to newly created DAG records and
does not automatically pause an existing DAG.

Schedule activation requires separate operational approval.

## 6. Environment Isolation

Master DAG execution is restricted to DEV.

Expected runtime configuration:

| Setting | Expected value |
| --- | --- |
| Environment | dev |
| DBT_TARGET | dev |
| SNOWFLAKE_DATABASE | C360_DEV |
| SNOWFLAKE_ROLE | C360_DEV_ROLE |
| SNOWFLAKE_WAREHOUSE | ECOMMERCE_WH |

Runtime configuration is validated before pipeline execution
and again before each child DAG trigger.

TEST and PROD execution requests are rejected.

Existing DEV-only reconciliation macro restrictions remain
unchanged.

These controls do not replace Snowflake role permissions,
Airflow access controls or infrastructure-level isolation.

## 7. Manual Execution Behavior

Supported manual parameters:

- environment
- validation_mode
- vendor_feed_date

Manual validation mode preserves the requested settings.

Manual fresh ingestion requires a valid canonical
YYYY-MM-DD vendor feed date and an existing vendor file.

Important:

Validation mode is not a complete pipeline dry run.

Bronze API ingestion and physical loading are bypassed
or run in validation mode, but downstream Staging, Silver
and Gold transformations may process existing Snowflake data.

Both manual execution modes require explicit live
execution authorization.

## 8. Scheduled Vendor Feed Resolution

Scheduled execution resolves the vendor feed date from
the timezone-aware data interval start converted to UTC.

Scheduled execution uses validation_mode=false.

Expected file location:

    data/vendor/feeds/vendor_catalog_YYYY-MM-DD.json

The Master DAG rejects:

- Missing data interval start.
- Timezone-naive data interval start.
- Conflicting vendor feed date.
- Missing vendor feed file.
- Unauthorized scheduled execution.
- Unsupported DAG run types.

The implementation does not select an older vendor feed
as a fallback.

The implementation does not generate missing vendor files.

Only historical local vendor feeds were identified during
source inspection:

- vendor_catalog_2026-11-12.json
- vendor_catalog_2026-11-17.json

Fresh daily vendor feed availability remains an open blocker.

The UTC interval-start business-date convention is an
implemented proposal pending operational approval.

The final schedule frequency and operational timezone
also remain pending approval.

## 9. Configuration Propagation and Execution Guards

The configuration validation task returns validated settings
through XCom.

All child DAGs receive the validated environment.

Bronze additionally receives:

- validation_mode
- vendor_feed_date
- confirm_prod=false

Staging receives confirm_prod=false.

All four child DAGs use GuardedTriggerDagRunOperator.

Before invoking the parent Airflow operator, the guard
revalidates:

- Live execution authorization.
- Schedule configuration.
- Supported DAG run type.
- Scheduling authorization for scheduled runs.
- Validated XCom configuration availability.
- DEV environment restriction.
- Child environment consistency.
- Bronze configuration consistency.
- Runtime Snowflake environment configuration.

Bronze production confirmation is prohibited.

The guard prevents unauthorized new child triggers through
the Master DAG. It does not cancel already-running children
or protect against direct child DAG execution.

Authorization is based on the executing process environment.
Changing an environment file does not automatically update
an already-running process.

## 10. Retry and Timeout Policy

| Component | Execution budget |
| --- | --- |
| Bronze trigger | 3 hours |
| Staging trigger | 3 hours |
| Silver trigger | 4 hours 30 minutes |
| Gold trigger | 2 hours |
| Total child trigger budget | 12 hours 30 minutes |
| Master DAG run timeout | 14 hours |
| Nominal orchestration buffer | 1 hour 30 minutes |

Master DAG settings:

- catchup=false
- max_active_runs=1
- max_active_tasks=4
- Default retries=0

Child trigger settings:

- retries=0
- wait_for_completion=true
- reset_dag_run=false
- deferrable=false
- poke_interval=30
- allowed_states=[success]
- failed_states=[failed]

Child DAG run identifiers are deterministic for each
Master DAG run.

Automatic trigger retries are disabled to reduce duplicate
child-run conflicts.

Existing child task retry policies remain unchanged.

Timeout budgets are engineering defaults and have not
been validated against production workload duration.

Master DAG timeout does not guarantee cancellation of
already-running child DAGs.

Airflow DAG-run timeout behavior can also differ between
scheduled and manually triggered runs.

## 11. Failure Handling and Observability

Master task failure event:

    MASTER_TASK_FAILED

Reported metadata includes:

- DAG identifier.
- Run identifier.
- Task identifier.
- Attempt number.
- Exception type.

Master DAG failure event:

    MASTER_DAG_FAILED

Reported metadata includes:

- DAG identifier.
- Run identifier.
- DAG state.

Custom failure callbacks exclude raw exception contents
and sensitive configuration values.

This does not guarantee that other Airflow or application
logs cannot contain sensitive information.

Failure propagation and callback configuration were
validated offline.

Actual scheduler-driven callback delivery remains untested.

External alerting and notification integrations are not
configured in this phase.

## 12. Docker Configuration

Updated files:

- docker/docker-compose.yml
- docker/.env.example
- docker/config/docker.dev.env.example

Automation configuration is passed to:

- airflow-init
- airflow-webserver
- airflow-scheduler

All three services use disabled-by-default settings.

Base and secure Compose configuration rendering was
validated using synthetic environment values.

No containers were restarted or recreated for activation.

The existing scheduler container was used only for
read-only compatibility inspection.

Verified runtime versions:

- Airflow 2.10.5
- croniter 6.0.0
- Docker 29.9.2
- Docker Compose 5.6.1

## 13. Validation Evidence

### 13.1 Environment and execution safety

- 60 offline safety checks passed.
- 107 existing safety regression tests passed.

### 13.2 Integrated automation validation

- 20 integrated configuration checks passed.
- 18 offline pipeline simulation checks passed.
- 17 actual Airflow compatibility checks passed.

Actual DAG construction confirmed:

- Safe scheduling defaults.
- Guarded child operator compatibility.
- Non-deferrable operator configuration.
- Child trigger timeouts.
- Required sequential dependencies.
- Expected TaskFlow XCom dependency.
- Success-only trigger rules.
- Task and DAG failure callback wiring.

No DAG runs were created by these compatibility checks.

### 13.3 Persistent regression coverage

| Test suite | Passed |
| --- | ---: |
| Master DAG policy tests | 47 |
| Master DAG orchestration tests | 50 |
| New permanent automation tests | 97 |
| Combined automation and safety tests | 204 |
| Full Python regression suite | 1084 |

The combined and full regression counts include the
new automation tests and must not be added together.

Full regression duration: 44.98 seconds.

Failed tests: 0.

### 13.4 Quality and security validation

- Repository-wide Ruff linting passed.
- All 67 Python files passed formatting validation.
- Git diff integrity validation passed.
- All seven implementation files passed the configured
  changed-file credential pattern scan.
- No matching sensitive credential files were tracked.
- Expected repository state was retained.

The credential pattern scan is supplementary and is not
a comprehensive security audit.

Hosted CI security validation remains pending.

## 14. Operational Activation Prerequisites

Do not activate the Master DAG until the following
conditions are reviewed and approved:

1. Approved target environment and deployment baseline.
2. Approved scheduling frequency and timezone.
3. Approved vendor feed business-date convention.
4. Reliable fresh vendor feed delivery.
5. Verified secure Snowflake authentication.
6. Verified environment isolation and credentials.
7. Healthy Airflow scheduler and supporting services.
8. Reviewed existing DAG pause state and active runs.
9. Successful hosted CI validation.
10. Approved live execution and rollback procedures.

Activation must be performed under a separate approved
operational change.

Synthetic cron expressions used in tests are not approved
deployment schedules.

## 15. Failure Recovery and Rollback

For an unsuccessful Master DAG run:

1. Prevent additional scheduled runs.
2. Identify the failed Master task and associated child run.
3. Inspect child DAG state and relevant logs.
4. Verify whether any child is still running.
5. Determine whether partial data processing occurred.
6. Review idempotency and recovery requirements.
7. Correct the underlying failure.
8. Obtain approval before rerunning workloads.

Do not automatically reset an existing child DAG run.

Do not assume that retrying the same Master task is safe,
because the deterministic child run identifier may already
exist.

To disable future automation, the desired configuration is:

    MASTER_DAG_SCHEDULE_ENABLED=false
    MASTER_DAG_CRON=
    MASTER_DAG_ALLOW_LIVE_EXECUTION=false

Applying these settings to running services requires an
approved operational configuration change.

Pause the Master DAG through the approved operational
procedure when necessary.

Disabling scheduling does not cancel existing runs.

Any code rollback must preserve Git history and follow
the approved deployment process.

## 16. Open Blockers and Limitations

### 16.1 Phase 6 operational blockers

- Fresh daily vendor feed availability is not established.
- Schedule frequency and timezone approval are pending.
- UTC business-date convention approval is pending.
- Live scheduler execution remains unvalidated.
- Actual scheduled end-to-end processing remains unvalidated.
- Actual scheduler-driven callback delivery remains unvalidated.
- Child cancellation after Master timeout is unresolved.
- External failure notification integration is not configured.
- Direct child DAG execution is outside the Master guard.
- Timeout budgets are not measured operational SLAs.

### 16.2 Previously recorded deployment blockers

The following previously recorded items remain open or
deferred unless separately resolved and documented.

| ID | Outstanding item |
| --- | --- |
| B03 | Shared Snowflake identity |
| B07 | Deferred reconciliation of 27,392 quarantined clickstream records |
| B08 | Branch merge approval |
| B09 | Live secure credential injection validation |
| B10 | Azure provisioning |
| B11 | Live deployment automation outside approved scope |
| B15 | RSA public-key registration |
| B17 | Unattended Snowflake authentication |
| B27 | Azure Linux host validation |

Additional outstanding deployment readiness items:

- Azure CLI and subscription readiness.
- Bicep compilation and What-If validation.
- Linux filesystem permissions and secret readability.
- Live Snowflake key-pair authentication.
- Secure Docker deployment activation.
- Actual Docker image build validation.
- Transitive dependency locking.
- Strict environment-file parsing.
- Immutable GitHub Actions SHA pinning.
- TEST and PROD reviewer assignment verification.
- Default workflow permission verification.
- Dedicated TEST and PROD deployment templates.
- Hosted manual deployment-plan workflow execution.
- Historical credential exposure in Git history.
- Credential reuse verification across other systems.
- Organizational security acceptance.
- Separate Airflow stack health issues.

Phase 5 CI implementation and hosted CI validation were
completed. Live deployment execution remains outside the
approved scope.

Earlier phase documentation remains authoritative for
detailed blocker history and remediation requirements.

## 17. Non-blocking Warnings and Validation Corrections

Observed warnings:

- Git CRLF-to-LF conversion warnings.
- StarletteDeprecationWarning involving the HTTP client
  used by the test client.

No unrelated dependency upgrades were performed.

Runtime validation script corrections:

- Docker mount inspection formatting was corrected.
- Airflow non-deferrable configuration was validated using
  the runtime operator's _defer attribute.
- Dependency graph expectations were corrected to account
  for the implicit TaskFlow XCom dependency.

These validation corrections did not require changes to
the Master DAG implementation.

## 18. Changed Files

Application and configuration:

- airflow/dags/ecommerce_master_pipeline.py
- src/common/master_dag_policy.py
- docker/docker-compose.yml
- docker/.env.example
- docker/config/docker.dev.env.example

Persistent tests:

- tests/test_master_dag_policy.py
- tests/test_master_dag_orchestration.py

Documentation:

- docs/deployment/phase6-master-dag-automation.md

## 19. Phase Acceptance Status

| Step | Status |
| --- | --- |
| 6.1 Approved baseline | Completed |
| 6.2 Dedicated feature branch | Completed |
| 6.3 Master DAG orchestration review | Completed |
| 6.4 Controlled scheduling | Completed |
| 6.5 Environment and execution safety | Completed |
| 6.6 Retries, timeouts and failure handling | Completed |
| 6.7 Automated execution validation | Completed |
| 6.8 Persistent regression and security tests | Completed |
| 6.9 Automation documentation | Pending review |
| 6.10 Commit, push, hosted CI and closure | Pending |

Phase 6 implementation is validated at the offline,
simulation and Airflow runtime construction levels.

Formal closure requires documentation acceptance,
approved commit and push, and successful hosted CI.

Live scheduling, Azure deployment and Snowflake workload
execution are not authorized by this documentation.
