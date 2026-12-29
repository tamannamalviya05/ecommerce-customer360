# Deployment Phase 2 - Environment Configuration

## 1. Overview

The E-commerce Customer 360 and Personalization Engine
supports environment-specific configuration for DEV,
TEST (QA), and PROD.

The deployment uses Snowflake, dbt, Apache Airflow,
Docker, Kafka, Debezium, and Python.

## 2. Environment Mapping

| Environment | dbt Target | Database | Role |
|---|---|---|---|
| Development | dev | C360_DEV | C360_DEV_ROLE |
| Testing | test | C360_TEST | C360_TEST_ROLE |
| Production | prod | C360_PROD | C360_PROD_ROLE |

Shared warehouse: ECOMMERCE_WH.

Each database contains the following layer schemas:

- BRONZE
- STAGING
- QUARANTINE
- SILVER
- GOLD

## 3. dbt Configuration

Profile template:

dbt/ecommerce/config/profiles.yml.example

The profile supports dev, test, and prod targets.

Database and role selection are environment-specific.
Source database references use target.database.

Credentials are injected through environment variables.

## 4. Credential Management

Required environment variables:

- SNOWFLAKE_ACCOUNT
- SNOWFLAKE_USER
- SNOWFLAKE_PASSWORD
- DBT_ENV_SECRET_SNOWFLAKE_PASSWORD
- SNOWFLAKE_DATABASE
- SNOWFLAKE_ROLE
- SNOWFLAKE_WAREHOUSE
- DBT_TARGET
- DBT_PROFILES_DIR

Both password variables must contain matching values.

Credential-free templates:

- docker/config/snowflake.dev.env.example
- docker/config/snowflake.test.env.example
- docker/config/snowflake.prod.env.example

Runtime credential files must remain outside Git.

Docker Compose supports environment file selection
through SNOWFLAKE_ENV_FILE.

Local dotenv loading is disabled by default.

Explicit local credential loading is restricted to DEV
and requires ALLOW_LOCAL_DEV_DOTENV=true.

Never commit populated credential files.

## 5. Docker Configuration

Airflow services use a repository-managed dbt profile
template mounted as a read-only profiles.yml file.

The dbt project is mounted read-only.

Writable dbt artifact locations:

- /opt/airflow/logs/dbt/default/logs
- /opt/airflow/logs/dbt/default/target

DAG-specific artifact directories remain isolated.

The default artifact directories should not be shared
by concurrent manual dbt commands.

## 6. Airflow Environment Safety

The shared environment validator verifies:

- Supported environment
- dbt target alignment
- Snowflake database alignment
- Snowflake role alignment
- Warehouse configuration
- Required credentials
- Matching password variables
- Explicit production confirmation

The following DAGs use shared environment validation:

- bronze_ingestion
- staging_quarantine
- silver_transformation
- gold_transformation
- quarantine_replay
- ecommerce_master_pipeline

The full transformation pipeline remains DEV-only
until TEST and PROD execution is validated and approved.

## 7. Bronze Production Protection

Direct Bronze loading requires explicit production
confirmation when targeting C360_PROD.

The Python loader accepts confirm_prod as a
keyword-only boolean argument.

The command-line interface supports --confirm-prod.

Unconfirmed production requests are rejected before
file processing and Snowflake connection.

Production confirmation does not replace Snowflake
authorization or deployment approval.

## 8. Quarantine Reconciliation Safety

Automatic reconciliation requires both:

- dbt target: dev
- Snowflake database: C360_DEV

Existing dry-run and explicit confirmation behavior
is preserved.

Automatic reconciliation remains restricted to DEV.

## 9. Validation Summary

The following checks were reported successful:

- Snowflake connectivity for DEV, TEST, and PROD
- dbt connectivity for all three targets
- Offline dbt parsing for all three targets
- Airflow DAG import validation
- Docker runtime configuration validation
- Reconciliation safety checks: 32 cases
- Credential fallback safety checks: 10 cases
- Bronze production safety checks: 10 cases
- Persistent deployment safety regression tests
- Full Python regression suite
- Ruff linting and formatting
- DEV Gold layer dbt regression tests

Exact final Python and dbt test totals should be
recorded from the corresponding execution logs.

## 10. Known Limitations

- One Snowflake identity currently has access to
  all three environment roles.
- Role separation is implemented, but independent
  environment identities are not yet established.
- Unattended deployment authentication requires
  further validation.
- Full TEST and PROD transformation execution
  remains restricted.
- Historical clickstream quarantine remediation
  remains pending.
- Local dotenv loading assumes a trusted local
  credential file.
- Azure deployment and secure runtime credential
  injection remain pending.
- CI/CD deployment automation remains pending.
- Master DAG production scheduling remains pending.

## 11. Deployment Approval

Environment configuration validation does not
constitute production deployment approval.

Production execution, infrastructure provisioning,
and merging deployment changes require approval.
