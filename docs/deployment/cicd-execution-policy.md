# GitHub Actions CI/CD Execution Policy

## Purpose

Define safe CI/CD execution boundaries for the E-commerce
Customer 360 and Personalization platform.

## Continuous Integration

Automatic CI is permitted for:

- Pushes to main.
- Pushes to feature/** branches.
- Pushes to fix/** branches.
- Pull requests targeting main.

Manual CI execution is also permitted.

CI must not require live Azure or Snowflake credentials.

## Deployment Planning

Deployment planning must use workflow_dispatch.

Supported environments:

| Environment | Allowed branches | Execution mode |
| --- | --- | --- |
| DEV | main, feature/**, fix/** | Plan only |
| TEST | main | Plan only |
| PROD | main | Plan only |

Deployment planning must not provision infrastructure,
start application services, or execute live transformations.

Unsupported environments and branches must be rejected.

## Live Deployment Restrictions

The following operations are prohibited during Phase 5:

- Azure resource provisioning.
- Azure authentication using live deployment credentials.
- Infrastructure apply operations.
- Remote application deployment.
- Live Snowflake transformations.
- Automatic TEST or PROD deployment.
- Live secret injection.
- Unapproved branch merges.

Live deployment requires separate implementation,
validation, and explicit approval.

## Security Requirements

- Use least-privilege GitHub token permissions.
- Disable persisted checkout credentials.
- Do not expose secrets in workflow logs.
- Do not commit real credentials.
- Use explicit job execution timeouts.
- Validate deployment inputs before execution.
- Reject unsupported execution modes.
- Do not use pull_request_target for untrusted code execution.

## Environment Isolation

DEV, TEST, and PROD must retain separate configuration
and environment-specific execution controls.

Live environment credentials must not be required
for deployment plan validation.

## Cost Controls

No paid Azure resources may be provisioned.

Remote GitHub Actions execution requires confirmation
of available usage allowance before the initial push.

## Approval and Blocker Management

Phase 4 preparation approval does not authorize
live deployment.

Existing deployment blockers remain open until
their individual acceptance criteria are satisfied.

Successful CI or deployment planning must not
automatically close infrastructure, authentication,
or live deployment blockers.
