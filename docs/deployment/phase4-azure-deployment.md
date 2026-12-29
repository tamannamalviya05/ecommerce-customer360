# Phase 4 - Azure Deployment Preparation

## 1. Overview

Project: E-commerce Customer 360 and Personalization POC

Environment: DEV

Deployment platform: Azure Virtual Machine

Deployment approach: Docker Compose

Status: Local deployment preparation completed.
Live Azure deployment has not been performed.

## 2. Proposed Azure Infrastructure

| Component | Configuration |
|---|---|
| Resource group | rg-ecommerce-dev |
| Virtual machine | vm-ecommerce-dev |
| Region | Central India |
| VM size | Standard_D4s_v5 |
| CPU | 4 vCPUs |
| Memory | 16 GiB |
| Operating system | Ubuntu 24.04 LTS |
| OS disk | 128 GiB Standard SSD |
| Virtual network | vnet-ecommerce-dev |
| VNet CIDR | 10.10.0.0/16 |
| Subnet | subnet-ecommerce-dev |
| Subnet CIDR | 10.10.1.0/24 |
| Network security group | nsg-ecommerce-dev |
| Administrator | azureuser |
| Authentication | SSH public key |

The proposed VM size is based on local resource observations.
Azure SKU availability, pricing and production capacity
have not been validated.

## 3. Application Architecture

The application uses the following Docker Compose services:

- MySQL
- Kafka
- Debezium Connect
- MySQL CDC consumer
- Clickstream consumer
- Airflow PostgreSQL
- Airflow initialization
- Airflow scheduler
- Airflow webserver

Snowflake provides the data warehouse.

The Airflow master pipeline orchestrates processing across:

Bronze -> Staging and Quarantine -> Silver -> Gold

## 4. Deployment Files

| File | Purpose |
|---|---|
| infrastructure/azure/main.bicep | Azure infrastructure template |
| infrastructure/azure/dev.bicepparam | DEV infrastructure parameters |
| scripts/provision-azure.ps1 | Azure provisioning preparation |
| scripts/bootstrap-vm.sh | Ubuntu and Docker bootstrap |
| scripts/deploy-application.sh | Application deployment preparation |
| scripts/deployment-preflight.sh | Host security and environment checks |
| docker/docker-compose.yml | Base application configuration |
| docker/docker-compose.secure.yml | Secure deployment override |
| docker/config/docker.dev.env.example | DEV Docker configuration template |
| docker/config/snowflake.dev.keypair.env.example | Snowflake keypair template |

## 5. Security Configuration

- SSH public-key authentication.
- VM password authentication disabled.
- SSH access restricted to an authorized IPv4 address.
- Other inbound connections denied by the proposed NSG.
- Published application ports configured for loopback access.
- DEV-specific Snowflake database and role configuration.
- Snowflake keypair authentication configuration.
- Scheduler-only Snowflake credential configuration.
- File-based Airflow Fernet and webserver secrets.
- Restricted Compose process environment.
- Host-level secret ownership and permission checks.
- Deployment configuration stored outside the repository.
- Explicit authorization required for Azure provisioning.
- Application Apply mode disabled pending readiness.

The secure Compose configuration has not been activated
in the existing application runtime.

## 6. Deployment Directory Structure

/opt/ecommerce/
    app/
    config/
        docker.dev.env
        snowflake.dev.env
    secrets/
        airflow_fernet_key
        airflow_webserver_secret
        rsa_key.p8
        passphrase.txt
    logs/
    backups/

Host secret permissions require further validation against
the actual container runtime user identities.

## 7. Local Planning Commands

From Windows PowerShell:

    cd C:\E-commerce
    .\scripts\provision-azure.ps1

From an Ubuntu environment containing the repository:

    bash scripts/bootstrap-vm.sh --plan
    bash scripts/deploy-application.sh --plan

These commands are intended for planning only.

They do not provision Azure resources or start application
services.

## 8. Future Azure Deployment Procedure

The following procedure is pending external prerequisites.

1. Obtain access to an authorized Azure subscription.
2. Install and authenticate Azure CLI.
3. Confirm Azure region, VM SKU availability and cost.
4. Prepare an SSH public key and authorized source IP.
5. Compile and validate the Bicep template.
6. Review Azure WhatIf results.
7. Obtain explicit approval before provisioning.
8. Provision the Azure infrastructure.
9. Connect to the Ubuntu VM using SSH.
10. Review and execute the VM bootstrap script.
11. Clone the approved repository revision.
12. Configure DEV environment files and secrets.
13. Register the Snowflake RSA public key.
14. Validate container secret readability.
15. Validate live Snowflake keypair authentication.
16. Complete remaining deployment script hardening.
17. Implement and validate application Apply mode.
18. Start the application using the secure configuration.
19. Validate service health and pipeline execution.
20. Configure approved CI/CD automation.

Application deployment must not proceed until the
outstanding security and runtime requirements are resolved.

## 9. Local Validation Results

The following checks were reported successful during
Phase 4 preparation:

- Infrastructure template structural checks.
- Azure provisioning script Plan execution.
- Azure provisioning authorization safety checks.
- Ubuntu bootstrap Bash syntax and Plan execution.
- Ubuntu bootstrap security checks.
- Application deployment Bash syntax and Plan execution.
- Deployment preflight behavioral tests.
- Merged Docker Compose configuration validation.
- Loopback port configuration validation.
- DEV environment configuration validation.
- Scheduler-only Snowflake credential configuration.
- Environment precedence isolation tests.
- Ruff linting and formatting checks.
- Targeted staged sensitive-material checks.
- Git executable permissions and line-ending checks.
- Existing Docker application container status checks.
- Airflow scheduler and metadata database health checks.
- Airflow DAG import checks.
- Integrated deployment planning checks.

These results do not establish live Azure deployment
or production readiness.

## 10. Outstanding Blockers and Limitations

| Item | Status |
|---|---|
| Azure CLI installation | Deferred |
| Azure subscription access | Unavailable |
| Bicep compilation | Pending |
| Azure WhatIf and deployment validation | Pending |
| Snowflake RSA public-key registration | Pending |
| Live Snowflake keypair authentication | Pending |
| Container secret readability | Pending |
| Linux host runtime validation | Pending |
| Strict environment-file parsing | Further hardening required |
| Python transitive dependency locking | Pending |
| Application Apply mode | Disabled |
| Secure application activation | Pending |
| Actual Azure deployment | Not performed |

## 11. Operational Safety

- Do not commit actual environment files or private keys.
- Do not expose MySQL, Kafka or Airflow publicly.
- Do not bypass the application deployment safety gate.
- Do not remove persistent Docker volumes without approval.
- Do not modify the unrelated local Airflow stack.
- Do not provision paid Azure resources without approval.
- Review secret permissions before starting containers.
- Use DEV-specific Snowflake configuration.
- Review backups and recovery procedures before activation.

## 12. Recovery and Rollback Considerations

Before future deployment:

- Record the approved Git commit.
- Back up persistent application data.
- Preserve Kafka offsets and MySQL CDC state.
- Preserve Airflow metadata and encryption keys.
- Document the previous application configuration.
- Validate recovery procedures before production use.

Live rollback and disaster recovery have not been tested.

## 13. Phase 4 Conclusion

Azure deployment preparation and local planning validation
have been completed within the revised POC scope.

No Azure VM or paid Azure resources have been provisioned.

The application is not yet approved for live deployment.

Next phase: GitHub Actions CI/CD implementation.
