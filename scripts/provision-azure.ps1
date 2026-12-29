
[CmdletBinding()]
param(
    [ValidateSet("Plan", "WhatIf", "Deploy")]
    [string]$Mode = "Plan",

    [string]$SubscriptionId = "",

    [string]$SshPublicKeyPath = "",

    [string]$AllowedSshSource = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepositoryRoot = Split-Path -Parent $PSScriptRoot

$TemplateFile = Join-Path `
    $RepositoryRoot "infrastructure/azure/main.bicep"

$ParameterFile = Join-Path `
    $RepositoryRoot "infrastructure/azure/dev.bicepparam"

$ResourceGroup = "rg-ecommerce-dev"
$Location = "centralindia"
$DeploymentName = "ecommerce-dev-infrastructure"

function Invoke-AzureCli {
    param(
        [string[]]$Arguments
    )

    & az @Arguments

    if ($LASTEXITCODE -ne 0) {
        throw "Azure CLI command failed. Exit code: $LASTEXITCODE"
    }
}

Write-Host "`n=== AZURE DEPLOYMENT CONFIGURATION ==="

Write-Host "Environment: DEV"
Write-Host "Execution mode: $Mode"
Write-Host "Resource group: $ResourceGroup"
Write-Host "Location: $Location"
Write-Host "Template: $TemplateFile"
Write-Host "Parameters: $ParameterFile"

foreach ($File in @($TemplateFile, $ParameterFile)) {
    if (-not (Test-Path -LiteralPath $File -PathType Leaf)) {
        throw "Required infrastructure file not found: $File"
    }

    if ((Get-Item -LiteralPath $File).Length -eq 0) {
        throw "Infrastructure file is empty: $File"
    }
}

if ($Mode -eq "Plan") {
    Write-Host "`n=== LOCAL DEPLOYMENT PLAN ==="

    Write-Host "VM: vm-ecommerce-dev"
    Write-Host "VM size: Standard_D4s_v5"
    Write-Host "CPU: 4 vCPU"
    Write-Host "Memory: 16 GiB"
    Write-Host "OS: Ubuntu 24.04 LTS"
    Write-Host "OS disk: 128 GiB Standard SSD"
    Write-Host "VNet: 10.10.0.0/16"
    Write-Host "Subnet: 10.10.1.0/24"
    Write-Host "Authentication: SSH public key"
    Write-Host "Inbound access: Authorized SSH source only"

    Write-Host "`nRequired infrastructure files exist."
    Write-Host "Bicep compilation is not performed in Plan mode."
    Write-Host "No Azure resources created."
    Write-Host "Local deployment plan completed successfully."

    return
}

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {
    throw "Azure CLI is required for WhatIf and Deploy modes."
}

if ([string]::IsNullOrWhiteSpace($SubscriptionId)) {
    throw "An explicit Azure subscription ID is required."
}

if (-not (Test-Path -LiteralPath $SshPublicKeyPath -PathType Leaf)) {
    throw "A valid SSH public key file is required."
}

$SshPublicKey = (
    Get-Content -LiteralPath $SshPublicKeyPath -Raw
).Trim()

if ($SshPublicKey -notmatch '^ssh-rsa\s+[A-Za-z0-9+/=]+(?:\s+[^\r\n]*)?$') {
    throw "A valid RSA SSH public key is required."
}

# Restrict SSH access to a single IPv4 address.
$SourceAddress = $AllowedSshSource.Trim()

if ($SourceAddress.EndsWith("/32")) {
    $SourceAddress = $SourceAddress.Substring(
        0, $SourceAddress.Length - 3
    )
}

if ($SourceAddress -notmatch '^\d{1,3}(\.\d{1,3}){3}$') {
    throw "Provide a single authorized IPv4 address."
}

$ParsedAddress = $null

if (-not [System.Net.IPAddress]::TryParse(
    $SourceAddress, [ref]$ParsedAddress
)) {
    throw "Invalid authorized SSH source address."
}

if ($ParsedAddress.AddressFamily -ne
    [System.Net.Sockets.AddressFamily]::InterNetwork) {
    throw "Only IPv4 addresses are supported."
}

if ($ParsedAddress.ToString() -eq "0.0.0.0") {
    throw "Unrestricted SSH access is not permitted."
}

$PreviousKey = $env:AZURE_SSH_PUBLIC_KEY
$PreviousSource = $env:AZURE_ALLOWED_SSH_SOURCE

try {
    $env:AZURE_SSH_PUBLIC_KEY = $SshPublicKey
    $env:AZURE_ALLOWED_SSH_SOURCE = "$($ParsedAddress.ToString())/32"

    Write-Host "`n=== AZURE SUBSCRIPTION VALIDATION ==="

    Invoke-AzureCli -Arguments @(
        "account", "show",
        "--subscription", $SubscriptionId,
        "--query", "{name:name,state:state}",
        "--output", "table"
    )

    if ($Mode -eq "WhatIf") {
        Write-Host "`n=== AZURE WHAT-IF PREVIEW ==="

        Invoke-AzureCli -Arguments @(
            "deployment", "group", "what-if",
            "--subscription", $SubscriptionId,
            "--resource-group", $ResourceGroup,
            "--name", $DeploymentName,
            "--parameters", $ParameterFile
        )

        Write-Host "Preview completed. No resources created."
        return
    }

    Write-Warning "Deploy mode creates billable Azure resources."

    $Confirmation = Read-Host `
        "Type DEPLOY-DEV to authorize deployment"

    if ($Confirmation -cne "DEPLOY-DEV") {
        throw "Deployment authorization was not provided."
    }

    Write-Host "`n=== CREATE RESOURCE GROUP ==="

    Invoke-AzureCli -Arguments @(
        "group", "create",
        "--subscription", $SubscriptionId,
        "--name", $ResourceGroup,
        "--location", $Location,
        "--tags",
        "project=ecommerce-c360",
        "environment=dev"
    )

    Write-Host "`n=== VALIDATE INFRASTRUCTURE ==="

    Invoke-AzureCli -Arguments @(
        "deployment", "group", "validate",
        "--subscription", $SubscriptionId,
        "--resource-group", $ResourceGroup,
        "--parameters", $ParameterFile
    )

    Write-Host "`n=== DEPLOY INFRASTRUCTURE ==="

    Invoke-AzureCli -Arguments @(
        "deployment", "group", "create",
        "--subscription", $SubscriptionId,
        "--resource-group", $ResourceGroup,
        "--name", $DeploymentName,
        "--parameters", $ParameterFile
    )

    Write-Host "`nAzure infrastructure deployment completed."
}
finally {
    $env:AZURE_SSH_PUBLIC_KEY = $PreviousKey
    $env:AZURE_ALLOWED_SSH_SOURCE = $PreviousSource
}
