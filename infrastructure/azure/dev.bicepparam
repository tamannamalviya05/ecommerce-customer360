
using './main.bicep'

param environment = 'dev'
param location = 'centralindia'

param vmSize = 'Standard_D4s_v5'
param adminUsername = 'azureuser'
param osDiskSizeGB = 128

param vnetAddressPrefix = '10.10.0.0/16'
param subnetAddressPrefix = '10.10.1.0/24'

param sshPublicKey = readEnvironmentVariable('AZURE_SSH_PUBLIC_KEY')
param allowedSshSource = readEnvironmentVariable('AZURE_ALLOWED_SSH_SOURCE')
