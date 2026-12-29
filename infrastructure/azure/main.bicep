
targetScope = 'resourceGroup'

@description('Deployment environment.')
@allowed([
  'dev'
  'test'
  'prod'
])
param environment string = 'dev'

@description('Azure deployment region.')
param location string = resourceGroup().location

@description('Virtual machine size.')
param vmSize string = 'Standard_D4s_v5'

@description('Linux administrator username.')
param adminUsername string = 'azureuser'

@description('SSH public key. Never supply a private key.')
@minLength(32)
param sshPublicKey string

@description('Authorized SSH source IPv4 address or CIDR.')
@minLength(1)
param allowedSshSource string

@description('Operating system disk size in GiB.')
@minValue(64)
param osDiskSizeGB int = 128

@description('Virtual network address space.')
param vnetAddressPrefix string = '10.10.0.0/16'

@description('Subnet address range.')
param subnetAddressPrefix string = '10.10.1.0/24'

var vmName = 'vm-ecommerce-${environment}'
var vnetName = 'vnet-ecommerce-${environment}'
var subnetName = 'subnet-ecommerce-${environment}'
var nsgName = 'nsg-ecommerce-${environment}'
var publicIpName = 'pip-ecommerce-${environment}'
var nicName = 'nic-ecommerce-${environment}'

var resourceTags = {
  project: 'ecommerce-c360'
  environment: environment
  managedBy: 'bicep'
  workload: 'data-engineering-poc'
}

resource nsg 'Microsoft.Network/networkSecurityGroups@2023-09-01' = {
  name: nsgName
  location: location
  tags: resourceTags
  properties: {
    securityRules: [
      {
        name: 'AllowAuthorizedSSH'
        properties: {
          priority: 100
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: allowedSshSource
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '22'
        }
      }
      {
        name: 'DenyOtherInbound'
        properties: {
          priority: 4096
          direction: 'Inbound'
          access: 'Deny'
          protocol: '*'
          sourceAddressPrefix: '*'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '*'
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2023-09-01' = {
  name: vnetName
  location: location
  tags: resourceTags
  properties: {
    addressSpace: {
      addressPrefixes: [
        vnetAddressPrefix
      ]
    }
    subnets: [
      {
        name: subnetName
        properties: {
          addressPrefix: subnetAddressPrefix
          networkSecurityGroup: {
            id: nsg.id
          }
        }
      }
    ]
  }
}

resource publicIp 'Microsoft.Network/publicIPAddresses@2023-09-01' = {
  name: publicIpName
  location: location
  tags: resourceTags
  sku: {
    name: 'Standard'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
  }
}

resource nic 'Microsoft.Network/networkInterfaces@2023-09-01' = {
  name: nicName
  location: location
  tags: resourceTags
  properties: {
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          privateIPAllocationMethod: 'Dynamic'
          subnet: {
            id: resourceId(
              'Microsoft.Network/virtualNetworks/subnets',
              vnet.name,
              subnetName
            )
          }
          publicIPAddress: {
            id: publicIp.id
          }
        }
      }
    ]
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: vmName
  location: location
  tags: resourceTags

  identity: {
    type: 'SystemAssigned'
  }

  properties: {
    hardwareProfile: {
      vmSize: vmSize
    }

    osProfile: {
      computerName: vmName
      adminUsername: adminUsername

      linuxConfiguration: {
        disablePasswordAuthentication: true

        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: sshPublicKey
            }
          ]
        }
      }
    }

    storageProfile: {
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }

      osDisk: {
        name: 'osdisk-ecommerce-${environment}'
        createOption: 'FromImage'
        diskSizeGB: osDiskSizeGB

        managedDisk: {
          storageAccountType: 'StandardSSD_LRS'
        }
      }
    }

    networkProfile: {
      networkInterfaces: [
        {
          id: nic.id
          properties: {
            primary: true
          }
        }
      ]
    }

    diagnosticsProfile: {
      bootDiagnostics: {
        enabled: true
      }
    }
  }
}

output virtualMachineName string = vm.name
output virtualMachineId string = vm.id
output publicIpAddress string = publicIp.properties.ipAddress
output virtualNetworkName string = vnet.name
output networkSecurityGroupName string = nsg.name
output administratorUsername string = adminUsername
