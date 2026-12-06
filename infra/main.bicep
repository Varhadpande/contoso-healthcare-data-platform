targetScope = 'resourceGroup'

@allowed([ 'dev', 'prod' ])
param env string
param location string = 'westus2'
param prefix string = 'pratham'

param sqlAdminLogin string          // your Entra UPN
param sqlAdminObjectId string       // your Entra object id
param myObjectId string             // same object id (storage role)
param myPublicIp string             // your laptop's public IP
@secure()
param synapseSqlPassword string     // required by Synapse; Entra login is what you will use

var saName = '${prefix}hdp${env}'
var containerNames = [ 'landing', 'bronze', 'silver', 'gold', 'config', 'logs', 'uc', 'synapse' ]
var blobContributor = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')

resource law 'Microsoft.OperationalInsights/workspaces@2023-09-01' existing = { name: '${prefix}-law-hdp' }
resource ag  'Microsoft.Insights/actionGroups@2023-01-01' existing = { name: '${prefix}-ag-hdp' }

// Storage
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: saName
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
  }
  tags: { project: 'hdp', env: env }
}
resource blob 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    deleteRetentionPolicy: { enabled: true, days: 7 }
    containerDeleteRetentionPolicy: { enabled: true, days: 7 }
  }
}
resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [for c in containerNames: {
  parent: blob
  name: c
}]

// Databricks access connector (used later for the Unity Catalog credential)
resource ac 'Microsoft.Databricks/accessConnectors@2023-05-01' = {
  name: '${prefix}-ac-hdp-${env}'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {}
  tags: { project: 'hdp', env: env }
}

// Data Factory + diagnostics
resource adf 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: '${prefix}-adf-hdp-${env}'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: { publicNetworkAccess: 'Enabled' }
  tags: { project: 'hdp', env: env }
}
resource adfDiag 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'to-law'
  scope: adf
  properties: {
    workspaceId: law.id
    logAnalyticsDestinationType: 'Dedicated'
    logs: [
      { category: 'PipelineRuns', enabled: true }
      { category: 'ActivityRuns', enabled: true }
      { category: 'TriggerRuns', enabled: true }
    ]
  }
}

// Failure alert
resource alert 'Microsoft.Insights/scheduledQueryRules@2023-03-15-preview' = {
  name: '${prefix}-alert-adf-failed-${env}'
  location: location
  properties: {
    displayName: '${prefix}-alert-adf-failed-${env}'
    enabled: true
    severity: 2
    evaluationFrequency: 'PT5M'
    windowSize: 'PT5M'
    scopes: [ law.id ]
    skipQueryValidation: true
    criteria: {
      allOf: [
        {
          query: 'ADFPipelineRun | where Status == "Failed" | where tolower(_ResourceId) == tolower("${adf.id}") | project TimeGenerated, PipelineName, RunId, FailureType'
          timeAggregation: 'Count'
          operator: 'GreaterThan'
          threshold: 0
          failingPeriods: { numberOfEvaluationPeriods: 1, minFailingPeriodsToAlert: 1 }
        }
      ]
    }
    actions: { actionGroups: [ ag.id ] }
  }
  dependsOn: [ adfDiag ]
}

// Azure SQL (ADF control + run log)
resource sql 'Microsoft.Sql/servers@2023-08-01-preview' = {
  name: '${prefix}-sql-hdp-${env}'
  location: location
  properties: {
    minimalTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
    administrators: {
      administratorType: 'ActiveDirectory'
      principalType: 'User'
      login: sqlAdminLogin
      sid: sqlAdminObjectId
      tenantId: tenant().tenantId
      azureADOnlyAuthentication: true
    }
  }
  tags: { project: 'hdp', env: env }
}
resource sqlFwAzure 'Microsoft.Sql/servers/firewallRules@2023-08-01-preview' = {
  parent: sql
  name: 'AllowAzureServices'
  properties: { startIpAddress: '0.0.0.0', endIpAddress: '0.0.0.0' }
}
resource sqlFwMe 'Microsoft.Sql/servers/firewallRules@2023-08-01-preview' = {
  parent: sql
  name: 'AllowMyIp'
  properties: { startIpAddress: myPublicIp, endIpAddress: myPublicIp }
}
resource sqldb 'Microsoft.Sql/servers/databases@2023-08-01-preview' = {
  parent: sql
  name: '${prefix}-sqldb-hdp-${env}'
  location: location
  sku: { name: 'Basic', tier: 'Basic' }
  properties: { maxSizeBytes: 2147483648, requestedBackupStorageRedundancy: 'Local' }
}

// Synapse workspace (serverless pool is built in)
resource syn 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: '${prefix}-syn-hdp-${env}'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    defaultDataLakeStorage: {
      accountUrl: 'https://${saName}.dfs.${environment().suffixes.storage}'
      filesystem: 'synapse'
      resourceId: storage.id
      createManagedPrivateEndpoint: false
    }
    sqlAdministratorLogin: 'synsqladmin'
    sqlAdministratorLoginPassword: synapseSqlPassword
    publicNetworkAccess: 'Enabled'
  }
  tags: { project: 'hdp', env: env }
  dependsOn: [ containers ]
}
resource synAdmin 'Microsoft.Synapse/workspaces/administrators@2021-06-01' = {
  parent: syn
  name: 'activeDirectory'
  properties: {
    administratorType: 'ActiveDirectory'
    login: sqlAdminLogin
    sid: sqlAdminObjectId
    tenantId: tenant().tenantId
  }
}
resource synFwAzure 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: syn
  name: 'AllowAllWindowsAzureIps'
  properties: { startIpAddress: '0.0.0.0', endIpAddress: '0.0.0.0' }
}
resource synFwMe 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: syn
  name: 'AllowMyIp'
  properties: { startIpAddress: myPublicIp, endIpAddress: myPublicIp }
}

// Storage roles
resource roleAc 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, ac.id, blobContributor)
  properties: { roleDefinitionId: blobContributor, principalId: ac.identity.principalId, principalType: 'ServicePrincipal' }
}
resource roleAdf 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, adf.id, blobContributor)
  properties: { roleDefinitionId: blobContributor, principalId: adf.identity.principalId, principalType: 'ServicePrincipal' }
}
resource roleSyn 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, syn.id, blobContributor)
  properties: { roleDefinitionId: blobContributor, principalId: syn.identity.principalId, principalType: 'ServicePrincipal' }
}
resource roleMe 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, myObjectId, blobContributor)
  properties: { roleDefinitionId: blobContributor, principalId: myObjectId, principalType: 'User' }
}

output storageAccount string = storage.name
output accessConnectorId string = ac.id
output adfName string = adf.name
output sqlServerFqdn string = sql.properties.fullyQualifiedDomainName
output sqlDatabase string = sqldb.name
output synapseServerlessEndpoint string = '${syn.name}-ondemand.sql.azuresynapse.net'
