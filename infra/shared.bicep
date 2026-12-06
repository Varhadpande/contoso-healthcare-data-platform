targetScope = 'resourceGroup'

param location string = 'westus2'
param prefix string = 'pratham'
param alertEmail string
param budgetAmount int
param budgetStartDate string   // first day of a month, e.g. 2026-12-01

resource law 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: '${prefix}-law-hdp'
  location: location
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
    workspaceCapping: { dailyQuotaGb: 1 }
  }
}

resource ag 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: '${prefix}-ag-hdp'
  location: 'global'
  properties: {
    groupShortName: 'prathamhdp'
    enabled: true
    emailReceivers: [
      { name: 'owner', emailAddress: alertEmail, useCommonAlertSchema: true }
    ]
  }
}

resource budget 'Microsoft.Consumption/budgets@2023-05-01' = {
  name: '${prefix}-budget-hdp'
  properties: {
    category: 'Cost'
    amount: budgetAmount
    timeGrain: 'Monthly'
    timePeriod: { startDate: budgetStartDate }
    notifications: {
      n50:  { enabled: true, operator: 'GreaterThan', threshold: 50,  thresholdType: 'Actual', contactEmails: [ alertEmail ] }
      n80:  { enabled: true, operator: 'GreaterThan', threshold: 80,  thresholdType: 'Actual', contactEmails: [ alertEmail ] }
      n100: { enabled: true, operator: 'GreaterThan', threshold: 100, thresholdType: 'Actual', contactEmails: [ alertEmail ] }
    }
  }
}
