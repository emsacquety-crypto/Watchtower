# Watchtower Dashboard Requirements

## 1. Operator Information Needs

The operator needs to be able to determine:

- Overall fleet health
- Individual node health
- Current model response
- Model confidence/uncertainty
- Response latency
- Active alerts
- Recent changes in system behavior

## 2. Main Dashboard

The main dashboard should contain:

- Fleet health summary
- Current AI response
- Current confidence/uncertainty
- List of edge nodes and their status
- Active alerts
- Recent changes

## 3. Node Health

Each node should communicate:

- Health status
- Confidence
- Response latency
- Device health information
- Connectivity status
- Recent changes

## 4. Uncertainty

The dashboard should display model confidence/uncertainty
alongside the current model response.

## 5. Alerts

Alerts should identify:

- What happened
- Which node is affected
- When it happened
- Relevant information about the issue

## Dashboard Data Requirements

The following data is needed to populate the proposed dashboard.
The exact API format and availability of each field will be
confirmed with the backend implementation.

| Dashboard Area | Information Needed | Purpose |
|---|---|---|
| Fleet Status | Healthy node count | Show overall fleet health |
| Fleet Status | Degraded node count | Show fleet degradation |
| Fleet Status | Offline node count | Show connectivity problems |
| Node List | Node ID/name | Identify individual nodes |
| Node List | Node health/status | Identify healthy/degraded nodes |
| Node List | Confidence/uncertainty | Show model reliability |
| Node List | Response latency | Show performance |
| Node List | Connectivity status | Show whether node is connected |
| Model Response | Current model/system answer | Show what the AI is reporting |
| Uncertainty | Confidence/uncertainty information | Communicate model uncertainty |
| Node Details | Temperature | Monitor device health |
| Node Details | Power draw | Monitor device health |
| Alerts | Alert type/message | Identify problems requiring attention |
| Alerts | Affected node | Identify where the problem occurred |
| Alerts | Severity | Prioritize alerts |
| Alerts | Timestamp | Identify when alert occurred |
| Recent Changes | Event/change | Show recent system changes |
| Recent Changes | Node | Identify affected node |
| Recent Changes | Timestamp | Show when change occurred |
