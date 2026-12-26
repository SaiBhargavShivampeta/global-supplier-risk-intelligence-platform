# Global Supplier Risk Intelligence

An enterprise procurement case study on Databricks Free Edition using six synthetic source systems. The team needs to decide which deliveries warrant attention and which suppliers to review first. The platform reconciles events, preserves supplier history and compares predictive alerts with simple business policies.

**[Enterprise implementation](global-supplier-risk-intelligence-expanded/enterprise/README.md)** · [Acceptance and runbook](global-supplier-risk-intelligence-expanded/enterprise/docs/acceptance.md) · [Model card](global-supplier-risk-intelligence-expanded/enterprise/docs/model_card.md) · [Case study and interview](global-supplier-risk-intelligence-expanded/enterprise/docs/case_study.md)

```mermaid
flowchart LR
  A[Six synthetic feeds] --> B[Manifest and Bronze]
  B --> C[Silver quality and supplier history]
  C --> D[Gold order lines]
  C --> E[Time-aware features]
  E --> F[MLflow and UC version 2]
  D --> G[Executive review]
  E --> H[Offline decision audit]
  F -. scored run .-> G
  B --> I[Checkpointed logistics]
  I --> J[Change feed and shipment state]
  J -. reconciliation .-> C
```

The native batch and incremental replay passed. Unit fill reached 98.16% while on-time completion reached 76.66%. All 22 scored suppliers triggered review. The operational recommendation is to prioritize confirmed exceptions and keep model predictions advisory.

The [earlier prototype](global-supplier-risk-intelligence-expanded/README.md) contains separate reference assets. The enterprise evidence applies to the synthetic Databricks workspace. Production rollout remains on hold.
