# Production-readiness considerations (not implemented cloud capabilities)
- Use managed identity and Key Vault for secrets, storage ACLs and private endpoints.
- Apply RBAC to report access, segregate procurement teams as appropriate, and retain audit logs.
- Monitor row counts, duplicate rates, null rates, failed ADF activity runs, notebook duration, model performance drift, and stale data.
- Implement data quality contracts, reproducible deployments, retries, alerting, and lineage in a real environment.
- Align supplier and contract handling with organizational privacy/security requirements.
