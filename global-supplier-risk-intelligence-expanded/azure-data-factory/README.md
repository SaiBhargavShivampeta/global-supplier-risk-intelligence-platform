# Azure Data Factory reference assets

`pipelines/orchestrate_supplier_risk.json` demonstrates intended activity sequence: copy to landing, run silver validation, run gold aggregation. It is **not deployable as-is**. Create datasets `ds_supplier_input`, `ds_bronze_orders` and linked service `ls_databricks`; add credentials through Azure Key Vault and configure cloud storage and Databricks notebooks. In production add failure alerts, retries, job parameters, bronze ingestion, reconciliation and Snowflake loading. Do not suggest the JSON alone proves a successful deployment.
