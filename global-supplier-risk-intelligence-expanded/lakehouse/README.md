# Supplier Risk Lakehouse | Earlier prototype

**Prototype results.** Seven tests cover this implementation. Its reference test used 50,000 orders and 625 holdout supplier-months to forecast a high composite score next month. Logistic regression achieved ROC AUC **0.938851**. The [enterprise implementation](../enterprise/README.md) predicts late fulfillment on a different cohort and achieved ROC AUC **0.544678** across 72 observations. Its separate test suite has 47 tests. The two AUCs measure different targets.


An original portfolio prototype for procurement risk analytics using synthetic supplier and order data. The existing reference notebooks, local analytics pipeline, ADF/Snowflake reference assets and dashboards are preserved. This folder contains a separate, deployable Databricks implementation.

## Architecture

```mermaid
flowchart TD
    A["Synthetic purchase orders & supplier master (CSV)"] --> B["Bronze: Unity Catalog Delta tables"]
    B --> C["Silver: schema validation, duplicate detection, referential integrity"]
    C --> Q["Quarantine: rejected rows + reasons"]
    C --> U["Quality audit and run history"]
    C --> D["Gold: supplier-month KPIs + latest risk"]
    D --> E["Temporal prediction: Logistic Regression vs Random Forest"]
    E --> F["MLflow experiment + batch risk predictions"]
    D --> G["Databricks SQL / Power BI dashboard queries"]
    F --> G
```

### Data contracts

| Layer | Object | Grain / purpose |
| --- | --- | --- |
| Bronze | orders | Source purchase orders preserved |
| Bronze | suppliers | Source supplier master preserved |
| Silver | orders_clean | Unique, valid order |
| Silver | suppliers_clean | Unique, valid supplier ID |
| Silver | rejected_orders | Rejected order, including reason codes |
| Silver | rejected_suppliers | Rejected supplier, including reason codes |
| Silver | quality_audit | Dataset-level input, accepted and rejected counts per execution |
| Silver | quality_run_history | Same reconciliation with run identifier |
| Gold | supplier_monthly | One supplier per calendar month with KPIs and observed risk |
| Gold | supplier_risk | Latest available month per supplier |
| Gold | risk_predictions | One forecast per supplier, including feature month, next month, probability and MLflow run ID |

## Deploy without copying notebook code

This section describes the earlier prototype bundle. Its deployment commands create a separate job and are outside the enterprise reproduction steps. For the current portfolio use the [local checks](../../README.md) and [enterprise evidence](../enterprise/docs/acceptance.md).

Prerequisites:
- Your existing Databricks Free Edition workspace and Unity Catalog catalog named `workspace`. Use the catalog you actually own if its name differs.
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) installed on your computer, with OAuth login. Do not put credentials in GitHub or share tokens in chat.
- Serverless notebook compute and sufficient quota. Python notebook environments must provide numpy, pandas, scikit-learn and MLflow. If a dependency is absent, select an appropriate serverless notebook environment or install it from the notebook environment panel; package availability and Free Edition limits may vary.
- [Bundle serverless job configuration documentation](https://docs.databricks.com/aws/en/dev-tools/bundles/examples).

From PowerShell or an equivalent terminal:

```powershell
git clone --branch feature/lakehouse-engineering https://github.com/SaiBhargavShivampeta/global-supplier-risk-intelligence-platform.git supplier-risk-lakehouse
cd supplier-risk-lakehouse/global-supplier-risk-intelligence-expanded/lakehouse
databricks auth login --host https://<your-workspace-hostname>
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev supplier_risk
```

Supply your real Databricks workspace URL, not the account-console URL. The CLI login uses OAuth; do not enter passwords or access tokens into code. If multiple CLI profiles exist, select the workspace's profile using the CLI's supported profile option. Deployment creates a development job; running it refreshes the specified Silver and Gold snapshots and appends audit history. It reuses existing Bronze tables, never overwriting them. To run against another existing catalog, pass `--var catalog=your_catalog` consistently; job deployment itself does not create a catalog.

If CLI/bundle access is unavailable, create a separate Databricks Git folder for this repository, switch it to the feature branch, and run the four notebooks in order; no copy/paste is needed. Configure a Lakeflow Job with matching notebook dependencies if desired.

## Learning walkthrough

1. **Bronze**: CSV is a file format; Delta is a transactional table format. The ingestion notebook creates the catalog *schemas* and landing volume if needed, generates deterministic data only for an empty project, and keeps source columns and metadata. Existing raw snapshots are read-only. Partial inputs are checked instead of silently replaced.
2. **Silver**: `try_cast` turns bad conversions into null, explicit predicates catch null/invalid data, and window counts identify duplicate keys. All ambiguous duplicates are quarantined (not arbitrarily dropped). A left join checks whether suppliers exist. Each record is accepted or rejected; counts must reconcile. This is a full snapshot, not change data capture.
3. **Gold**: `groupBy` and `agg` produce facts at supplier-month grain. Weighted defect and late rates use total units and order counts, not averages of ratios. The latest table uses a window function. Scores use clipped 0–100 components: quality 40%, delivery 30%, delay 15%, exposure 15%; High >= 70, Medium >= 40, otherwise Low. These are illustrative business rules, not a validated standard.
4. **Forecast**: the target is whether the *next calendar month's* observed score reaches 70. A calendar-month join avoids silently treating a nonconsecutive later period as next month. A temporal split purges labels crossing the next partition's feature window. Candidate selection uses validation average precision (F1 if only one validation class). Refit the champion using all eligible pre-holdout rows; evaluate it once on a later test set. Probability 0.5 is an illustrative threshold, not a calibrated decision rule.
5. **MLflow**: log validation and held-out metrics, split boundaries, model and run ID. The prediction table is a batch snapshot, not an online endpoint or registered production model.
6. **Operations**: a dependency-based job executes Bronze → Silver → Gold → Forecast. No schedule or outbound alerts are activated by default. Reruns refresh snapshots and append quality/ML history; multi-table writes are not atomic as a unit. For concurrent sources or production releases, add staged publish, batch IDs, incremental MERGE/CDC, data contracts, alerts and permission reviews.
7. **Reporting**: use `sql/dashboard_queries.sql` to build executive KPIs, a high-risk supplier table, regional trends, predictions and quality monitoring. Dashboard latest rows may represent different months per supplier; the month column remains visible. Evaluate prediction quality only on synthetic data.

## Local verification

```sh
python -m pip install -r requirements-local.txt
python -m unittest discover -s tests -v
```

These tests exercise deterministic data generation, a pandas *reference* aggregate, exact-next-month labels, leakage controls, model training and the bundle DAG and Python syntax. They do not run Spark, Delta, MLflow or a deployed Databricks job. The notebook includes runtime reconciliation checks; run the actual bundle to verify cloud behavior. ADF, Snowflake and Power BI integrations are reference assets, not independently deployed here.

## Security and operational limits

- Synthetic data only. Do not upload private supplier or customer data to Free Edition.
- No credentials, personal workspace identifiers, service principals or paid resources in repository configuration.
- Unity Catalog governs table/volume access; development targets use the catalog variable but are not isolated within a shared catalog. Use a separate catalog for a truly isolated environment.
- Full refreshes are deliberate for the small portfolio dataset; historical Bronze snapshots are not incrementally updated.
- No real-world predictive benefit is claimed, and the latest source month may be partial. Review source freshness/completeness before interpreting a forecast.
