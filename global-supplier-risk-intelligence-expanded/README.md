# Supplier risk | Original reference project

For the current Databricks case study, see the [portfolio overview](../README.md) and [enterprise acceptance record](enterprise/docs/acceptance.md). This directory describes the earlier local pipeline. Its Power BI sample CSVs support the included report setup guide.


**Portfolio/reference implementation** | Python · PySpark · scikit-learn · Snowflake SQL · Azure Data Factory JSON · Power BI-ready CSVs

> This is an independently created portfolio prototype using **synthetic data**. Azure Data Factory definitions, Databricks notebooks and Snowflake SQL are reference configurations, **not evidence of a deployed Azure/Snowflake environment**. No real suppliers or production datasets are included.

## What it demonstrates
- Deterministic generator for 50,000+ synthetic purchase-order records and supplier master data.
- Local extract → validation → aggregation → supplier scoring → ML prediction → Power BI export.
- Bronze/silver/gold PySpark notebook scripts for Databricks (reference; Databricks runtime not required locally).
- Snowflake SQL dimensional schema, metric views, and analytical queries.
- Azure Data Factory example orchestration with placeholders to be configured by the user.
- A train/test ML workflow: predict *future high-risk supplier months* using only prior-window supplier features. Synthetic labels are **illustrative, not validated real-world risk predictions**.
- Streamlit dashboard, report specification, DAX measures and local pytest checks. The two hosted workflows target the separate lakehouse and enterprise directories.

## Architecture
```text
Synthetic CSV / supplier master → ADF orchestration (reference)
                   ↓
       Bronze raw files → Databricks/PySpark Silver cleanup
                   ↓
          Gold supplier-period metrics
                   ↓
    Snowflake tables/views (reference) ← local pandas pipeline
                   ↓
   scoring + trained ML baseline → reporting CSVs
                   ↓
           Power BI Desktop / Streamlit
```

## Quick start (Windows PowerShell)
```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m src.generate_data --rows 50000
python -m src.pipeline
python -m src.model
python -m src.export_powerbi
python -m pytest -q
streamlit run dashboard/app.py
```
The local Python scripts use relative `data/` paths and have no cloud dependencies. Run commands in order. The synthetic generator creates input files which are gitignored; the repository includes a small **ready-to-open** example report extract under `powerbi/sample_data/`.

### Key outputs
- `data/raw/orders.csv`, `data/raw/suppliers.csv`: raw synthetic input.
- `data/processed/supplier_monthly.csv`: monthly aggregates with dates, quality and delivery rates.
- `data/processed/supplier_risk.csv`: most recent supplier scores and classes.
- `data/processed/model_metrics.json`: held-out classification metrics.
- `data/processed/predictions.csv`: score and ML predictions.
- `data/powerbi/*.csv`: Power BI-ready fact/dimension tables.

## Risk score (illustrative rules; 0–100)
Weighted components: defects (40%), late deliveries (30%), average delay (15%), geographic exposure index (15%). Each component is clipped to 0–100 before weighting. Classes: Low (<40), Medium (40–69.999), High (>=70). These weights and thresholds are configurable assumptions, **not validated supplier risk standards**.

## Machine learning and leakage controls
We forecast the label for *next month* using the current month’s metrics for each supplier; chronological split by month avoids sampling the same future period into train and test. In this synthetic exercise the labels derive from synthetic future risk scores; results do not substantiate any production predictive benefit. Examine `src/model.py` and `docs/model_card.md`.

## Power BI Desktop (free local creation)
Use **Get Data → Text/CSV** to import CSVs in `powerbi/sample_data/` immediately, or the richer outputs in `data/powerbi/` after running the pipeline. Create relationships as specified in `powerbi/REPORT_SETUP.md`, add measures from `powerbi/measures.dax`, then save a `.pbix` in Power BI Desktop. **A .pbix file is not included:** the Power BI authoring app is needed to create and validate one. This repository provides report inputs and exact steps, not a fake report file.

## Interview walkthrough
1. Explain problem and supplier data grain (order vs supplier/month).
2. Open `azure-data-factory/pipelines/orchestrate_supplier_risk.json` and describe the intended orchestration.
3. Open `databricks/02_silver_quality.py` and discuss constraints/nulls/duplicates.
4. Open `src/scoring.py`; discuss transparent scoring and thresholds.
5. Open `src/model.py`; explain chronological train/test split and limits.
6. Open Power BI Desktop dashboard or `dashboard/app.py`; filter suppliers and drill into metrics.

## Cloud setup disclaimer
ADF linked service names, storage endpoints, Snowflake connections, and Databricks clusters must be configured with your own resources. Do not commit credentials. The local quick start creates no cloud resources.
