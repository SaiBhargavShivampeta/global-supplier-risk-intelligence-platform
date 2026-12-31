# Supplier control tower · Power BI Desktop

**Which suppliers need a call today?** Of the 28 overdue lines in this synthetic release, 26 belong to suppliers outside the scoring cohort. The report keeps operational exceptions visible alongside the model.

![Executive overview captured in Power BI Desktop](screens/executive.png)

[Data dictionary](DICTIONARY.md) · [Measure catalog](MEASURES.md) · [DAX checks](checks.dax) · [Enterprise evidence](../../enterprise/docs/acceptance.md) · [Model card](../../enterprise/docs/model_card.md)

## Open the local release

Open `data/release/ControlTower.pbix` for the cached report or `data/release/ControlTower.pbip` for the editable Desktop project. Both were saved locally from Power BI Desktop 2.161.851.0. The PBIX contains the imported data. Keep `gold.json` at its original location to refresh. The Git source uses a placeholder for the machine-specific path. The generated local project, data, cache and binary are ignored.

## Six pages

| Page | What to do |
|---|---|
| [Executive overview](screens/executive.png) | Compare filled units with complete, on-time lines. Select a regional bar to cross-filter supplier results. The monthly line and delivery rates stay at portfolio scope. |
| [Supplier risk intelligence](screens/supplier.png) | Filter by region, category, supplier or scoring status. Follow receipt exceptions first, then review inspections and payment terms. |
| [Procurement analytics](screens/procurement.png) | Hover on region and category bars for share and line count. Compare the supplier ranking with the top-five share of spend. |
| [Logistics performance](screens/logistics.png) | Select a facility and review open overdue line IDs, promised UTC timestamps, remaining units and value. A blank selection result means there are no matching records. |
| [Quality and finance](screens/quality.png) | Select Europe to see 35 suppliers, $19.13M outstanding and 14 suppliers at or above the illustrative 10% defect screen. Verify invoice terms and sample sizes. |
| [Predictive risk insights](screens/predictive.png) | Compare 22 alerts with 103 unscored suppliers. A sensitivity identifies a model input, without establishing cause. Use human judgment for every intervention. |

**Desktop controls.** Ctrl+click the page navigator or choose a page tab. Click a slicer to filter, use the eraser to clear, and scroll within charts and tables for additional entries. Right-click a supplier ID in the executive queue and choose **Drill through → Supplier risk intelligence**. Ctrl+click **Back** to return. Desktop can retain the last drill filter on the destination page. To restore all suppliers, go to that page, click the blank canvas, expand **Visualizations → Drill through**, hover the Supplier field and click its eraser. Check the card returns to 125 with slicers cleared.

## Reproduce from Git

Use Windows with a current Power BI Desktop that supports PBIP, PBIR and TMDL. Run the following in this directory with Python 3.11 or later. Use a short checkout path. Read the [Microsoft project overview](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview), [report format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report) and [semantic model format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset).

1. Choose one source. For a working SQL warehouse, configure the existing `supplier-risk` Databricks CLI OAuth profile and local warehouse ID as described in [enterprise verification](../../enterprise/docs/acceptance.md). Run `python prepare.py --gold`. This reuses the four enterprise SELECT definitions and checks complete results. It can wake the configured warehouse. No jobs, writes or new infrastructure are requested.
2. Alternatively, with an existing verified `enterprise/data/executive.html`, run `python prepare.py --previous-export` instead. It reads only the embedded JSON from the enterprise export. The December release used this path. Both paths need private local input or authorized workspace access. The original Power BI CSV samples are unrelated.
3. Open the printed `data/release/ControlTower.pbip` and choose **Home → Refresh**. Save the project, then use **Save As → Power BI file (*.pbix)** if a portable copy is needed. Desktop imports from a single local JSON file. Changes to the online warehouse do not flow automatically.
4. For later exports add `--refresh-only` to the chosen prepare command, then refresh Desktop. The script keeps existing project edits and checks this fixed release's keys, counts, amounts and null scores before writing. If relocating the local copy, update the GoldFile parameter. Use a fresh working copy to rebuild source definitions.
5. Run `python -m unittest -v test_report`. Data and PBIX checks skip without local files. Use [checks.dax](checks.dax) in DAX Query View to inspect totals. Single-supplier, rank and single-month measures intentionally return blanks outside their scope.

## Execution evidence · 31 December 2026

Inspected live Unity Catalog metadata for the fact, supplier, prediction, governance, overdue and overview objects. The Free Edition warehouse was stopped. SQL returned “The request could not be processed by the warehouse.” The existing warehouse start request returned “Cannot create the resource, please try again later.” The specific cause was unavailable. The [Databricks connector](https://docs.databricks.com/aws/en/partners/bi/power-bi-desktop) requires a usable endpoint and Power BI authentication. DirectQuery, online refresh and the fresh SQL export remain unverified.

The prior enterprise Gold export reconciled exactly to the pinned overview, supplier and order-month controls. Desktop imported it successfully. Microsoft JSON schemas validated 101 files. All six pages rendered. The captures linked above are local Desktop canvases. Tested navigator, drill-through, Back, reset, the Europe slicer and a procurement tooltip. The saved PBIX contains six pages, 89 visual containers including navigation and text, and an embedded model. Verified the executive page as the saved start page and cleared the drill-through selection before saving.

| Read-only Desktop DAX check | Result |
|---|---:|
| Suppliers / order lines | 125 / 10,000 |
| Order commitment / invoice balance | $416,289,569.772067 / $48,892,882.103484 |
| Unit fill / due lines on time / defects | 98.16% / 76.66% / 8.19% |
| Unreceived commitment across all lines | $7,524,462.066365 |
| Open overdue lines / affected suppliers / units pending | 28 / 23 / 15,147 |
| Overdue commitment | $739,293.760183 |
| Europe outstanding | $19,133,991.555492 |
| Top five share / December spend change | 6.585626% / −4.296581% |
| Suppliers with defect rate ≥ 10% | 48 |
| Scored / unscored / alerts | 22 / 103 / 22 |
| Coverage / alert share among scored | 17.60% / 100% |
| SUP000047 overdue / probability | $33,491.87 / blank |

The model's historical ROC AUC of 0.544678 on 72 cases and policy loss of 36 versus 33 for universal review make automatic escalation inappropriate. The available summaries cannot support supplier-level monthly drill-down, shipment event histories or recalculating weighted delivery and defect rates under arbitrary filters. Service publishing, gateway configuration, row-level security and scheduled refresh were outside this local release.
