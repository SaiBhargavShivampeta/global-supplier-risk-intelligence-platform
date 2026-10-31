# Power BI Desktop report walkthrough

The repo includes **CSV data and DAX definitions, not a compiled `.pbix`**. Power BI Desktop on Windows is required to author and save the report. For a quick demo, import `powerbi/sample_data/DimSupplier.csv`, `FactOrders.csv`, and `FactSupplierMonthly.csv`. For full results run `python -m src.generate_data --rows 50000`, `python -m src.pipeline`, and `python -m src.export_powerbi` then use `data/powerbi/`.

## Setup
1. Home → Get data → Text/CSV → import DimSupplier, FactOrders, FactSupplierMonthly.
2. Power Query: set supplier_id to Whole Number, dates to Date, rates to Decimal Number, order values to Decimal Number.
3. Model view: DimSupplier[supplier_id] (one) → FactOrders[supplier_id] (many), single-direction. Add a second one-to-many relationship to FactSupplierMonthly[supplier_id].
4. Set FactOrders[order_date] to Date. Optionally import DimDate and link DimDate[Date] → FactOrders[order_date]. For a monthly fact, either create a MonthStart date in Power Query or use the month string directly as a slicer; do not link a daily date directly to the month text.
5. Modeling → New measure: paste each named line from `measures.dax` one at a time. Format percent measures as percentages (1 decimal).
6. Save as `Global_Supplier_Risk_Dashboard.pbix` locally. A real `.pbix` can be committed manually if desired; `.pbix` is ignored in Git by default.

## Four report pages
**01 Executive Overview** — KPI cards: Supplier Count, Total Orders, Total Spend, Defect Rate %, Late Delivery %; bar chart by region; slicers for region, category.

**02 Supplier Risk Analysis** — bar chart top 15 risk scores by supplier; risk level donut chart from supplier-month fact (clearly labeled supplier-month counts); table for risk score, defect rate, late rate and exposure index; slicers for month and region. To show a count of *latest* high-risk suppliers, create a latest-period table or DAX logic to isolate each supplier's latest monthly row instead of using all-period counts.

**03 Quality & Defects** — line chart of defective units / total units over time (use a date table or month-start field); stacked columns by supplier category; quality metrics table.

**04 Delivery Performance** — on-time delivery KPI, late-order trend by month, average delay in days, regional comparison and order-level drill-through.

## Demo checks
- Verify Total Orders matches the imported FactOrders row count.
- Verify Defective Units <= Total Units.
- Verify Defect Rate % = defective/total (weighted over units), not mean of order-level percentages.
- Verify relationships prevent multiplying rows when combining supplier dimension and facts.
- Highlight synthetic-data disclaimer on the report title page.
