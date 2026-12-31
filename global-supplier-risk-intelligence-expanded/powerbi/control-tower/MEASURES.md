# Measure catalog

All figures use the existing synthetic enterprise release. Dollar figures use USD at the conversion basis in Gold. Cards may abbreviate units. Tables retain their numeric formats. Blank probability means no prediction.

## Reading the measures

- **Supplier** filters by current supplier attributes. Lines are individual purchase order lines. Pending receipt covers all unreceived commitments. Outstanding covers invoiced value less amounts paid at invoice issue FX. Neither indicates a late payment.
- **Supplier rates** are returned only for one supplier. The numerator for on-time service is due lines delivered completely by the promised time. Its denominator is all due lines. Defects use defective units over inspected units. These rates come from Gold and cannot be summed. The 10% review threshold is an illustrative prompt.
- **Portfolio** reads rates from the one-row overview, including unit fill of 7,420,427 delivered over 7,559,730 ordered. Gold stores percentage points. DAX divides by 100 before percent formatting. The underlying due and inspection counts are unavailable in the view.
- **Cohort** uses order month, independent of supplier selection. Monthly rates require exactly one month. Change compares committed USD with the preceding month in the complete 24-month series. January 2024 has no predecessor.
- **Overdue** counts only open overdue lines. Suppliers due counts their distinct supplier keys. Review per line is the remaining commitment divided by overdue lines. Empty selections can return blank.
- **Coverage** divides nonblank scores by all selected suppliers. Alert share divides review alerts by scored suppliers. The probability is displayed only at individual supplier grain. No missing scores are converted to zero.
- **Concentration** uses the five largest commitments in scope, with supplier ID breaking ties. Share uses the total of the outer selection. Rank is dense among selected suppliers. Ranks are intended for the supplier-ID table without additional grouping.
- The historical AUC and policy loss are fixed annotations from the enterprise model card. They do not change with report filters.

## Explicit DAX definitions

### Cohort

[Monthly on time]

~~~dax
IF ( HASONEVALUE ( Cohort[Month] ), DIVIDE ( SELECTEDVALUE ( Cohort[Timely] ), 100 ) )
~~~

[Monthly defects]

~~~dax
IF ( HASONEVALUE ( Cohort[Month] ), DIVIDE ( SELECTEDVALUE ( Cohort[Defective] ), 100 ) )
~~~

[Monthly spend]

~~~dax
SUM ( Cohort[Commitment] )
~~~

[Monthly lines]

~~~dax
SUM ( Cohort[Lines] )
~~~

[Monthly overdue]

~~~dax
SUM ( Cohort[Late] )
~~~

[Prior month change]

~~~dax
VAR SelectedMonth = SELECTEDVALUE ( Cohort[Month] ) VAR PrevMonth = MAXX ( FILTER ( ALL ( Cohort ), Cohort[Month] < SelectedMonth ), Cohort[Month] ) VAR PriorValue = CALCULATE ( [Monthly spend], REMOVEFILTERS ( Cohort ), Cohort[Month] = PrevMonth ) RETURN IF ( NOT ISBLANK ( SelectedMonth ), DIVIDE ( [Monthly spend] - PriorValue, PriorValue ) )
~~~

### Overdue

[Overdue lines]

~~~dax
COUNTROWS ( Overdue )
~~~

[Units due]

~~~dax
SUM ( Overdue[Units] )
~~~

[Overdue USD]

~~~dax
SUM ( Overdue[Exposure] )
~~~

[Suppliers due]

~~~dax
DISTINCTCOUNT ( Overdue[SupplierKey] )
~~~

[Review per line]

~~~dax
DIVIDE ( [Overdue USD], [Overdue lines] )
~~~

### Portfolio

[Unit fill]

~~~dax
DIVIDE ( SELECTEDVALUE ( Portfolio[Fill] ), 100 )
~~~

[On time]

~~~dax
DIVIDE ( SELECTEDVALUE ( Portfolio[Timely] ), 100 )
~~~

[Defect rate]

~~~dax
DIVIDE ( SELECTEDVALUE ( Portfolio[Defective] ), 100 )
~~~

### Supplier

[Ordered lines]

~~~dax
SUM ( Supplier[Lines] )
~~~

[Open overdue]

~~~dax
SUM ( Supplier[Late] )
~~~

[Committed USD]

~~~dax
SUM ( Supplier[Commitment] )
~~~

[Pending receipt USD]

~~~dax
SUM ( Supplier[Unreceived] )
~~~

[Outstanding USD]

~~~dax
SUM ( Supplier[Balance] )
~~~

[Suppliers]

~~~dax
COUNTROWS ( Supplier )
~~~

[Scored]

~~~dax
COALESCE ( COUNT ( Supplier[Probability] ), 0 )
~~~

[Unscored]

~~~dax
[Suppliers] - [Scored]
~~~

[Review alerts]

~~~dax
COALESCE ( CALCULATE ( [Suppliers], KEEPFILTERS ( Supplier[Status] = "REVIEW_ALERT" ) ), 0 )
~~~

[Coverage]

~~~dax
DIVIDE ( [Scored], [Suppliers] )
~~~

[Alert share]

~~~dax
DIVIDE ( [Review alerts], [Scored] )
~~~

[Score]

~~~dax
IF ( HASONEVALUE ( Supplier[Supplier] ), SELECTEDVALUE ( Supplier[Probability] ) )
~~~

[Suppliers overdue]

~~~dax
COALESCE ( COUNTROWS ( FILTER ( Supplier, Supplier[Late] > 0 ) ), 0 )
~~~

[Spend per line]

~~~dax
DIVIDE ( [Committed USD], [Ordered lines] )
~~~

[Share of selection]

~~~dax
DIVIDE ( [Committed USD], CALCULATE ( [Committed USD], ALLSELECTED ( Supplier ) ) )
~~~

[Top five share]

~~~dax
VAR TopSuppliers = TOPN ( 5, VALUES ( Supplier[Supplier] ), [Committed USD], DESC, Supplier[Supplier], ASC ) RETURN DIVIDE ( SUMX ( TopSuppliers, [Committed USD] ), [Committed USD] )
~~~

[Spend rank]

~~~dax
IF ( ISINSCOPE ( Supplier[Supplier] ), RANKX ( ALLSELECTED ( Supplier[Supplier] ), [Committed USD], , DESC, DENSE ) )
~~~

[Inspect suppliers]

~~~dax
COALESCE ( COUNTROWS ( FILTER ( Supplier, Supplier[Defective] >= 10 ) ), 0 )
~~~

[Review priority]

~~~dax
SWITCH ( TRUE (), NOT HASONEVALUE ( Supplier[Supplier] ), BLANK (), [Open overdue] > 0, "Confirm receipt", [Supplier defects] >= 0.10, "Inspect samples", [Outstanding USD] > 0, "Check terms", "Monitor" )
~~~

[Supplier defects]

~~~dax
IF ( HASONEVALUE ( Supplier[Supplier] ), DIVIDE ( SELECTEDVALUE ( Supplier[Defective] ), 100 ) )
~~~

[Supplier on time]

~~~dax
IF ( HASONEVALUE ( Supplier[Supplier] ), DIVIDE ( SELECTEDVALUE ( Supplier[Timely] ), 100 ) )
~~~

[Scored spend]

~~~dax
CALCULATE ( [Committed USD], KEEPFILTERS ( NOT ISBLANK ( Supplier[Probability] ) ) )
~~~

[Unscored overdue]

~~~dax
CALCULATE ( [Open overdue], KEEPFILTERS ( Supplier[Status] = "NOT_SCORED" ) )
~~~
