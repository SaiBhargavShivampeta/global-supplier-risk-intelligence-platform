# Case study | Choosing the next supplier conversation

## The decision

A buyer has 10,000 order lines across 125 simulated suppliers. Which issues need direct follow-up today? A high fill rate can hide delays, while a large invoice balance alone says little about delinquency.

Across 24 months, suppliers delivered 7,420,427 of 7,559,730 ordered units. Unit fill was 98.16%, while only 76.66% of due lines were complete by the promised time. Defects accounted for 8.19% of inspected units. Commitments reached $416.29 million and outstanding invoices reached $48.89 million.

## Working through the dashboard

1. Compare the monthly on-time and defect trends. Keep the unit and line denominators separate.
2. Select Europe to review $19,133,992 outstanding across 35 suppliers. Check terms and invoice issues with finance before escalation.
3. Reset, then select overdue lines. Of the 28 open overdue lines, nine are in North America. The highest count belongs to synthetic supplier SUP000047. Its three open lines are worth about $33,491 in unreceived commitments. Ask logistics for receipt confirmation and replacement dates.
4. Sort by defects and investigate inspection samples. The 10% review trigger is illustrative. The sample size and product mix matter.
5. Compare the 22 scored suppliers with the 103 outside the model cohort. SUP000047 has no prediction. A buyer who works only from the model queue would overlook it.

No intervention or savings were measured. A useful pilot would log review time, avoided delays, confirmed problems and false alarms per buyer hour.

## Interview preparation

**What makes the pipeline replayable?** File identity and row position preserve physical events. A checkpoint records what Spark has read. The downstream cursor advances after both merges. The drill replayed the same change window without increasing the row count.

**How do you avoid seeing the future?** Filter orders, receipts, inspections and supplier changes by occurrence and receipt time. Allow the outcome window to mature before training. A correction received tomorrow can revise reporting while remaining unavailable to yesterday's prediction.

**What did the scale test prove?** The file test wrote distinct JSON lines and measured parsing and Delta persistence. Its timer excludes fixture preparation and validation. It covered a single order schema, so the result does not establish end-to-end throughput for six real systems.

**Why keep the model advisory?** The registered model reproduced every stored score. Its policy missed one positive and flagged every negative. The challenger improved average precision, but its advantage against reviewing everyone was one false alert on previously examined data.

**What would you change for production?** Collect prospective outcomes, isolate deployment ownership, test reader permissions and rehearse coordinated recovery. Record service targets and measure repeated cold starts, concurrent users and end-to-end cost.
