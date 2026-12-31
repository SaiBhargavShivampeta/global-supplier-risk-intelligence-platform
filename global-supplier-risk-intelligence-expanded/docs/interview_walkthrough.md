# Five-minute honest demonstration

Earlier local prototype. See the [enterprise case study](../enterprise/docs/case_study.md) and [current release evidence](../enterprise/docs/acceptance.md) for the Databricks project.

**30 seconds — business problem:** “I built a synthetic-data portfolio prototype to prioritize suppliers by quality, delivery, and exposure risk.”

**60 seconds — ingestion:** show ADF reference pipeline and describe expected orchestration. Explicitly state cloud configuration is not deployed.

**90 seconds — transformation:** show silver PySpark validation and gold monthly aggregations. Explain row grain, duplicates, zero denominators and nulls.

**60 seconds — scoring:** show `src/scoring.py`; explain normalized components, weights, clipping, thresholds and tradeoffs.

**60 seconds — model:** show temporal train/test in `src/model.py`, baseline and metrics. Explain why synthetic metrics are not business evidence.

**60 seconds — reporting:** load sample CSVs in Power BI or show Streamlit; focus on which suppliers need investigation, not a claim that defects have been causally diagnosed.

**If asked for Azure access:** “This Azure example is a reference implementation and local prototype, not an active cloud deployment. I can explain the configuration required for a production environment.”
