# Synthetic next-month risk classifier — model card

Earlier local prototype. See the [enterprise case study](../enterprise/docs/case_study.md) and [current release evidence](../enterprise/docs/acceptance.md) for the Databricks project.

**Intended use:** demonstrate feature engineering, temporal validation and classification on simulated supplier histories. Not for real procurement decisions.

**Target:** next calendar month's **high risk** label (score >= 70) based on *next-month* simulated operational metrics.

**Features:** current-month defect rate, late rate, average delay days, exposure index, order count, spend. No future features are fed to the model.

**Split:** earliest 75% of month periods for training; latest 25% for holdout. A given supplier can appear in both partitions but at different dates (appropriate for forecasting a known supplier). This evaluation does not test generalization to unseen suppliers.

**Estimator:** median imputation, RandomForestClassifier (fixed random seed; class-weighted). Metrics: per-class precision, recall, F1, confusion matrix; ROC AUC if both classes exist in test.

**Limits:** synthetic supplier behavior, synthetic outcomes, no real human review, no production calibration, no fairness audit. Rule weights, risk thresholds, and simulation parameters are chosen for demonstration. Model may overfit persistent simulated supplier identities.
