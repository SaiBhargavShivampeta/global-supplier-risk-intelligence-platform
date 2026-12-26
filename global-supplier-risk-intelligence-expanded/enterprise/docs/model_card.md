# Model card | 30-day supplier delivery review

**Release decision** — human review of synthetic cases only. Unity Catalog version 2 holds the logistic regression scored during the native batch. The history model is an offline challenger. Operational users should start with confirmed overdue commitments.

## Decision and data

For each monthly decision, include suppliers with at least three known order lines due in the next 30 days. Predict whether at least 20% will miss complete delivery by their promise. Labels wait another 14 days for receipts. The scoring cohort covers 22 of 125 suppliers. Never infer low risk from an absent score.

The fixed 426-row Delta panel has 144 positives in 238 training examples, 15 in 32 calibration cases, 17 in 29 selection cases, 39 in 72 historical test cases and 22 unlabelled scores. The original split discards intermediate validation dates for calibration separation. Positives represent 60.5% of training and 54.2% of test cases. Severe class imbalance does not explain the all-alert outcome. The three-to-one missed-risk penalty and limited separation make broad review attractive.

## Methods and leakage controls

Notebook 06 selects on validation average precision and Brier loss. Its calibrated logistic model flagged 71 of 72 test observations and all 22 scored suppliers. Source variables must be received and effective before prediction. The simulator samples supplier delay tendencies separately from exposure. Hidden generator parameters never enter scoring.

Run `python src/decision_review.py --warehouse de916a4eff062023` from enterprise using profile supplier-risk. The audit reads dataset version 1 and reconstructs decisions from the fixed Silver event views. Revalidate the views against version 1 before reuse after a refresh. It checks one-to-one keys and due counts. The training-only single-feature AUC was 0.604 for recent late rate, 0.579 for late count, 0.575 for defect rate and 0.468 for exposure. These directional associations do not establish causality.

The challenger estimates a supplier's late probability with a Beta(1,3) prior, a weak assumption equivalent to one miss in four observations. It uses all prior lines due more than 14 days ago and counts known completed deliveries. A beta-binomial calculation gives the chance that the remaining unresolved orders reach the threshold. One miss triggers the label for five due orders and two are required for six. This approach assumes future orders have similar delay probabilities. It may miss a sudden supplier disruption.

Seven expanding monthly validation windows produced 170 out-of-time estimates after 100 mature examples were available. Each fit excludes labels younger than 44 days. The audit reuses the original calibration and selection months as part of development. Sigmoid calibration uses only these rolling predictions. Final logistic fits pool the original training, calibration and selection sets. The 72 historical cases have already been examined. They provide exploratory comparisons only.

## Results

| Policy on 72 historical cases | Average precision | ROC AUC | Brier loss | False alarms / misses | Loss |
|---|---:|---:|---:|---:|---:|
| Existing scored model, threshold 0.35435 | .5957 | .5447 | .2497 | 33 / 1 | 36 |
| Pooled logistic | .6229 | .5633 | .2531 | 33 / 0 | 33 |
| Pooled logistic with sigmoid | .6229 | .5633 | .2477 | 33 / 0 | 33 |
| History model | .6399 | .6255 | .2403 | 28 / 2 | 34 |
| History model with sigmoid | .6399 | .6255 | .2327 | 32 / 0 | 32 |

Loss = false alarms + 3 × missed cases. At calibrated probabilities this yields a decision threshold of 1/4, used for the four challengers. Reviewing everyone costs 33, reviewing nobody 117, and flagging a recent late rate of at least 20% costs 64. The uncalibrated history model scored 19 of 22 above the threshold. Those estimates did not replace the dashboard scores.

The strongest apparent improvement saves one false alarm against universal review. Mean calibrated history probability was .5867 versus .5417 observed. Across rolling development windows the raw history model had AUC .6621 and loss 88 against universal review loss 72. At a hypothetical monthly review limit of 25% rounded up, it caught 33 positives in 45 development reviews, then 12 in 19 historical test reviews. Logistic caught 13 of 19 and a tied prior sorted by supplier ID happened to catch 14. Small cohorts and repeated suppliers limit precision.

**Promotion criteria** — agree review capacity and costs with procurement, freeze the threshold and dates, collect new representative mature outcomes, compare costs and precision at capacity over multiple future periods, and quantify uncertainty by supplier. Require useful improvement over simple policies and stable calibration. Current feature drift checks are low sample. Do not auto-escalate or penalize suppliers.
