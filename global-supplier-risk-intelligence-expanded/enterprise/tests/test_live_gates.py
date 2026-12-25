"""Negative tests for the acceptance checks. These never invoke the CLI."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import verify_workspace as verify


class GateTests(unittest.TestCase):
    def test_replay_requires_current_report(self):
        run = dict(start_time=8, end_time=12)
        report = [dict(stage=s, completed="10", stream_new_rows="0", cdf_new_rows="0",
                       physical_rows="21792", canonical_keys="21756", shipment_keys="10975")
                  for s in ("first_arrival_cohort", "second_arrival_cohort", "replay_no_new_data")]
        verify.check_replay(report, run)
        for change in (dict(stage="unknown"), dict(completed="7"), dict(cdf_new_rows="1"),
                       dict(stream_new_rows="1"), dict(canonical_keys="21755")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify.check_replay([dict(report[0], **change), *report[1:]], run)

    def test_same_volume_different_outcomes(self):
        verify.check_baseline(verify.BASELINE)
        with self.assertRaises(ValueError):
            verify.check_baseline(dict(verify.BASELINE, accepted=64069, duplicates=87))

    def test_policy_loss(self):
        m = dict(test_tn=0, test_fp=33, test_fn=1, test_tp=38, test_rows=72, test_policy_cost=36)
        self.assertEqual(verify.policy_comparison(m), dict(model=36, alert_all=33, alert_none=117))
        with self.assertRaises(ValueError):
            verify.policy_comparison(dict(m, test_policy_cost=33))

    @patch.object(verify, "cli")
    def test_failed_task(self, cli):
        cli.return_value = dict(job_id=576994140254504, state=dict(life_cycle_state="TERMINATED",
                                result_state="SUCCESS"), tasks=[dict(task_key="incremental_logistics",
                                state=dict(result_state="FAILED"))])
        with patch("builtins.print"), self.assertRaises(ValueError):
            verify.check_run(1)
