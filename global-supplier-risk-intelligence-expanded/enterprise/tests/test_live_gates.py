"""Negative tests for the acceptance checks. These never invoke the CLI."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import verify_workspace as verify


class GateTests(unittest.TestCase):
    def setUp(self):
        ids = patch.object(verify, "workspace_ids", return_value={"batch_job": 101, "stream_job": 102})
        ids.start()
        self.addCleanup(ids.stop)

    @patch.object(verify, "query")
    @patch.object(verify, "cli")
    def test_batch_requires_fresh_outputs_and_replay(self, cli, query):
        tasks = [dict(task_key=key, state={"result_state": "SUCCESS"}) for key in
                 ("bronze", "silver", "integrity", "gold", "features", "ml", "governance", "control_tower")]
        tasks[0]["notebook_task"] = {"base_parameters": {"snapshot_id": "fixed"}}
        cli.return_value = dict(job_id=101, state=dict(result_state="SUCCESS"),
                                start_time=1, end_time=10, tasks=tasks)
        audit = dict(snapshot_id="fixed", total_files="128", new_files="0", skipped_files="128",
                     inserted_records="0", skipped_records="64213", expected_records="64213", status="SUCCESS")
        scores = dict(scores="22", runs="1")
        query.side_effect = [([audit], 1), ([scores], 1)]
        with patch("builtins.print"):
            verify.check_batch("test", 1)
        for results in ([([audit], 1), ([], 1)], [([dict(audit, inserted_records="1")], 1)],
                        [([audit, audit], 1)]):
            query.side_effect = results
            with self.assertRaises(ValueError):
                verify.check_batch("test", 1)
        tasks.pop()
        with self.assertRaises(ValueError):
            verify.check_batch("test", 1)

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
        cli.return_value = dict(job_id=102, state=dict(life_cycle_state="TERMINATED",
                                result_state="SUCCESS"), tasks=[dict(task_key="incremental_logistics",
                                state=dict(result_state="FAILED"))])
        with patch("builtins.print"), self.assertRaises(ValueError):
            verify.check_run(1)
