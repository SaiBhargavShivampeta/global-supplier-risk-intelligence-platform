import json
from pathlib import Path
import sys
import tempfile
import unittest
import numpy as np
import pandas as pd

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from decision_review import history_probability, rank_at_capacity
from export_review import render


class DecisionTests(unittest.TestCase):
    def test_target_step_and_complete_orders(self):
        frame=pd.DataFrame(dict(due=[5,6,6],known_due_next_30d=[5,6,6],
                               unresolved=[1,1,0],past=[0,0,0],missed=[0,0,0]))
        np.testing.assert_allclose(history_probability(frame),[.25,0,0],atol=1e-12)
        with self.assertRaises(ValueError):
            history_probability(frame.assign(missed=1))

    def test_no_outcome_dependency(self):
        frame=pd.DataFrame(dict(due=[4,4],known_due_next_30d=[4,4],
                               unresolved=[4,4],past=[20,20],missed=[1,15]))
        p=history_probability(frame)
        self.assertLess(p[0],p[1])
        np.testing.assert_equal(p,history_probability(frame.assign(risk_label=1,label_late_lines=4)))

    def test_monthly_capacity_and_ties(self):
        df=pd.DataFrame(dict(supplier_id=list("BACDEB"),prediction_at=[1]*5+[2]))
        self.assertEqual(rank_at_capacity(df,[.1,.1,.9,.1,.1,.2]).tolist(),
                         [False,True,True,False,False,True])

    def test_report_escapes_script_end(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"demo.html"
            render({"label":"</script><script>alert(1)</script>"},path)
            text=path.read_text(encoding="utf8")
            self.assertEqual(text.count("</script>"),1)
            self.assertNotIn("__DATA__",text)
