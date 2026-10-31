from src.generate_data import build
from src.pipeline import run

def test_end_to_end(tmp_path,monkeypatch):
 import src.generate_data as gen
 import src.pipeline as pl
 monkeypatch.setattr(gen,'RAW',tmp_path/'raw')
 monkeypatch.setattr(pl,'RAW',tmp_path/'raw')
 monkeypatch.setattr(pl,'PROCESSED',tmp_path/'processed')
 build(rows=1000,suppliers=12)
 monthly,latest=run()
 assert len(monthly)>12
 assert len(latest)==12
 assert latest.risk_score.between(0,100).all()
