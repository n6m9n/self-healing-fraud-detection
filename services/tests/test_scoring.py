import joblib
import pytest
from sklearn.linear_model import LogisticRegression

from app.features import FEATURE_NAMES
from app.scoring import Scorer, decide


def test_decide_thresholds():
    assert decide(None) == "allow"  # cold start: no model yet
    assert decide(0.1) == "allow"
    assert decide(0.60) == "review"
    assert decide(0.89) == "review"
    assert decide(0.90) == "block"
    assert decide(0.99) == "block"


def test_scorer_without_model_allows_everything(tmp_path):
    scorer = Scorer(model_path=str(tmp_path / "missing.joblib"))
    assert scorer.version is None
    assert scorer.score_batch([{n: 0.0 for n in FEATURE_NAMES}]) == [None]


@pytest.fixture
def model_path(tmp_path):
    X = [[0.0] * len(FEATURE_NAMES), [1000.0] * len(FEATURE_NAMES)] * 20
    y = [False, True] * 20
    model = LogisticRegression().fit(X, y)
    path = tmp_path / "model.joblib"
    joblib.dump({"model": model, "feature_names": FEATURE_NAMES, "version": "vtest"}, path)
    return str(path)


def test_scorer_loads_and_scores(model_path):
    scorer = Scorer(model_path=model_path)
    assert scorer.version == "vtest"
    low, high = scorer.score_batch([
        {n: 0.0 for n in FEATURE_NAMES},
        {n: 1000.0 for n in FEATURE_NAMES},
    ])
    assert low < 0.5 < high


def test_scorer_hot_reloads_on_mtime_change(model_path, monkeypatch):
    scorer = Scorer(model_path=model_path)
    bundle = joblib.load(model_path)
    bundle["version"] = "vnext"
    joblib.dump(bundle, model_path)
    import os
    os.utime(model_path, (0, 9999999999))
    monkeypatch.setattr("app.scoring._RELOAD_CHECK_S", 0.0)
    scorer.score_batch([{n: 0.0 for n in FEATURE_NAMES}])
    assert scorer.version == "vnext"
