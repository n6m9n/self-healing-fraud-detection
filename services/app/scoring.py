"""Model loading and decisioning.

The trained model lives on a shared volume as a joblib bundle
{model, feature_names, version}. Workers poll the file's mtime and hot-reload
when the trainer publishes a new version — no restart needed. Until a first
model exists, everything is allowed with a NULL score (cold start: the
pipeline collects training data before it can judge).
"""

import os
import time

import joblib

from . import metrics
from .features import FEATURE_NAMES
from .logging_setup import get_logger

log = get_logger("scoring")

BLOCK_THRESHOLD = float(os.getenv("BLOCK_THRESHOLD", "0.90"))
REVIEW_THRESHOLD = float(os.getenv("REVIEW_THRESHOLD", "0.60"))
MODEL_PATH = os.getenv("MODEL_PATH", "/models/model.joblib")
_RELOAD_CHECK_S = 15.0


def decide(score: float | None) -> str:
    if score is None:
        return "allow"
    if score >= BLOCK_THRESHOLD:
        return "block"
    if score >= REVIEW_THRESHOLD:
        return "review"
    return "allow"


class Scorer:
    def __init__(self, model_path: str = MODEL_PATH):
        self._path = model_path
        self._model = None
        self._feature_names = FEATURE_NAMES
        self.version: str | None = None
        self._mtime = 0.0
        self._last_check = 0.0
        self._maybe_reload(force=True)

    def _maybe_reload(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_check < _RELOAD_CHECK_S:
            return
        self._last_check = now
        try:
            mtime = os.path.getmtime(self._path)
        except OSError:
            return  # no model published yet
        if mtime == self._mtime:
            return
        bundle = joblib.load(self._path)
        self._model = bundle["model"]
        self._feature_names = bundle["feature_names"]
        self._mtime = mtime
        old, self.version = self.version, bundle["version"]
        metrics.MODEL_VERSION.clear()
        metrics.MODEL_VERSION.labels(version=self.version).set(1)
        log.info("model loaded", extra={"version": self.version, "replaced": old})

    def score_batch(self, feature_dicts: list[dict[str, float]]) -> list[float | None]:
        """Fraud probability per transaction; None while no model is live."""
        self._maybe_reload()
        if self._model is None:
            return [None] * len(feature_dicts)
        X = [[f[name] for name in self._feature_names] for f in feature_dicts]
        return [float(p) for p in self._model.predict_proba(X)[:, 1]]
