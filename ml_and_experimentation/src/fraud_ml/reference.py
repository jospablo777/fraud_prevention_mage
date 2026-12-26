"""The recipes on real payments, as a check that they work outside the simulation.

The real columns are principal components, so there are no features to compute and no reasons
to give. What remains to compare is how well each recipe ranks the fraud, and how hard the
simulated fraud is next to the real one.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
from catboost import CatBoostClassifier, Pool
from interpret.glassbox import ExplainableBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from fraud_ml import paths
from fraud_ml.costs import CostPolicy
from fraud_ml.evaluate import evaluate, reliability
from fraud_ml.files import write_json
from fraud_ml.recipes import SEED
from fraud_ml.ulb import SHA256, Split, load, split_by_time


def reference(data: Path) -> None:
    policy, split = CostPolicy(), split_by_time(load(data))
    test = split.test
    report: dict[str, Any] = {
        "source": {"sha256": SHA256},
        "hours": {name: getattr(split, name).summary() for name in Split.__slots__},
        "policy": {"review_cost": policy.review_cost, "fraud_fee": policy.fraud_fee},
        "candidates": {},
    }
    for name, model in {
        "logistic_regression": _logistic_regression(split),
        "version_1": _trees(split, eval_metric="AUC", auto_class_weights="Balanced"),
        "boosted_trees": _trees(split, eval_metric="Logloss"),
        "scorecard": _scorecard(split),
    }.items():
        tuning = model.predict_proba(split.validation.features)[:, 1]
        probability = model.predict_proba(test.features)[:, 1]
        # Version 1 has weighted classes, so its scores are no probabilities and only a
        # tuned cutoff makes its alerts comparable.
        cutoff = policy.best_cutoff(split.validation.is_fraud, split.validation.amount, tuning)
        report["candidates"][name] = {
            rule: evaluate(test.is_fraud, test.amount, probability, alerts, policy)
            for rule, alerts in {
                "tuned_cutoff": probability > cutoff,
                "expected_loss": policy.alerts(probability, test.amount),
            }.items()
        } | {"reliability": reliability(test.is_fraud, probability)}
    report["without_alerts"] = round(float(np.sum(test.amount[test.is_fraud] + policy.fraud_fee)))
    write_json(paths.REPORTS / "real_payments.json", report)
    shown = ("average_precision", "average_precision_95", "alerts", "precision", "recall", "cost")
    for name, rules in report["candidates"].items():
        print(name, json.dumps({fact: rules["expected_loss"][fact] for fact in shown}))


def _logistic_regression(split: Split) -> Any:
    model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
    return model.fit(split.train.features, split.train.is_fraud)


def _scorecard(split: Split) -> Any:
    model = ExplainableBoostingClassifier(
        interactions=8, max_bins=256, outer_bags=8, n_jobs=-2, random_state=SEED
    )
    return model.fit(split.train.features, split.train.is_fraud.astype(int))


def _trees(split: Split, **settings: Any) -> Any:
    """Trees that stop growing when the validation hours stop improving."""
    model = CatBoostClassifier(
        iterations=3000,
        learning_rate=0.05,
        depth=6,
        early_stopping_rounds=200,
        random_seed=SEED,
        thread_count=8,
        allow_writing_files=False,
        verbose=False,
        **settings,
    )
    return model.fit(
        Pool(split.train.features, split.train.is_fraud),
        eval_set=Pool(split.validation.features, split.validation.is_fraud),
        use_best_model=True,
    )
