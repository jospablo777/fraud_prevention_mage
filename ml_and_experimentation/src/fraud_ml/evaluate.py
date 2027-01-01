"""Metrics on payments the model has not seen, with bootstrap intervals.

Fraud is rare, so the curve of precision and recall says more than the one behind the ROC AUC: Saito
and Rehmsmeier (2015), The Precision-Recall Plot Is More Informative than the ROC Plot When
Evaluating Binary Classifiers on Imbalanced Datasets, https://doi.org/10.1371/journal.pone.0118432
"""

from __future__ import annotations

from typing import Any

import numpy as np
from sklearn.metrics import brier_score_loss, log_loss, precision_recall_curve, roc_auc_score

from fraud_ml.costs import CostPolicy

REPLICATES = 500
BLOCK = 20  # replicates computed at once: 20 x 660,000 payments take 100 MB


def average_precision(
    is_fraud: np.ndarray, probability: np.ndarray, weights: np.ndarray | None = None
) -> np.ndarray:
    """Average precision of each row of `weights` (replicates x payments)."""
    order = np.argsort(-probability, kind="stable")
    ranked, positive = probability[order], is_fraud[order].astype(np.float64)
    weighted = np.ones((1, len(order))) if weights is None else weights[:, order]
    last_of_tie = np.r_[ranked[1:] != ranked[:-1], True]
    hits = np.cumsum(weighted * positive, axis=1)[:, last_of_tie]
    seen = np.cumsum(weighted, axis=1)[:, last_of_tie]
    precision = np.divide(hits, seen, out=np.zeros_like(hits), where=seen > 0)
    gained = np.diff(hits, axis=1, prepend=0.0)
    return (gained * precision).sum(axis=1) / hits[:, -1]


def interval(values: np.ndarray) -> list[float]:
    return [round(float(v), 4) for v in np.percentile(values, [2.5, 97.5])]


def evaluate(
    is_fraud: np.ndarray,
    amount: np.ndarray,
    probability: np.ndarray,
    alerts: np.ndarray,
    policy: CostPolicy,
    cards: np.ndarray | None = None,
) -> dict[str, Any]:
    """Ranking, calibration and the outcome of the alerts, with 95% intervals.

    The payments of an attack resemble each other, so the bootstrap draws whole cards (Field and
    Welsh 2007, Bootstrapping clustered data, https://doi.org/10.1111/j.1467-9868.2007.00593.x).
    The real payments do not say which card made them. There it draws single payments.
    """
    losses = policy.losses(is_fraud, amount, alerts)
    rng = np.random.default_rng(0)
    if cards is None:
        group, groups = np.arange(len(is_fraud)), len(is_fraud)
    else:
        _, group = np.unique(cards, return_inverse=True)
        groups = int(group.max()) + 1
    precision, recall, cost, ranking = [], [], [], []
    for _ in range(REPLICATES // BLOCK):
        drawn = rng.multinomial(groups, np.full(groups, 1 / groups), size=BLOCK)
        weights = drawn.astype(np.float64)[:, group]
        caught = weights @ (alerts & is_fraud)
        ranking.append(average_precision(is_fraud, probability, weights))
        precision.append(caught / np.maximum(weights @ alerts, 1))
        recall.append(caught / (weights @ is_fraud))
        cost.append(weights @ losses)
    caught = int((alerts & is_fraud).sum())
    return {
        "average_precision": round(float(average_precision(is_fraud, probability)[0]), 4),
        "average_precision_95": interval(np.concatenate(ranking)),
        "roc_auc": round(float(roc_auc_score(is_fraud, probability)), 4),
        "brier": float(f"{brier_score_loss(is_fraud, probability):.3e}"),
        "log_loss": float(f"{log_loss(is_fraud, probability):.3e}"),
        "mean_probability": float(f"{probability.mean():.3e}"),
        "fraud_share": float(f"{is_fraud.mean():.3e}"),
        "alerts": int(alerts.sum()),
        "precision": round(caught / max(int(alerts.sum()), 1), 4),
        "precision_95": interval(np.concatenate(precision)),
        "recall": round(caught / int(is_fraud.sum()), 4),
        "recall_95": interval(np.concatenate(recall)),
        "cost": round(float(losses.sum())),
        "cost_95": [round(v) for v in interval(np.concatenate(cost))],
    }


def reliability(is_fraud: np.ndarray, probability: np.ndarray) -> list[dict[str, float | int]]:
    """Predicted against observed share of fraud, by band of predicted probability."""
    edges = np.array([0.0003, 0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 0.6, 0.9])
    band = np.digitize(probability, edges)
    return [
        {
            "payments": int((band == b).sum()),
            "fraud": int(is_fraud[band == b].sum()),
            "predicted": float(f"{probability[band == b].mean():.4g}"),
            "observed": float(f"{is_fraud[band == b].mean():.4g}"),
        }
        for b in range(len(edges) + 1)
        if (band == b).any()
    ]


def curve(is_fraud: np.ndarray, probability: np.ndarray, points: int = 200) -> dict[str, list]:
    """Precision-recall curve thinned to steps a chart can show."""
    precision, recall, _ = precision_recall_curve(is_fraud, probability)
    grid = np.linspace(0, 1, points + 1)
    best = [float(precision[recall >= r].max()) for r in grid]
    return {"recall": [round(float(r), 4) for r in grid], "precision": [round(p, 4) for p in best]}
