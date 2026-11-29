"""Pure-NumPy retrieval primitives (no Spark import), unit-tested in tests/."""
from __future__ import annotations

import numpy as np


def l2_normalize(m: np.ndarray) -> np.ndarray:
    m = np.asarray(m, dtype=np.float32)
    norms = np.linalg.norm(m, axis=-1, keepdims=True)
    norms[norms == 0] = 1.0
    return m / norms


def topk_indices(scores: np.ndarray, k: int) -> np.ndarray:
    """Indices of the k largest scores, sorted descending (1-D input)."""
    k = min(k, scores.shape[0])
    if k <= 0:
        return np.empty(0, dtype=np.int64)
    part = np.argpartition(-scores, k - 1)[:k]
    return part[np.argsort(-scores[part], kind="stable")]


def partition_topk(E: np.ndarray, Q: np.ndarray, k: int) -> tuple[np.ndarray, np.ndarray]:
    """Local top-k for many queries at once on one data partition.
    E: (n, d) corpus vectors, Q: (q, d) query vectors (both L2-normalised).
    Returns (idx, scores) with shape (q, k') where k' = min(k, n), best first."""
    S = Q @ E.T                                   # (q, n) cosine similarities
    kk = min(k, E.shape[0])
    part = np.argpartition(-S, kk - 1, axis=1)[:, :kk]
    part_scores = np.take_along_axis(S, part, axis=1)
    order = np.argsort(-part_scores, axis=1, kind="stable")
    return np.take_along_axis(part, order, axis=1), np.take_along_axis(part_scores, order, axis=1)


def precision_at_k(retrieved_labels, query_label, k: int) -> float:
    """Fraction of the k slots holding a relevant (same-label) result;
    missing results (fewer than k returned) count as non-relevant."""
    hits = sum(1 for lab in list(retrieved_labels)[:k] if lab == query_label)
    return hits / k
