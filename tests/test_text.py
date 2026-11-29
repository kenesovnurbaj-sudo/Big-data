import re

import numpy as np
import pytest

from newslens.search_core import l2_normalize, partition_topk, precision_at_k, topk_indices
from newslens.text import (CLEAN_RULES, LABELS, _java_replacement, build_text, clean_text,
                           extract_source, normalize_text, tokenize)

# Real AG News raw strings (artifacts included)
RAW_DESC = ("Reuters - Short-sellers, Wall Street's dwindling\\band of ultra-cynics, "
            "are seeing green again.")
RAW_ENTITY = "Oil prices hit #36;46 a barrel; it#39;s a record &lt;b&gt;today&lt;/b&gt;"
RAW_URL = "Read more at http://www.reuters.com/x?id=1 now"


def test_backslash_marker_becomes_space():
    assert clean_text(RAW_DESC) == ("Reuters - Short-sellers, Wall Street's dwindling band of "
                                    "ultra-cynics, are seeing green again.")


def test_entities_and_tags():
    assert clean_text(RAW_ENTITY) == "Oil prices hit $46 a barrel; it's a record today"


def test_urls_removed_and_whitespace_collapsed():
    assert clean_text(RAW_URL) == "Read more at now"


def test_normalize_is_lowercase_alnum():
    assert normalize_text("Apple's NEW A.I. chip!!") == "apple s new a i chip"
    assert re.fullmatch(r"[a-z0-9 ]*", normalize_text(RAW_ENTITY))


def test_empty_inputs():
    assert clean_text(None) == "" and normalize_text("") == "" and tokenize(None) == []


def test_tokenize_drops_stopwords_and_single_chars():
    assert tokenize("The AI chip is a new GPU") == ["ai", "chip", "gpu"]


def test_source_extraction():
    assert extract_source("Wall St. Bears Claw Back (Reuters)", "x") == "Reuters"
    assert extract_source("No source here", "AFP - Something happened") == "AFP"
    assert extract_source("plain", "plain text") == "unknown"


def test_build_text():
    assert build_text("Title", "Body") == "Title. Body"
    assert build_text("", "Body") == "Body"


def test_labels_order_matches_ag_news_class_index():
    assert LABELS == ["World", "Sports", "Business", "Sci/Tech"]


@pytest.mark.parametrize("pattern,_", CLEAN_RULES)
def test_rules_are_valid_regex(pattern, _):
    re.compile(pattern)          # Java and Python share these simple constructs


def test_java_replacement_escapes_dollar_and_backslash():
    assert _java_replacement("$") == "\\$"
    assert _java_replacement("\\") == "\\\\"


# ---------------------------------------------------------------- retrieval
def test_topk_indices_sorted():
    s = np.array([0.1, 0.9, 0.5, 0.7])
    assert topk_indices(s, 2).tolist() == [1, 3]
    assert topk_indices(s, 10).tolist() == [1, 3, 2, 0]


def test_partition_topk_matches_bruteforce():
    rng = np.random.default_rng(0)
    E, Q = l2_normalize(rng.normal(size=(50, 8))), l2_normalize(rng.normal(size=(4, 8)))
    idx, sc = partition_topk(E, Q, 5)
    brute = np.argsort(-(Q @ E.T), axis=1)[:, :5]
    assert (idx == brute).all()
    assert np.all(np.diff(sc, axis=1) <= 1e-7)


def test_partition_topk_small_partition():
    E = l2_normalize(np.eye(3))
    idx, _ = partition_topk(E, E[:1], 5)
    assert idx.shape == (1, 3) and idx[0, 0] == 0


def test_precision_at_k_counts_missing_as_irrelevant():
    assert precision_at_k(["a", "a", "b"], "a", 5) == 0.4
    assert precision_at_k([], "a", 5) == 0.0


def test_l2_normalize_handles_zero_rows():
    m = l2_normalize(np.array([[3.0, 4.0], [0.0, 0.0]]))
    assert np.allclose(m[0], [0.6, 0.8]) and np.allclose(m[1], [0, 0])
