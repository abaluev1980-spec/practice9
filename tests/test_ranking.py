import numpy as np
import pytest
from scipy import sparse

from pipeline import store
from pipeline.contracts import SchemaError, validate_metrics, validate_recommendations
from pipeline.ranking import calculate, item_similarity, ranking_metrics, recommend_matrix
from pipeline.transform import normalize


def test_metrics_known_answer_and_duplicate_hit():
    metric = ranking_metrics([7, 7, 8], {7, 8}, 3)
    assert metric["precision"] == pytest.approx(2 / 3)
    assert metric["recall"] == 1
    assert metric["map"] == pytest.approx((1 + 2 / 3) / 2)
    assert metric["ndcg"] == pytest.approx(1.5 / (1 + 1 / np.log2(3)))


def test_cosine_shrinkage_has_known_value():
    matrix = sparse.csr_matrix([[1., 1., 0.], [1., 0., 1.]])
    similarity = item_similarity(matrix, 2, 10).toarray()
    assert np.diag(similarity).tolist() == [0, 0, 0]
    assert similarity[0, 1] == pytest.approx(1 / np.sqrt(2) / 11)
    assert similarity[1, 2] == 0


def test_seen_items_never_return_and_padding_is_explicit():
    matrix = sparse.csr_matrix([[1., 1., 0.], [0., 1., 1.]])
    for model in ("popular", "itemknn"):
        rows = recommend_matrix(matrix, model, 5, 2, 10)
        assert rows.tolist() == [[2, -1, -1, -1, -1], [0, -1, -1, -1, -1]]


def test_real_fixture_is_deterministic_and_output_valid():
    clean, _, _ = normalize(store.read(store.ROOT / "fixtures" / "lastfm.json"))
    options = store.config()["recommendations"]
    rows, metrics = calculate(clean, options)
    assert (rows, metrics) == calculate(clean, options)
    validate_recommendations(rows, clean, options["k"])
    validate_metrics(metrics)
    assert len(rows) == 1900
    assert {m["evaluated_users"] for m in metrics} == {92}
    corrupted = [dict(rows[0]), dict(rows[0])]
    with pytest.raises(SchemaError):
        validate_recommendations(corrupted, clean, options["k"])
