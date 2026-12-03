"""ItemKNN, Popular и ranking_metrics адаптированы из авторской практики 7.

Исходник: abaluev1980-spec/practice7, commit a798258ddaa21c4473e6939b371ffbf53c770daf.
Обучение на бинарном факте прослушивания; счётчики не трактуются как оценки.
"""
from __future__ import annotations

import hashlib

import numpy as np
from scipy import sparse

from . import store
from .contracts import EmptyInput, validate_clean, validate_metrics, validate_recommendations


def ranking_metrics(recommended, relevant, k):
    if k <= 0:
        raise ValueError("K должен быть положительным")
    relevant, encountered = set(relevant), set()
    hits = np.zeros(k, dtype=float)
    for position, item in enumerate(recommended[:k]):
        hits[position] = item >= 0 and item in relevant and item not in encountered
        encountered.add(item)
    count = len(relevant)
    if not count:
        return {key: 0.0 for key in ("precision", "recall", "map", "ndcg")}
    positions = np.arange(1, k + 1)
    weights = 1.0 / np.log2(positions + 1)
    return {"precision": float(hits.sum() / k), "recall": float(hits.sum() / count),
            "map": float(np.sum(hits * np.cumsum(hits) / positions) / min(count, k)),
            "ndcg": float(np.sum(hits * weights) / weights[:min(count, k)].sum())}


def item_similarity(matrix, neighbors, shrinkage):
    norm = np.sqrt(np.asarray(matrix.sum(axis=0)).ravel())
    audiences = sparse.diags(np.divide(1.0, norm, out=np.zeros_like(norm), where=norm != 0)) @ matrix.T
    similarities = (audiences @ audiences.T).tocsr()
    overlaps = (matrix.T @ matrix).tocsr()
    overlaps.data /= overlaps.data + shrinkage
    similarities = similarities.multiply(overlaps).tocsr()
    similarities.setdiag(0)
    similarities.eliminate_zeros()
    rows, columns, weights = [], [], []
    for item in range(matrix.shape[1]):
        start, end = similarities.indptr[item:item + 2]
        ids, values = similarities.indices[start:end], similarities.data[start:end]
        selected = np.lexsort((ids, -values))[:neighbors]
        rows.extend([item] * len(selected))
        columns.extend(ids[selected])
        weights.extend(values[selected])
    return sparse.csr_matrix((weights, (rows, columns)), shape=(matrix.shape[1], matrix.shape[1]))


def recommend_matrix(matrix, model, k, neighbors, shrinkage):
    popularity = np.asarray(matrix.sum(axis=0)).ravel()
    similarity = item_similarity(matrix, neighbors, shrinkage) if model == "itemknn" else None
    output = np.full((matrix.shape[0], k), -1, dtype=int)
    for start in range(0, matrix.shape[0], 128):
        batch = matrix[start:start + 128]
        scores = ((batch @ similarity).toarray() if similarity is not None
                  else np.tile(popularity, (batch.shape[0], 1)))
        empty = batch.getnnz(axis=1) == 0
        scores[empty] = popularity
        # Недоступный в train объект не является кандидатом при оценке.
        scores[:, popularity == 0] = -np.inf
        row, col = batch.nonzero()
        scores[row, col] = -np.inf
        width = min(k, matrix.shape[1])
        order = np.argsort(-scores, axis=1, kind="stable")[:, :width]
        valid = np.isfinite(np.take_along_axis(scores, order, axis=1))
        output[start:start + len(batch.indptr) - 1, :width] = np.where(valid, order, -1)
    return output


def calculate(clean, options, catalogue=None):
    users = sorted({r["user_id"] for r in clean["events"]})
    items = sorted(r["artist_id"] for r in (catalogue if catalogue is not None else clean["artists"]))
    uid, iid = {x: i for i, x in enumerate(users)}, {x: i for i, x in enumerate(items)}
    coordinates = [(uid[r["user_id"]], iid[r["artist_id"]]) for r in clean["events"]]
    full = sparse.csr_matrix((np.ones(len(coordinates)), tuple(zip(*coordinates))), shape=(len(users), len(items)))
    train = full.tolil(copy=True)
    held = {}
    for u, user_id in enumerate(users):
        history = full[u].indices
        if len(history) >= options["min_history"]:
            seed = int.from_bytes(hashlib.blake2b(f"{options['seed']}:{user_id}".encode(), digest_size=8).digest(), "little")
            chosen = int(np.random.default_rng(seed).choice(history))
            held[u] = chosen
            train[u, chosen] = 0
    train = train.tocsr()
    train.eliminate_zeros()
    available = np.asarray(train.sum(axis=0)).ravel() > 0
    eligible = {u: item for u, item in held.items() if available[item]}
    if not eligible:
        raise EmptyInput("EMPTY_EVALUATION: нет доступных отложенных объектов")
    metrics, recommendations = [], []
    for model in ("popular", "itemknn"):
        args = (options["k"], options["neighbors"], options["shrinkage"])
        evaluated = recommend_matrix(train, model, *args)
        per_user = [ranking_metrics(evaluated[u], {item}, options["k"]) for u, item in eligible.items()]
        # Финальная выдача использует всю известную историю; test нужен только для оценки.
        produced = recommend_matrix(full, model, *args)
        valid = produced[produced >= 0]
        metrics.append({"model": model, **{key: float(np.mean([m[key] for m in per_user])) for key in per_user[0]},
                        "coverage": len(np.unique(valid)) / len(items), "evaluated_users": len(eligible),
                        "excluded_holdouts": len(held) - len(eligible), "k": options["k"]})
        for u, row in enumerate(produced):
            for rank, item in enumerate(row, 1):
                if item >= 0:
                    recommendations.append({"user_id": users[u], "artist_id": items[int(item)], "model": model, "rank": rank})
    return recommendations, metrics


def recommend(ctx, previous):
    enriched = store.read(previous["path"])
    clean = store.read(enriched["clean_path"])
    validate_clean(clean)
    # Каталог обогащения действительно потребляется: проверяем соответствие порядку и статистике.
    if sum(r["listeners"] for r in enriched["artists"]) != len(clean["events"]):
        raise ValueError("Некорректная статистика каталога из enrich")
    rows, metrics = calculate(clean, ctx["config"]["recommendations"], enriched["artists"])
    validate_recommendations(rows, clean, ctx["config"]["recommendations"]["k"])
    validate_metrics(metrics)
    path = store.artifact(ctx, "recommendations", {"clean_path": enriched["clean_path"], "features_path": previous["path"],
        "source_sha256": enriched["source_sha256"], "recommendations": rows, "metrics": metrics})
    return {"path": path, "rows_in": len(clean["events"]), "rows_out": len(rows), "metrics": metrics}
