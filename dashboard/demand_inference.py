"""Read-only inference for this project's fitted Spark ML pipelines."""
import json
import math
from datetime import date
from functools import lru_cache
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1] / "data" / "models"
KEYS = ["pickup_community_area", "day_of_week", "time_slot"]
STATS = ["historical_demand", "recent_historical_demand", "historical_median",
         "historical_stddev", "zero_demand_ratio", "demand_growth_ratio"]


def check(condition, description):
    if not condition:
        raise ValueError(description)


def metadata(folder):
    files = list((folder / "metadata").glob("part-*.txt"))
    check(len(files) == 1, f"Missing or ambiguous metadata in {folder.name}")
    info = json.loads(files[0].read_text(encoding="utf-8"))
    return {**info.get("defaultParamMap", {}), **info["paramMap"]}


def stages(name):
    folder = ROOT / name
    return [folder / "stages" / f"{i}_{uid}"
            for i, uid in enumerate(metadata(folder)["stageUids"])]


def single(stage):
    rows = pq.read_table(stage / "data").to_pylist()
    check(len(rows) == 1, "Unexpected Spark stage data")
    return rows[0]


def indexes(stage, inputs):
    check(metadata(stage)["inputCols"] == inputs, "Unexpected StringIndexer inputs")
    return [{label: i for i, label in enumerate(labels)}
            for labels in single(stage)["labelsArray"]]


@lru_cache(maxsize=3)
def history(version):
    folder, fields = {
        "v2": ("v2_historical_average", ["predicted_demand"]),
        "v3": ("v3_historical_features", ["historical_average"]),
        "v4": ("v4_historical_features", STATS),
    }[version]
    rows = pq.read_table(ROOT / folder, columns=KEYS + fields)
    values = {}
    for row in zip(*(c.to_pylist() for c in rows.columns)):
        key = row[:3]
        check(key not in values, "Duplicate historical pattern")
        values[key] = row[3:]
    return values


@lru_cache(maxsize=1)
def linear_model():
    indexer, encoder, assembler, regression = stages("v3_linear_regression")
    labels = indexes(indexer, KEYS[:2] + ["area_hour"])
    sizes = single(encoder)["categorySizes"]
    check(metadata(encoder)["dropLast"] and metadata(encoder)["inputCols"] ==
          metadata(indexer)["outputCols"], "Unexpected one-hot encoding")
    check(metadata(assembler)["inputCols"] == ["historical_demand", "time_trend",
          "area_vector", "day_vector", "area_hour_vector"], "Unexpected linear feature order")
    model = single(regression)
    vector = model["coefficients"]
    check(vector["type"] == 1 and len(vector["values"]) == 2 + sum(n - 1 for n in sizes),
          "Unexpected linear coefficient layout")
    return labels, sizes, vector["values"], model["intercept"]


def linear(area, weekday, slot, day, average):
    labels, sizes, coefficients, intercept = linear_model()
    trend = (day - date(2024, 1, 1)).days
    output = average * coefficients[0] + trend * coefficients[1]
    offset = 2
    # Spark drops the last category of each one-hot block.
    for lookup, size, value in zip(labels, sizes, [area, weekday, f"{area}_{slot // 4}"]):
        position = lookup[str(value)]
        if position < size - 1:
            output += coefficients[offset + position]
        offset += size - 1
    return output + intercept


@lru_cache(maxsize=1)
def forest_model():
    indexer, assembler, forest = stages("v4_random_forest")
    labels = indexes(indexer, KEYS)
    check(metadata(assembler)["inputCols"] ==
          ["area_index", "day_index", "slot_index", "is_weekend"] + STATS,
          "Unexpected forest feature order")
    params = metadata(forest)
    check(params["labelCol"] == "residual", "Expected a residual model")
    trees = [{} for _ in range(params["numTrees"])]
    for item in pq.read_table(forest / "data").to_pylist():
        node = item["nodeData"]
        trees[item["treeID"]][node["id"]] = node
    check(all(0 in tree for tree in trees), "Incomplete forest")
    weights = pq.read_table(forest / "treesMetadata", columns=["weights"]).column(0).to_pylist()
    check(len(weights) == len(trees) and all(w == 1 for w in weights), "Expected equal tree weights")
    return labels, trees


def residual(tree, features):
    node = tree[0]
    while node["leftChild"] != -1:
        split = node["split"]
        value = features[split["featureIndex"]]
        rule = split["leftCategoriesOrThreshold"]
        left = value in rule if split["numCategories"] > 0 else value <= rule[0]
        node = tree[node["leftChild"] if left else node["rightChild"]]
    return node["prediction"]


def predict(version, area, day, slot):
    """day is a Chicago civil date; slot is a zero-based 15-minute index."""
    weekday = day.isoweekday() % 7 + 1
    key = (area, weekday, slot)
    stats = history(version).get(key)
    check(stats and all(x is not None and math.isfinite(x) for x in stats),
          "No complete historical pattern for this selection.")
    if version == "v2":
        raw = stats[0]
    elif version == "v3":
        raw = linear(area, weekday, slot, day, stats[0])
    else:
        labels, trees = forest_model()
        features = [lookup[str(x)] for lookup, x in zip(labels, key)]
        features.extend([int(weekday in (1, 7)), *stats])
        raw = stats[0] + sum(residual(tree, features) for tree in trees) / len(trees)
    check(math.isfinite(raw), "Invalid model output")
    return max(0.0, raw)
