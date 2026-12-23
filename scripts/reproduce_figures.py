"""Build offline charts from archived measurements. No Spark jobs."""
import ast
import json
from pathlib import Path
import pyarrow.parquet as pq
from plotly.subplots import make_subplots
from plotly.graph_objects import Bar

root = Path(__file__).resolve().parents[1]
results = root / "results"
labels, seconds, throughput = [], [], []
for folder in sorted((results / "streaming").iterdir()):
    rows = [json.loads(s) for s in (folder / "progress.jsonl").read_text().splitlines()]
    batches = [r for r in rows if r["name"] == "DemandBenchmark" and r["numInputRows"]]
    duration = sum(r["batchDuration"] for r in batches) / 1000
    count = sum(r["numInputRows"] for r in batches)
    labels.append(folder.name)
    seconds.append(duration)
    throughput.append(count / duration)
    print(folder.name, count, duration, count / duration)

tree = ast.parse((root / "dashboard/hll_analysis.py").read_text(encoding="utf8"))
tables = {}
for node in ast.walk(tree):
    if isinstance(node, ast.Assign):
        name = getattr(node.targets[0], "id", "")
        if name == "ACCURACY_RESULTS":
            acc = ast.literal_eval(node.value)["expanded"]
        if name in ("performance_df", "rsd_df") and isinstance(node.value, ast.Call):
            d = ast.literal_eval(node.value.args[0])
            tables[next(iter(d))] = d
real, synth, rsd = (tables[k] for k in ("Algorithm", "Dataset Size", "RSD"))
holdout = pq.read_table(root / "data/evaluation/holdout_overall").to_pylist()
rows = {r["model_version"]: r for r in holdout}
models = ["v2", "v3", "v4"]
assert sum(rows[m]["evaluated_records"] for m in models) == 331947
fig = make_subplots(rows=4, cols=2, vertical_spacing=0.14, subplot_titles=[
    "Demand input batches (rows/s)", "Sum of input batch durations (s)",
    "Real replay · groups by relative error", "Real grouped counts · ms",
    "Synthetic IDs · mean ms", "Synthetic 1M IDs · relative error (%) by RSD",
    "Holdout · trips per hour", "Real grouped counts · peak task memory (MiB)"])
def bars(i, x, y, name):
    fig.add_trace(Bar(name=name, x=x, y=y, text=[f"{v:,.3f}" for v in y], textposition="auto"),
                  row=i // 2 + 1, col=i % 2 + 1)

bars(0, labels, throughput, "Rows/s")
bars(1, labels, seconds, "Seconds")
bars(2, ["Exact", "0–5% excl. zero", ">5%"], [acc[k] for k in ("exact_matches", "error_up_to_5", "error_above_5")], "Groups")
for key in ("Average Time (ms)", "Median Time (ms)"):
    bars(3, real["Algorithm"], real[key], key)
for key in ("Exact Time", "HLL++ Time"):
    bars(4, synth["Dataset Size"], synth[key], key)
bars(5, rsd["RSD"], rsd["Relative Error (%)"], "Relative error")
for key in ("MAE", "RMSE", "bias"):
    bars(6, ["Historical Average", "Linear Regression", "Random Forest"], [rows[m][key] for m in models], key)
bars(7, real["Algorithm"], real["Peak Task Memory (MiB)"], "Peak task MiB")
fig.update_layout(height=1650, template="plotly_white", title="Saved results · input batches exclude idle time and empty triggers")
fig.write_html(results / "performance.html", include_plotlyjs=True)
