# Chicago Taxi Analytics

How does taxi demand vary across Chicago, and how many pickups can a community area expect in the next hour? This project replays recorded taxi trips through Kafka, measures demand and distinct taxi activity in Spark, and compares three forecasts against held-out observations. A replay demonstrates streaming behavior on historical events. It does not measure current traffic.

## Architecture

```text
Chicago taxi CSV -> DataPreparation -> ordered replay JSON -> Kafka
    -> Spark Structured Streaming -> MongoDB -> Streamlit
Monthly CSV -> cleaned Parquet -> time and area features -> V2 / V3 / V4
    -> saved models and patterns -> local Python inference -> Streamlit
    -> holdout predictions and metrics -> MongoDB -> Forecast Evaluation
Spark HLL++ experiments -> archived measurements -> HLL++ Analysis
```

## What is in the submission

Extract Source.zip, Data.zip and Results.zip into the same empty parent directory. They share the root ChicagoTaxiAnalytics_Final. Use a local disk with room for the extracts and MongoDB. Keep Data.zip and Results.zip private. SHA256SUMS.txt lists archive digests. Verify them with Get-FileHash before extraction.

| Path | Role |
|---|---|
| build.sbt, project/build.properties | Project dependencies and sbt version |
| src/main/scala | 14 Scala sources. The execution order below explains each entry point. |
| dashboard/app.py | Overview, demand charts and map, live status, alerts and navigation |
| dashboard/live_reset.py | Windows reset checks and the shared byte-range lock |
| dashboard/forecasting.py, demand_inference.py | Future selection and local inference from Spark artifacts |
| dashboard/forecast_evaluation.py, hll_analysis.py | Holdout and archived HLL++ views |
| dashboard/streaming_runs.json, chicago_community_areas.geojson | Completed run catalog and community boundaries |
| data/raw, data/processed, data/historical | Source snapshots, replay and historical features in Data.zip |
| data/models | Complete pipeline metadata, trees, coefficients, patterns and tuning results in Data.zip |
| data/predictions, data/evaluation | Saved validation and holdout Parquet in Data.zip |
| results/streaming | Six pairs of start.json and progress.jsonl in Results.zip |
| restore/chicago_taxi_final | Selected BSON collections and index metadata in Results.zip |
| results/archived_checkpoints | Snapshot of the completed fixed demo in Results.zip. Preserve an untouched copy. |

Source.zip alone is not a dataset. The development backup, IDE files, local environments, experimental sources and internal tracking notes are outside the public source set.

## Environment

The tested machine uses Windows, Python 3.12.10, JDK 21 (Temurin), sbt 1.11.7, Scala 2.13.16, Spark 4.0.1, MongoDB 8.0.34, MongoDB Database Tools 100.20.1 and a local Kafka installation with 4.2.2 broker libraries. Spark dependencies including the SQL Kafka integration and MongoDB Spark Connector 11.2.0 are in build.sbt. The reference setup uses local[2], JAVA_HOME and HADOOP_HOME with matching Windows winutils.exe and hadoop.dll available in the Hadoop bin directory. Use matching trusted binaries and put Java and Hadoop bin directories on PATH. Streaming uses two shuffle partitions. Run every command from the extracted project root.

### View saved results first

No Spark job, producer, training or Kafka broker is required to inspect the saved dashboard. Use an isolated Windows machine or VM with an **empty** local MongoDB on port 27017. Do not import into a shared or populated chicago_taxi database.

1. Install Python 3.12 and start MongoDB. Make mongorestore available on PATH.
2. In PowerShell, restore the supplied snapshot once. If the database already contains project collections, stop and use a separate environment. Do not use --drop.

```powershell
mongorestore --host 127.0.0.1 --port 27017 --stopOnError --nsInclude="chicago_taxi_final.*" .\restore
py -3.12 -m venv dashboard\.venv
.\dashboard\.venv\Scripts\python.exe -m pip install -r dashboard\requirements.txt -c dashboard\constraints-windows-py312.txt
.\dashboard\.venv\Scripts\python.exe -m pip check
.\dashboard\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.port 8501
```

The top-level pins include Streamlit 1.68.0, pandas 3.1.2, Plotly 7.2.0, PyMongo 4.20.3, tzdata 2026.6 and PyArrow 26.0.1. Open http://localhost:8501. The tested local environment is not bundled. If package downloads are unavailable, use the matching Windows CPython 3.12 wheel set with pip --no-index --find-links.

3. Check Overview for 1,696,780 historical trips, 88,640 replay inputs, 77 areas and Random Forest. Demand Analytics defaults to bench_88640_rate100_r5. MongoDB contains multiple runs, so filter by benchmark_run. The selected run has 33,048 finalized area-windows. Dates follow America/Chicago. The first overlapping window starts Dec 31, 2023 at 23:15 CST and can include Jan 1 pickups.
4. Forecast Evaluation reads apr16_30_2024_r1. The snapshot contains 442,596 predictions and 24 metric rows, including the archived recent baseline. The three selected models account for 331,947 predictions. Verify that the indexes restored with the BSON metadata include the run, model, area and window keys for predictions and run, scope and model for metrics.
5. Select Live Demo to inspect the saved session before cleaning anything. The saved progress needs both the matching checkpoint and MongoDB records. An absent rejected collection is valid when there were no rejects.

## Isolated environment and presentation

See [DEMO_GUIDE.md](DEMO_GUIDE.md) for service commands, IntelliJ settings, exact program arguments, live order, shutdown, cleanup and troubleshooting. Run verify.bat from the root to verify MongoDB and dashboard.bat to start the saved view. For a fresh restore, first check that the database is absent with `mongosh --quiet --eval "printjson(db.adminCommand({listDatabases:1,nameOnly:true}).databases)"`. Stop if chicago_taxi_final exists. Use the same root for every component.

The database name is fixed. Set TAXI_FINAL_PORT consistently in every process to use a different local port. Defaults are localhost:27017, localhost:9092 and taxi-trips-benchmark with six partitions. Runtime paths are runtime/chicago_taxi_final/mongo-PORT/taxi-trips-benchmark/{live_demo,taxi_benchmark}/RUN. Archived evidence under results is never an active Spark checkpoint. Original checkpoints remain in the private backup. Live sessions require TAXI_LIVE_RUN=live_demo_show_SUFFIX. The reserved live_demo_check_SUFFIX namespace uses 1,000 rows and separate collections for validation. Leave TAXI_LIVE_RUN unset for the protected saved view. Rejections are read by benchmark_run and a missing rejection collection means no records. Two roots share external services, so use unique IDs and exclusive access to the topic.

## Public data and figures

[Taxi Trips (2024–)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2024-/ajtu-isnz) · [Community Areas](https://data.cityofchicago.org/Facilities-Geographic-Boundaries/Boundaries-Community-Areas/igwz-8jzy) · [Portal FAQ and use conditions](https://data.cityofchicago.org/stories/s/Data-Portal-FAQ/iy9c-7e89). Review current City terms before redistribution. For a separate online 1,000-row schema sample, run the first command below. It is neither the original extraction nor an input replacement. For offline figures after extracting all packages, run the second command.

```bat
dashboard\.venv\Scripts\python.exe scripts\download_sample.py
dashboard\.venv\Scripts\python.exe scripts\reproduce_figures.py
```

Open results/performance.html. For each DemandBenchmark query the script divides total rows by the sum of nonempty input batch durations. Idle triggers and final empty batches are excluded. This derived rate differs from producer rate and wall-clock end-to-end throughput. HLL++ charts use the recorded dashboard tables. The 1.81× figure compares mean grouped times 3395.76 and 1875.96 ms on real data, not synthetic 1M IDs. Original independent timing logs are unavailable. Holdout charts read data/evaluation/holdout_overall. No model fitting occurs.

For optional experiment reproduction only, use a disposable separate environment and extracted data. Run `sbt compile`, then `sbt "runMain HLLPerformanceEvaluation"` or `sbt "runMain HLLStreamingAccuracyEvaluation bench_88640_rate100_r5"`. For a separate benchmark clear TAXI_LIVE_RUN, then run `sbt "runMain TaxiStreamingBenchmarkOptimized 5000 fresh_5k_01 benchmark"` and after READY use `sbt "runMain TaxiProducerBenchmarkOptimized 100 5000 0 0 45"` in another terminal. Do not run reproduction commands against the presentation database.

## Sources, data preparation and reproducibility

The inputs are project snapshots of Chicago taxi trips and Chicago community area boundaries. The City of Chicago Data Portal is the source catalog for Taxi Trips (2024–) and Community Areas. The local CSV and GeoJSON snapshots define this version. Exact extraction queries and the boundary file's download date were not recorded here. Verify attribution and redistribution permissions before publishing data. Keep the private data package separate from source control. AI assistance (Codex) was used for dashboard integration, testing, packaging and documentation. Follow the course’s disclosure requirements and preserve attribution.

The following jobs are for **reproduction only**. Some replace output paths. Use a new working copy, an isolated database and a separate broker. Keep the original artifacts and do not point new jobs at a shared installation.

1. DataPreparation reads data/raw/taxi_trips_2024_100k.csv (100,000 records). Filtering invalid or incomplete records and duplicates leaves 88,640. Preserve the sorted JSON part and its count file together. DemandSQLAnalytics reads the selected run and produces Spark SQL summaries of demand, peaks and estimated distinct taxis.
2. ExpandedHistoricalDataPreparation reads the January through April 2024 CSV snapshots in data/historical/raw. The cleaned set contains 1,696,780 trips. ForecastDataPreparation creates a grid of 77 areas and hour-long windows with 15-minute starts. Training uses January–March (672,133 rows), validation April 1–15 (110,649), and holdout April 16–30 (110,649). Split boundaries exclude windows that cross periods. These are area-window counts, not counts of raw trips.
3. ForecastingModelComparison saves V2 mean demand by area, weekday and time slot. LinearRegressionForecast fits V3 with historical demand, daily trend and encoded categorical features. RandomForestForecast fits V4 to residuals and adds the estimated residual to the historical baseline. Keep metadata, stages, features and tree metadata together.
4. FinalForecastEvaluation scores the holdout. SaveFinalForecastResults imports the saved Parquet predictions and evaluations into MongoDB and checks conflicts. The target is chicago_taxi_final. Use the supplied snapshot for normal operation.
5. Demand Forecasting runs saved models via PyArrow, without Kafka or Spark. Choose a future Chicago date, time and area and press Show Prediction. Random Forest is the default. The patterns are frozen in 2024. Linear Regression extrapolates beyond training dates. Weather, events and changing travel behavior are not observed. Prior Spark/Python parity tests on 488 records per model reported a maximum difference of 2.842e-14 at tolerance 1e-8. Agreement with Spark does not establish future accuracy.

### Holdout results

| Model | MAE | RMSE | Mean bias |
|---|---:|---:|---:|
| Random Forest V4 | 1.7479 | 5.0930 | -0.1801 |
| Historical Average V2 | 2.1477 | 7.2353 | -1.2932 |
| Linear Regression V3 | 3.2714 | 7.2775 | 0.8388 |
| Recent baseline (archived) | 1.8711 | 5.6526 | -0.6578 |

Errors are in trips per window. Smaller MAE and RMSE are better. Negative bias indicates underprediction. The area-specific cards change with selection.

## Streaming measurements

The saved Spark progress logs give the following totals. Rates in run names are requested input rates, not measured throughput. Unpaced means the sender does not deliberately wait between bursts.

| Run | Input per query | Finalized area-windows |
|---|---:|---:|
| bench_88640_rate100_r5 | 88,640 | 33,048 |
| opt_5k_rate100_r1 | 5,000 | 2,161 |
| opt_5k_unpaced_r1 | 5,000 | 2,161 |
| opt_88640_rate500_r1 | 88,640 | 33,048 |
| opt_88640_rate1000_r1 | 88,640 | 33,048 |
| opt_88640_unpaced_r1 | 88,640 | 33,048 |

For a separate benchmark use a fresh run name, expected input and benchmark mode with the optimized streaming entry point. Start its paired producer only after READY. The original pre-optimization sources are retained in the private development archive. A replay under a different implementation or machine does not recreate the original timing.

## HLL++ evidence and limitations

Spark approx_count_distinct estimates distinct taxi IDs with relative standard deviation (RSD) 5%. HLLStreamingAccuracyEvaluation compares the 88,640-trip replay (2,268 global taxi IDs) with finalized streaming groups. Archived results report 0.4259% mean relative error, 91.52% exact matches and 33,048 groups. The 1,696,780-trip historical set has 2,830 global IDs. Accuracy measures per-window distinct counts, not global totals.

| Real grouped batch comparison | Mean ms | Median ms | Peak task MiB |
|---|---:|---:|---:|
| Exact | 3395.76 | 2615.54 | 73.00 |
| HLL++ | 1875.96 | 2033.45 | 18.00 |

Three measured runs include collecting the result. The reported mean-time speedup is 1.81x. Peak task execution memory is a maximum across tasks and runs, not JVM memory, sketch size or streaming state.

| Synthetic distinct IDs | Exact mean ms | HLL++ mean ms | Exact peak MiB | HLL++ peak MiB |
|---|---:|---:|---:|---:|
| 10,000 | 863.56 | 1186.11 | 0.25 | 16.25 |
| 100,000 | 687.50 | 846.49 | 18.00 | 16.25 |
| 1,000,000 | 1491.67 | 449.66 | 32.00 | 16.25 |

HLLPerformanceEvaluation uses Spark range IDs in scalability and rsd modes. Supply those mode names explicitly. Its default is real-scalability. The synthetic million-ID experiment does **not** measure a million real taxi trips. At one million fixed IDs, observed errors were 0.1406%, 7.4262%, 1.7813% and 0.3877% at RSD 10%, 5%, 2% and 1%. RSD is a target, not a guaranteed bound. Repeating the same IDs measures timing variation rather than independent error samples.

The dashboard preserves archived tables in hll_analysis.py. The synthetic code specifies three warm-ups and five measured repetitions. Original raw performance traces were unavailable to independently confirm actual repetitions, timing and memory conversions. Do not present these archived measurements as new test results.
