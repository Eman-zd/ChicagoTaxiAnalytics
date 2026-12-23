@echo off
cd /d "%~dp0"
dashboard\.venv\Scripts\python.exe -B -c "import sys; sys.path.insert(0,'dashboard'); import taxi_settings as t; from pymongo import MongoClient; d=MongoClient(t.URI,serverSelectionTimeoutMS=5000)[t.DATABASE]; print(d.name,t.RUN); counts=[d[k].count_documents(q) for k,q in [('benchmark_demand_metrics',{'benchmark_run':'bench_88640_rate100_r5'}),('forecast_holdout_evaluation',{}),('forecast_holdout_predictions',{}),('live_demo_demand_metrics',{'benchmark_run':t.SAVED})]]; print(counts); assert counts==[33048,24,442596,4331]"
