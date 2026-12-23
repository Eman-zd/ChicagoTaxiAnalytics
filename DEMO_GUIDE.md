# Chicago Taxi demonstration on Windows

Run CMD in the root containing build.sbt. On this machine use the uncompressed ChicagoTaxiAnalytics_Demo directory. The two delivery roots share external services. Use one root and one sender at a time. Never open another replay while this topic is in use.

## Services and saved results

1. Check the service. Start it from an elevated CMD only if stopped.

```bat
sc query MongoDB
net start MongoDB
```

2. For a new replay only, check port 9092. If the local Kafka 4.2.2 KRaft broker is stopped, start it in its own CMD and leave it open. Never format existing storage.

```bat
netstat -ano | findstr :9092
C:\kafka\bin\windows\kafka-server-start.bat C:\kafka\config\server.properties
```

On a **fresh, empty** single-node installation only, first configure a writable log.dirs and the combined broker/controller listeners on 9092/9093. Generate a cluster ID with `C:\kafka\bin\windows\kafka-storage.bat random-uuid`. Substitute the output for NEW_ID in `C:\kafka\bin\windows\kafka-storage.bat format --standalone -t NEW_ID -c C:\kafka\config\server.properties` before first start. Create the topic only on that new broker if missing.

```bat
C:\kafka\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic taxi-trips-benchmark --partitions 6 --replication-factor 1
```

Verify six partitions with leaders and in-sync replicas. Stop if different.

```bat
java -cp "C:\kafka\libs\*" org.apache.kafka.tools.TopicCommand --bootstrap-server localhost:9092 --describe --topic taxi-trips-benchmark
```

3. In IntelliJ with Scala support use File > Open, choose the project root, open in a new window, import sbt and select JDK 21. Wait for synchronization. Use the ChicagoTaxiAnalytics main module classpath, working directory `$PROJECT_DIR$` for both Application configurations. See .run. If the module has a different generated name select the module containing src/main/scala. The project uses Spark local[2]. No standalone Spark cluster is required.

4. For the saved view run the following. On a fresh machine complete README setup first. Use the URL printed in the terminal.

```bat
set "TAXI_LIVE_RUN="
verify.bat
dashboard.bat
```

5. Verify **chicago_taxi_final** on localhost:27017. The saved session live_demo_final_10k_01 should show 10,000 processed, 4,331 finalized and zero rejected. Select Expanded Dataset for 88,640 trips. Demand Forecasting > choose a future Chicago date, area, hour and model > Show Prediction. Forecast Evaluation compares three models on April 16–30, 2024. HLL++ separates real and synthetic measurements.

## New live replay

6. Use a never-used session such as live_demo_show_01. Replace the example in all three applications together. Stop the previous dashboard with Ctrl+C, run the following in its CMD, then select Live Demo with five-second refresh.

```bat
set "TAXI_LIVE_RUN=live_demo_show_01"
dashboard.bat
```

7. Set environment variable TAXI_LIVE_RUN=live_demo_show_01 in both IntelliJ configurations. Start **TaxiStreamingBenchmarkOptimized** with program arguments `10000 live_demo_show_01 live`. Wait for **READY - start TaxiProducerBenchmarkOptimized now**. Streaming snapshots the latest offset on each partition before both queries. A shared topic cannot isolate concurrent senders.
8. Start **TaxiProducerBenchmarkOptimized** with `500 10000 0 0 45`. Equivalent CMD commands with sbt on PATH in separate windows, in this order, waiting for READY between them:

```bat
set "TAXI_LIVE_RUN=live_demo_show_01"
sbt "runMain TaxiStreamingBenchmarkOptimized 10000 live_demo_show_01 live"
```

```bat
set "TAXI_LIVE_RUN=live_demo_show_01"
sbt "runMain TaxiProducerBenchmarkOptimized 500 10000 0 0 45"
```

9. Observe Overview and Demand Analytics. Windows appear after the watermark advances. The last open windows need not be emitted. Both queries inspect the same input. Do not sum their counts.
10. Normally the finite producer exits first. Wait for INPUT VERIFIED and LIVE STOPPED, then exit code zero. To abort, stop Producer first and then Streaming in IntelliJ or use Ctrl+C in their terminals. A partial run is not an approved result. Leave shared services running.
11. Keep any required evidence. Only for a disposable new run, after both processes exit, open Demo Management, confirm deletion and use Clean Live Demo. This removes the selected new session and its local checkpoint. Archived results have no clean action. Do not manually delete locks, offsets or checkpoints. Use a new show ID for the next run.
12. If startup fails, verify working directory, matching ID, service ports, six partitions and free memory. A busy guard requires stopping conflicting jobs. On a stale or partial run preserve logs and choose a fresh ID. Do not resend after a failed producer. Check for previous writes first. Spark maintains query state during execution. Restarting a used ID with existing state is deliberately refused. Do not point an existing runtime directory at a replacement server. Use a clean root when changing endpoints. If port 8501 is occupied, close your previous dashboard or use `dashboard\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.port 8527`.
