import org.apache.spark.sql.SparkSession

object DemandSQLAnalytics {

  def main(args: Array[String]): Unit = {

    // 1. Create Spark session
    val spark = SparkSession.builder()
      .appName("Chicago Taxi SQL Analytics")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // 2. Read stored streaming results from MongoDB
      val demandDF = spark.read
        .format("mongodb")
        .option("connection.uri", TaxiEnvironment.uri)
        .option("database", TaxiEnvironment.database)
        .option("collection", "benchmark_demand_metrics")
        .load()
        .filter("benchmark_run = 'bench_88640_rate100_r5'")
        .select(
          "pickup_community_area",
          "window_start",
          "window_end",
          "trip_count",
          "estimated_distinct_taxis"
        )
        .cache()

      // 3. Verify stored results
      println("========== Stored Dataset ==========")

      val totalRecords = demandDF.count()

      require(totalRecords > 0, "No demand records found")

      println(s"Finalized area-windows: $totalRecords")

      demandDF.printSchema()

      // 4. Register a temporary SQL view
      demandDF.createOrReplaceTempView("demand_metrics")

      // 5. Query 1: Areas with highest average demand
      println("\n========== Top 10 Demand Areas ==========")

      spark.sql("""
        SELECT
          pickup_community_area,
          ROUND(AVG(trip_count), 2) AS average_demand,
          MAX(trip_count) AS peak_demand,
          COUNT(*) AS recorded_windows
        FROM demand_metrics
        GROUP BY pickup_community_area
        ORDER BY average_demand DESC
        LIMIT 10
      """).show(10, false)

      // 6. Query 2: Peak city-wide demand windows
      println("\n========== Peak Demand Windows ==========")

      spark.sql("""
        SELECT
          window_start,
          window_end,
          SUM(trip_count) AS city_demand
        FROM demand_metrics
        GROUP BY window_start, window_end
        ORDER BY city_demand DESC
        LIMIT 10
      """).show(10, false)

      // 7. Query 3: Highest estimated distinct taxi counts
      println("\n========== Distinct Taxi Analysis ==========")

      spark.sql("""
        SELECT
          pickup_community_area,
          ROUND(AVG(estimated_distinct_taxis), 2)
            AS average_distinct_taxis,
          MAX(estimated_distinct_taxis)
            AS peak_distinct_taxis
        FROM demand_metrics
        GROUP BY pickup_community_area
        ORDER BY average_distinct_taxis DESC
        LIMIT 10
      """).show(10, false)

      // 8. Release cached data
      demandDF.unpersist()

      println("\n========== SQL Analytics Completed ==========")

    } finally {

      spark.stop()
    }
  }
}