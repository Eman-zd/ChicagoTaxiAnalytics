import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object ForecastingModelComparison {

  def main(args: Array[String]): Unit = {

    // Create Spark session
    val spark = SparkSession.builder()
      .appName("Forecasting Model Comparison")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Load prepared forecasting data
    val featuresDF = spark.read.parquet(
      "data/historical/processed/forecast_features_jan_apr_2024"
    )

    // Load training and validation datasets
    val trainDF = featuresDF
      .filter(col("dataset_split") === "train")

    val validationDF = featuresDF
      .filter(col("dataset_split") === "validation")

    println(s"Training Records: ${trainDF.count()}")
    println(s"Validation Records: ${validationDF.count()}")

    // Define model information
    val modelVersion = "v2"
    val modelType = "historical_average"

    // Start measuring training time
    val startTime = System.nanoTime()

    // Build historical average model
    val modelDF = trainDF
      .groupBy(
        "pickup_community_area",
        "day_of_week",
        "time_slot"
      )
      .agg(
        avg("trip_count").alias("predicted_demand"),
        count("*").alias("training_samples")
      )
      .withColumn("model_version", lit(modelVersion))
      .withColumn("model_type", lit(modelType))
      .persist(StorageLevel.DISK_ONLY)

    val modelCount = modelDF.count()

    val trainingTime =
      (System.nanoTime() - startTime) / 1e9

    println("========== Model Statistics ==========")
    println(s"Model Patterns: $modelCount")
    println(f"Training Time: $trainingTime%.2f seconds")

    modelDF.show(10, false)

    // Generate predictions on validation data
    val predictionsDF = validationDF
      .withColumnRenamed("trip_count", "actual_demand")
      .join(
        modelDF,
        Seq(
          "pickup_community_area",
          "day_of_week",
          "time_slot"
        ),
        "left"
      )
      .withColumn(
        "absolute_error",
        abs(col("actual_demand") - col("predicted_demand"))
      )
      .withColumn(
        "squared_error",
        pow(col("actual_demand") - col("predicted_demand"), 2)
      )
      .persist(StorageLevel.DISK_ONLY)

    // Verify prediction coverage
    val predictionCount = predictionsDF.count()

    val missingPredictions = predictionsDF
      .filter(col("predicted_demand").isNull)
      .count()

    println("========== Prediction Coverage ==========")
    println(s"Prediction Records: $predictionCount")
    println(s"Missing Predictions: $missingPredictions")

    require(
      missingPredictions == 0,
      "Some validation records have no prediction"
    )

    // Evaluate overall prediction accuracy
    println("========== Overall Evaluation ==========")

    predictionsDF.agg(
      count("*").alias("evaluated_records"),
      avg("absolute_error").alias("MAE"),
      sqrt(avg("squared_error")).alias("RMSE"),
      avg("actual_demand").alias("mean_actual_demand"),
      avg("predicted_demand").alias("mean_predicted_demand"),
      avg(
        col("predicted_demand") - col("actual_demand")
      ).alias("bias")
    ).show(false)

    // Evaluate positive-demand records
    println("========== Positive Demand Evaluation ==========")

    predictionsDF
      .filter(col("actual_demand") > 0)
      .agg(
        count("*").alias("evaluated_records"),
        avg("absolute_error").alias("MAE"),
        sqrt(avg("squared_error")).alias("RMSE")
      )
      .show(false)

    // Evaluate zero-demand records
    println("========== Zero Demand Evaluation ==========")

    predictionsDF
      .filter(col("actual_demand") === 0)
      .agg(
        count("*").alias("evaluated_records"),
        avg("absolute_error").alias("MAE"),
        sqrt(avg("squared_error")).alias("RMSE")
      )
      .show(false)

    // Evaluate selected high-demand areas
    println("========== High Demand Areas Evaluation ==========")

    predictionsDF
      .filter(col("pickup_community_area").isin(8, 32, 76))
      .groupBy("pickup_community_area")
      .agg(
        count("*").alias("evaluated_records"),
        avg("absolute_error").alias("MAE"),
        sqrt(avg("squared_error")).alias("RMSE"),
        avg("actual_demand").alias("mean_actual"),
        avg("predicted_demand").alias("mean_predicted"),
        avg(
          col("predicted_demand") - col("actual_demand")
        ).alias("bias")
      )
      .orderBy("pickup_community_area")
      .show(false)

    // Save the new model
    modelDF.write
      .mode("overwrite")
      .parquet("data/models/v2_historical_average")

    // Save validation predictions
    predictionsDF.write
      .mode("overwrite")
      .parquet("data/predictions/v2_validation")

    // Verify saved results
    val savedModelCount = spark.read
      .parquet("data/models/v2_historical_average")
      .count()

    val savedPredictionCount = spark.read
      .parquet("data/predictions/v2_validation")
      .count()

    println("========== Save Verification ==========")
    println(s"Saved Model Patterns: $savedModelCount")
    println(s"Saved Predictions: $savedPredictionCount")

    println(
      s"Save Verification: ${
        savedModelCount == modelCount &&
          savedPredictionCount == predictionCount
      }"
    )

    // Release cached datasets
    modelDF.unpersist()
    predictionsDF.unpersist()

    spark.stop()
  }
}