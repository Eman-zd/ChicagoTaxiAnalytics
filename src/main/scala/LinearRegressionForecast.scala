import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{
  StringIndexer, OneHotEncoder, VectorAssembler
}
import org.apache.spark.ml.regression.LinearRegression

object LinearRegressionForecast {

  def main(args: Array[String]): Unit = {

    // Create Spark session
    val spark = SparkSession.builder()
      .appName("Enhanced Linear Regression Forecast")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Load prepared forecasting dataset
    val featuresDF = spark.read.parquet(
      "data/historical/processed/forecast_features_jan_apr_2024"
    )

    // Create additional forecasting features
    val preparedDF = featuresDF
      .withColumn("label", col("trip_count").cast("double"))
      .withColumn(
        "time_trend",
        datediff(
          to_date(col("window_start")),
          lit("2024-01-01").cast("date")
        ).cast("double")
      )
      .withColumn(
        "area_hour",
        concat_ws(
          "_",
          col("pickup_community_area"),
          col("hour")
        )
      )

    // Select chronological datasets
    val trainDF = preparedDF
      .filter(col("dataset_split") === "train")

    val validationDF = preparedDF
      .filter(col("dataset_split") === "validation")

    println(s"Training Records: ${trainDF.count()}")
    println(s"Validation Records: ${validationDF.count()}")

    // Start measuring training time
    val startTime = System.nanoTime()

    val patternKeys = Seq(
      "pickup_community_area",
      "day_of_week",
      "time_slot"
    )

    // Calculate historical statistics from training data only
    val historicalStatsDF = trainDF
      .groupBy(patternKeys.map(col): _*)
      .agg(
        sum("label").alias("historical_sum"),
        count("*").alias("training_samples")
      )
      .withColumn(
        "historical_average",
        col("historical_sum") / col("training_samples")
      )
      .persist(StorageLevel.DISK_ONLY)

    historicalStatsDF.count()

    // Ensure sufficient historical observations
    require(
      historicalStatsDF
        .filter(col("training_samples") <= 1)
        .count() == 0,
      "Insufficient historical observations"
    )

    // Exclude each training row from its own historical average
    val enhancedTrainDF = trainDF
      .join(historicalStatsDF, patternKeys, "inner")
      .withColumn(
        "historical_demand",
        (col("historical_sum") - col("label")) /
          (col("training_samples") - 1)
      )
      .persist(StorageLevel.DISK_ONLY)

    // Use training-only historical averages for validation
    val enhancedValidationDF = validationDF
      .join(historicalStatsDF, patternKeys, "left")
      .withColumn(
        "historical_demand",
        col("historical_average")
      )

    require(
      enhancedValidationDF
        .filter(col("historical_demand").isNull)
        .count() == 0,
      "Missing historical demand features"
    )

    println(
      s"Enhanced Training Records: ${enhancedTrainDF.count()}"
    )

    // Convert categorical features into indices
    val indexer = new StringIndexer()
      .setInputCols(Array(
        "pickup_community_area",
        "day_of_week",
        "area_hour"
      ))
      .setOutputCols(Array(
        "area_index",
        "day_index",
        "area_hour_index"
      ))
      .setHandleInvalid("keep")

    // Encode categorical features
    val encoder = new OneHotEncoder()
      .setInputCols(Array(
        "area_index",
        "day_index",
        "area_hour_index"
      ))
      .setOutputCols(Array(
        "area_vector",
        "day_vector",
        "area_hour_vector"
      ))

    // Combine historical, temporal and categorical features
    val assembler = new VectorAssembler()
      .setInputCols(Array(
        "historical_demand",
        "time_trend",
        "area_vector",
        "day_vector",
        "area_hour_vector"
      ))
      .setOutputCol("features")

    // Configure regularized Linear Regression
    val lr = new LinearRegression()
      .setFeaturesCol("features")
      .setLabelCol("label")
      .setPredictionCol("prediction")
      .setMaxIter(50)
      .setRegParam(0.01)
      .setElasticNetParam(0.0)
      .setSolver("l-bfgs")

    // Build machine learning pipeline
    val pipeline = new Pipeline()
      .setStages(Array(
        indexer,
        encoder,
        assembler,
        lr
      ))

    // Train enhanced model
    println("========== Training Started ==========")

    val model = pipeline.fit(enhancedTrainDF)

    val trainingTime =
      (System.nanoTime() - startTime) / 1e9

    println("========== Training Completed ==========")
    println(f"Training Time: $trainingTime%.2f seconds")

    // Generate validation predictions
    val predictionsDF = model.transform(enhancedValidationDF)
      .withColumnRenamed("trip_count", "actual_demand")
      .withColumn(
        "predicted_demand",
        when(
          col("prediction").isNull ||
            isnan(col("prediction")),
          lit(null).cast("double")
        ).otherwise(
          greatest(lit(0.0), col("prediction"))
        )
      )
      .withColumn(
        "absolute_error",
        abs(col("actual_demand") - col("predicted_demand"))
      )
      .withColumn(
        "squared_error",
        pow(col("actual_demand") - col("predicted_demand"), 2)
      )
      .withColumn("model_version", lit("v3"))
      .withColumn("model_type", lit("linear_regression"))
      .select(
        "pickup_community_area",
        "window_start",
        "window_end",
        "day_of_week",
        "hour",
        "minute",
        "time_slot",
        "is_weekend",
        "historical_demand",
        "training_samples",
        "time_trend",
        "actual_demand",
        "predicted_demand",
        "absolute_error",
        "squared_error",
        "dataset_split",
        "model_version",
        "model_type"
      )
      .persist(StorageLevel.DISK_ONLY)

    // Verify prediction coverage
    val predictionCount = predictionsDF.count()

    val invalidPredictions = predictionsDF
      .filter(
        col("predicted_demand").isNull ||
          isnan(col("predicted_demand")) ||
          abs(col("predicted_demand")) ===
            lit(Double.PositiveInfinity)
      )
      .count()

    println("========== Prediction Coverage ==========")
    println(s"Prediction Records: $predictionCount")
    println(s"Invalid Predictions: $invalidPredictions")

    require(invalidPredictions == 0, "Invalid predictions")
    require(
      predictionCount == validationDF.count(),
      "Prediction count mismatch"
    )

    // Evaluate overall model accuracy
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

    // Replace the previous v3 model
    model.write
      .overwrite()
      .save("data/models/v3_linear_regression")

    // Save historical features required for future predictions
    historicalStatsDF.write
      .mode("overwrite")
      .parquet("data/models/v3_historical_features")

    // Replace previous v3 validation predictions
    predictionsDF.write
      .mode("overwrite")
      .parquet("data/predictions/v3_validation")

    // Verify saved predictions
    val savedCount = spark.read
      .parquet("data/predictions/v3_validation")
      .count()

    println("========== Save Verification ==========")
    println(s"Saved Predictions: $savedCount")
    println(s"Save Verification: ${savedCount == predictionCount}")

    // Release cached datasets
    historicalStatsDF.unpersist()
    enhancedTrainDF.unpersist()
    predictionsDF.unpersist()

    spark.stop()
  }
}