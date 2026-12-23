import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.storage.StorageLevel

object FinalForecastEvaluation {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Final Forecast Holdout Evaluation")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 1. Load the untouched holdout dataset
    val holdoutDF = spark.read
      .parquet("data/historical/processed/forecast_features_jan_apr_2024")
      .filter(col("dataset_split") === "holdout")
      .withColumn("label", col("trip_count").cast("double"))
      .withColumnRenamed("trip_count", "actual_demand")
      .persist(StorageLevel.DISK_ONLY)

    val holdoutCount = holdoutDF.count()

    println("========== Holdout Dataset ==========")
    println(s"Holdout Records: $holdoutCount")

    holdoutDF.agg(
      min("window_start").alias("first_window"),
      max("window_end").alias("last_window"),
      avg("actual_demand").alias("average_demand")
    ).show(false)

    require(holdoutCount == 110649L,
      "Unexpected holdout record count")

    val patternKeys = Seq(
      "pickup_community_area",
      "day_of_week",
      "time_slot"
    )

    // 2. Standardize prediction output
    def prepareResults(
                        df: DataFrame,
                        predictionColumn: String,
                        version: String,
                        modelType: String
                      ): DataFrame = {

      val raw = col(predictionColumn).cast("double")

      df.withColumn(
          "predicted_demand",
          when(
            raw.isNull ||
              isnan(raw) ||
              abs(raw) === Double.PositiveInfinity,
            lit(null).cast("double")
          ).otherwise(greatest(raw, lit(0.0)))
        )
        .withColumn(
          "absolute_error",
          abs(col("actual_demand") - col("predicted_demand"))
        )
        .withColumn(
          "squared_error",
          pow(col("actual_demand") - col("predicted_demand"), 2)
        )
        .withColumn("model_version", lit(version))
        .withColumn("model_type", lit(modelType))
        .select(
          "pickup_community_area",
          "window_start",
          "window_end",
          "day_of_week",
          "hour",
          "minute",
          "time_slot",
          "is_weekend",
          "actual_demand",
          "predicted_demand",
          "absolute_error",
          "squared_error",
          "dataset_split",
          "model_version",
          "model_type"
        )
    }

    // 3. Historical Average v2
    println("========== Historical Average v2 ==========")

    val historicalModelDF = spark.read
      .parquet("data/models/v2_historical_average")
      .select(
        col("pickup_community_area"),
        col("day_of_week"),
        col("time_slot"),
        col("predicted_demand").alias("historical_prediction")
      )

    val v2Predictions = prepareResults(
      holdoutDF.join(historicalModelDF, patternKeys, "left"),
      "historical_prediction",
      "v2",
      "historical_average"
    )

    // 4. Load frozen Random Forest historical features
    val rfFeaturesDF = spark.read
      .parquet("data/models/v4_historical_features")

    val rfInputDF = holdoutDF
      .join(rfFeaturesDF, patternKeys, "left")
      .persist(StorageLevel.DISK_ONLY)

    require(rfInputDF.count() == holdoutCount,
      "Unexpected Random Forest input count")

    // 5. Recent Average baseline
    println("========== Recent Average Baseline ==========")

    val recentPredictions = prepareResults(
      rfInputDF,
      "recent_historical_demand",
      "recent_baseline",
      "recent_average_28_days"
    )

    // 6. Enhanced Linear Regression v3
    println("========== Linear Regression v3 ==========")

    val lrFeaturesDF = spark.read
      .parquet("data/models/v3_historical_features")
      .select(
        col("pickup_community_area"),
        col("day_of_week"),
        col("time_slot"),
        col("historical_average").alias("historical_demand")
      )

    val lrInputDF = holdoutDF
      .join(lrFeaturesDF, patternKeys, "left")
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

    val lrModel = PipelineModel.load(
      "data/models/v3_linear_regression"
    )

    val v3Predictions = prepareResults(
      lrModel.transform(lrInputDF),
      "prediction",
      "v3",
      "linear_regression"
    )

    // 7. Random Forest v4 - Residual Learning
    println("========== Random Forest v4 ==========")

    val rfModel = PipelineModel.load(
      "data/models/v4_random_forest"
    )

    val rfRawPredictions = rfModel
      .transform(rfInputDF)
      .withColumn(
        "final_prediction",
        col("historical_demand") + col("prediction")
      )

    val v4Predictions = prepareResults(
      rfRawPredictions,
      "final_prediction",
      "v4",
      "random_forest"
    )

    // 8. Combine all model predictions
    val allPredictionsDF = v2Predictions
      .unionByName(recentPredictions)
      .unionByName(v3Predictions)
      .unionByName(v4Predictions)
      .persist(StorageLevel.DISK_ONLY)

    val totalPredictions = allPredictionsDF.count()

    val invalidPredictions = allPredictionsDF
      .filter(
        col("predicted_demand").isNull ||
          isnan(col("predicted_demand")) ||
          abs(col("predicted_demand")) === Double.PositiveInfinity
      )
      .count()

    println("========== Prediction Verification ==========")
    println(s"Total Predictions: $totalPredictions")
    println(s"Invalid Predictions: $invalidPredictions")

    require(totalPredictions == holdoutCount * 4,
      "Unexpected prediction count")

    require(invalidPredictions == 0,
      "Invalid predictions detected")

    val modelCountsDF = allPredictionsDF
      .groupBy("model_version")
      .count()

    modelCountsDF.show(false)

    require(
      modelCountsDF.count() == 4 &&
        modelCountsDF.filter(col("count") =!= holdoutCount).count() == 0,
      "Incomplete model predictions"
    )

    // 9. Calculate evaluation metrics
    def evaluate(
                  df: DataFrame,
                  groupColumns: Seq[String]
                ): DataFrame = {

      df.groupBy(groupColumns.map(col): _*)
        .agg(
          count("*").alias("evaluated_records"),
          avg("absolute_error").alias("MAE"),
          sqrt(avg("squared_error")).alias("RMSE"),
          max("absolute_error").alias("max_absolute_error"),
          avg("actual_demand").alias("mean_actual_demand"),
          avg("predicted_demand").alias("mean_predicted_demand"),
          avg(
            col("predicted_demand") - col("actual_demand")
          ).alias("bias")
        )
    }

    val modelColumns = Seq(
      "model_version",
      "model_type"
    )

    // 10. Overall evaluation
    println("========== Overall Holdout Evaluation ==========")

    val overallDF = evaluate(
      allPredictionsDF,
      modelColumns
    ).orderBy("MAE")

    overallDF.show(false)

    // 11. Positive and zero demand evaluation
    println("========== Demand Type Evaluation ==========")

    val demandTypeDF = allPredictionsDF
      .withColumn(
        "demand_type",
        when(col("actual_demand") === 0, "zero")
          .otherwise("positive")
      )

    val demandEvaluationDF = evaluate(
      demandTypeDF,
      modelColumns :+ "demand_type"
    ).orderBy("demand_type", "MAE")

    demandEvaluationDF.show(20, false)

    // 12. High demand areas evaluation
    println("========== High Demand Areas ==========")

    val areaEvaluationDF = evaluate(
      allPredictionsDF.filter(
        col("pickup_community_area").isin(8, 32, 76)
      ),
      modelColumns :+ "pickup_community_area"
    ).orderBy("pickup_community_area", "MAE")

    areaEvaluationDF.show(30, false)

    // 13. Compare actual and predicted demand
    println("========== Random Forest Prediction Samples ==========")

    allPredictionsDF
      .filter(
        col("model_version") === "v4" &&
          col("pickup_community_area") === 8
      )
      .select(
        "window_start",
        "actual_demand",
        "predicted_demand",
        "absolute_error"
      )
      .orderBy("window_start")
      .show(15, false)

    // 14. Save holdout predictions
    println("========== Saving Holdout Results ==========")

    val predictionPath =
      "data/predictions/final_holdout"

    allPredictionsDF.write
      .mode("overwrite")
      .partitionBy("model_version")
      .parquet(predictionPath)

    overallDF.write
      .mode("overwrite")
      .parquet("data/evaluation/holdout_overall")

    demandEvaluationDF.write
      .mode("overwrite")
      .parquet("data/evaluation/holdout_demand_types")

    areaEvaluationDF.write
      .mode("overwrite")
      .parquet("data/evaluation/holdout_high_demand_areas")

    // 15. Verify saved results
    val savedPredictions = spark.read
      .parquet(predictionPath)
      .count()

    val savedModels = spark.read
      .parquet("data/evaluation/holdout_overall")
      .count()

    val saveVerification =
      savedPredictions == totalPredictions &&
        savedModels == 4

    println("========== Save Verification ==========")
    println(s"Saved Predictions: $savedPredictions")
    println(s"Evaluated Models: $savedModels")
    println(s"Save Verification: $saveVerification")

    require(saveVerification, "Save verification failed")

    // 16. Release cached datasets
    allPredictionsDF.unpersist()
    rfInputDF.unpersist()
    holdoutDF.unpersist()

    spark.stop()
  }
}