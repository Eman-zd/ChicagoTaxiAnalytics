import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.DataFrame
import org.apache.spark.storage.StorageLevel

import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.feature.{
  StringIndexer,
  VectorAssembler
}
import org.apache.spark.ml.regression.RandomForestRegressor

object RandomForestForecast {

  // Define Random Forest configurations
  case class RFConfig(
                       name: String,
                       numTrees: Int,
                       maxDepth: Int,
                       minInstances: Int
                     )

  // Store configuration evaluation results
  case class EvaluationResult(
                               config: String,
                               numTrees: Int,
                               maxDepth: Int,
                               minInstances: Int,
                               MAE: Double,
                               RMSE: Double,
                               bias: Double,
                               trainingTime: Double
                             )

  def main(args: Array[String]): Unit = {

    // Create Spark session
    val spark = SparkSession.builder()
      .appName("Enhanced Random Forest Demand Forecast")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config(
        "spark.sql.session.timeZone",
        "America/Chicago"
      )
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    import spark.implicits._

    val totalStartTime = System.nanoTime()

    // ==========================================
    // 1. Load forecasting dataset
    // ==========================================

    val featuresDF = spark.read.parquet(
      "data/historical/processed/forecast_features_jan_apr_2024"
    )

    // Prepare original demand label
    val preparedDF = featuresDF
      .withColumn(
        "label",
        col("trip_count").cast("double")
      )

    // Select chronological datasets
    val trainDF = preparedDF
      .filter(col("dataset_split") === "train")

    val validationDF = preparedDF
      .filter(col("dataset_split") === "validation")

    val validationCount = validationDF.count()

    println("========== Original Dataset ==========")
    println(s"Training Records: ${trainDF.count()}")
    println(s"Validation Records: $validationCount")

    // Define historical demand pattern keys
    val patternKeys = Seq(
      "pickup_community_area",
      "day_of_week",
      "time_slot"
    )

    // ==========================================
    // 2. Historical statistical features
    // ==========================================

    // Build features using past observations only
    def buildHistoricalFeatures(
                                 cutoff: String
                               ): DataFrame = {

      val cutoffTimestamp =
        lit(cutoff).cast("timestamp")

      val pastDF = trainDF.filter(
        col("window_end") <= cutoffTimestamp
      )

      val recentStart =
        cutoffTimestamp - expr("INTERVAL 28 DAYS")

      pastDF
        .groupBy(patternKeys.map(col): _*)
        .agg(

          // Historical average demand
          avg("label")
            .alias("historical_demand"),

          // Average demand during the last 28 days
          avg(
            when(
              col("window_start") >= recentStart,
              col("label")
            )
          ).alias("recent_historical_demand"),

          // Historical median demand
          percentile_approx(
            col("label"),
            lit(0.5),
            lit(1000)
          ).alias("historical_median"),

          // Historical demand variability
          stddev_pop("label")
            .alias("historical_stddev"),

          // Proportion of zero-demand windows
          avg(
            when(col("label") === 0, 1.0)
              .otherwise(0.0)
          ).alias("zero_demand_ratio"),

          // Number of historical observations
          count("*").alias("training_samples")
        )

        // Handle missing recent statistics
        .withColumn(
          "recent_historical_demand",
          coalesce(
            col("recent_historical_demand"),
            col("historical_demand")
          )
        )

        // Measure recent demand growth
        .withColumn(
          "demand_growth_ratio",
          (
            col("recent_historical_demand") -
              col("historical_demand")
            ) / (
            col("historical_demand") + lit(1.0)
            )
        )
    }

    // Prepare features for a chronological period
    def preparePeriod(
                       targetDF: DataFrame,
                       start: String,
                       end: String
                     ): DataFrame = {

      val historicalDF =
        buildHistoricalFeatures(start)

      targetDF
        .filter(
          col("window_start") >=
            lit(start).cast("timestamp") &&
            col("window_end") <=
              lit(end).cast("timestamp")
        )
        .join(
          historicalDF,
          patternKeys,
          "left"
        )
    }

    println("========== Preparing Features ==========")

    val featureStartTime = System.nanoTime()

    // Use January history to prepare February records
    val februaryDF = preparePeriod(
      trainDF,
      "2024-02-01 00:00:00",
      "2024-03-01 00:00:00"
    )

    // Use January-February history for March records
    val marchDF = preparePeriod(
      trainDF,
      "2024-03-01 00:00:00",
      "2024-04-01 00:00:00"
    )

    // Combine chronological training records
    val enhancedTrainDF = februaryDF
      .unionByName(marchDF)
      .persist(StorageLevel.DISK_ONLY)

    // Build historical features for April predictions
    val historicalFeaturesDF =
      buildHistoricalFeatures(
        "2024-04-01 00:00:00"
      ).persist(StorageLevel.DISK_ONLY)

    // Prepare validation records
    val enhancedValidationDF = validationDF
      .join(
        historicalFeaturesDF,
        patternKeys,
        "left"
      )
      .persist(StorageLevel.DISK_ONLY)

    val enhancedTrainCount =
      enhancedTrainDF.count()

    val enhancedValidationCount =
      enhancedValidationDF.count()

    // Check missing or invalid statistical features
    val statisticalFeatures = Seq(
      "historical_demand",
      "recent_historical_demand",
      "historical_median",
      "historical_stddev",
      "zero_demand_ratio",
      "demand_growth_ratio"
    )

    def missingFeatures(df: DataFrame): Long = {

      val invalidCondition = statisticalFeatures
        .map { feature =>
          col(feature).isNull ||
            isnan(col(feature)) ||
            abs(col(feature)) ===
              lit(Double.PositiveInfinity)
        }
        .reduce(_ || _)

      df.filter(invalidCondition).count()
    }

    val missingTrainFeatures =
      missingFeatures(enhancedTrainDF)

    val missingValidationFeatures =
      missingFeatures(enhancedValidationDF)

    require(
      enhancedTrainCount > 0,
      "Empty enhanced training dataset"
    )

    require(
      validationCount > 0,
      "Empty validation dataset"
    )

    require(
      missingTrainFeatures == 0,
      "Missing or invalid training features"
    )

    require(
      missingValidationFeatures == 0,
      "Missing or invalid validation features"
    )

    require(
      enhancedValidationCount == validationCount,
      "Validation count mismatch"
    )

    println(s"Enhanced Training Records: $enhancedTrainCount")
    println(s"Enhanced Validation Records: $enhancedValidationCount")
    println(s"Missing Training Features: $missingTrainFeatures")
    println(s"Missing Validation Features: $missingValidationFeatures")

    // Display enhanced feature samples
    println("========== Feature Samples ==========")

    enhancedTrainDF.select(
      "pickup_community_area",
      "window_start",
      "trip_count",
      "historical_demand",
      "recent_historical_demand",
      "historical_median",
      "historical_stddev",
      "zero_demand_ratio",
      "demand_growth_ratio"
    ).show(10, false)

    // ==========================================
    // 3. Categorical encoding
    // ==========================================

    // Encode categorical features
    val indexer = new StringIndexer()
      .setInputCols(Array(
        "pickup_community_area",
        "day_of_week",
        "time_slot"
      ))
      .setOutputCols(Array(
        "area_index",
        "day_index",
        "slot_index"
      ))
      .setHandleInvalid("keep")

    // Fit encoding using training data only
    val indexerModel =
      indexer.fit(enhancedTrainDF)

    // Assemble enhanced model features
    val assembler = new VectorAssembler()
      .setInputCols(Array(
        "area_index",
        "day_index",
        "slot_index",
        "is_weekend",
        "historical_demand",
        "recent_historical_demand",
        "historical_median",
        "historical_stddev",
        "zero_demand_ratio",
        "demand_growth_ratio"
      ))
      .setOutputCol("features")

    // ==========================================
    // 4. Residual Learning
    // ==========================================

    // Learn the difference from the historical baseline
    val trainingVectorsDF = assembler
      .transform(
        indexerModel.transform(enhancedTrainDF)
      )
      .withColumn(
        "residual",
        col("label") - col("historical_demand")
      )
      .select(
        "features",
        "residual"
      )
      .persist(StorageLevel.DISK_ONLY)

    val trainingVectorCount =
      trainingVectorsDF.count()

    require(
      trainingVectorCount == enhancedTrainCount,
      "Training vector count mismatch"
    )

    val featurePreparationTime =
      (System.nanoTime() - featureStartTime) / 1e9

    println("========== Residual Training Dataset ==========")
    println(s"Training Vectors: $trainingVectorCount")

    println(
      f"Feature Preparation Time: $featurePreparationTime%.2f seconds"
    )

    // Release enhanced training cache
    enhancedTrainDF.unpersist()

    // ==========================================
    // 5. Baseline evaluation
    // ==========================================

    // Evaluate historical and recent averages
    println("========== Baseline Comparison ==========")

    enhancedValidationDF.agg(

      avg(
        abs(
          col("label") -
            col("historical_demand")
        )
      ).alias("historical_MAE"),

      sqrt(
        avg(
          pow(
            col("label") -
              col("historical_demand"),
            2
          )
        )
      ).alias("historical_RMSE"),

      avg(
        abs(
          col("label") -
            col("recent_historical_demand")
        )
      ).alias("recent_MAE"),

      sqrt(
        avg(
          pow(
            col("label") -
              col("recent_historical_demand"),
            2
          )
        )
      ).alias("recent_RMSE")

    ).show(false)

    // ==========================================
    // 6. Prediction function
    // ==========================================

    // Combine historical baseline and RF correction
    def generatePredictions(
                             model: PipelineModel,
                             df: DataFrame
                           ): DataFrame = {

      model.transform(df)
        .withColumnRenamed(
          "trip_count",
          "actual_demand"
        )

        // Random Forest predicts the residual
        .withColumn(
          "predicted_residual",
          col("prediction")
        )

        // Add the predicted correction to the baseline
        .withColumn(
          "raw_prediction",
          col("historical_demand") +
            col("predicted_residual")
        )

        // Validate and prevent negative demand
        .withColumn(
          "predicted_demand",
          when(
            col("raw_prediction").isNull ||
              isnan(col("raw_prediction")) ||
              abs(col("raw_prediction")) ===
                lit(Double.PositiveInfinity),
            lit(null).cast("double")
          ).otherwise(
            greatest(
              lit(0.0),
              col("raw_prediction")
            )
          )
        )

        // Calculate prediction errors
        .withColumn(
          "absolute_error",
          abs(
            col("actual_demand") -
              col("predicted_demand")
          )
        )
        .withColumn(
          "squared_error",
          pow(
            col("actual_demand") -
              col("predicted_demand"),
            2
          )
        )
    }

    // ==========================================
    // 7. Hyperparameter Tuning
    // ==========================================

    // Define three configurations
    val configurations = Seq(
      RFConfig("A", 20, 5, 20),
      RFConfig("B", 30, 8, 10),
      RFConfig("C", 50, 10, 5)
    )

    var results =
      Vector.empty[EvaluationResult]

    var bestMAE =
      Double.PositiveInfinity

    var bestRMSE =
      Double.PositiveInfinity

    var bestModel: Option[PipelineModel] =
      None

    var bestConfig = ""

    // Train configurations sequentially
    configurations.foreach { config =>

      println(
        s"========== Configuration ${config.name} =========="
      )

      println(s"Number of Trees: ${config.numTrees}")
      println(s"Maximum Depth: ${config.maxDepth}")
      println(s"Minimum Instances: ${config.minInstances}")

      // Configure Random Forest regression
      val rf = new RandomForestRegressor()
        .setFeaturesCol("features")
        .setLabelCol("residual")
        .setPredictionCol("prediction")
        .setNumTrees(config.numTrees)
        .setMaxDepth(config.maxDepth)
        .setMaxBins(128)
        .setMinInstancesPerNode(config.minInstances)
        .setSubsamplingRate(0.8)
        .setFeatureSubsetStrategy("auto")
        .setMaxMemoryInMB(128)
        .setSeed(42L)

      println("Training Started...")

      // Measure model training time
      val startTime = System.nanoTime()

      val rfModel = rf.fit(trainingVectorsDF)

      val trainingTime =
        (System.nanoTime() - startTime) / 1e9

      println("Training Completed")

      println(
        f"Training Time: $trainingTime%.2f seconds"
      )

      // Combine fitted preprocessing and regression stages
      val pipeline = new Pipeline()
        .setStages(Array(
          indexerModel,
          assembler,
          rfModel
        ))

      // Assemble the pipeline using enhanced features
      val model = pipeline.fit(enhancedTrainDF)

      // Generate validation predictions
      val predictionsDF = generatePredictions(
        model,
        enhancedValidationDF
      ).persist(StorageLevel.DISK_ONLY)

      val predictionCount =
        predictionsDF.count()

      val invalidCount = predictionsDF
        .filter(col("predicted_demand").isNull)
        .count()

      require(
        invalidCount == 0,
        "Invalid predictions detected"
      )

      require(
        predictionCount == validationCount,
        "Prediction count mismatch"
      )

      // Calculate validation metrics
      val metrics = predictionsDF.agg(

        avg("absolute_error")
          .alias("MAE"),

        sqrt(avg("squared_error"))
          .alias("RMSE"),

        avg(
          col("predicted_demand") -
            col("actual_demand")
        ).alias("bias")

      ).first()

      val mae =
        metrics.getAs[Double]("MAE")

      val rmse =
        metrics.getAs[Double]("RMSE")

      val bias =
        metrics.getAs[Double]("bias")

      println(s"Prediction Records: $predictionCount")
      println(s"Invalid Predictions: $invalidCount")
      println(f"MAE: $mae%.4f")
      println(f"RMSE: $rmse%.4f")
      println(f"Bias: $bias%.4f")

      // Store configuration results
      results = results :+ EvaluationResult(
        config.name,
        config.numTrees,
        config.maxDepth,
        config.minInstances,
        mae,
        rmse,
        bias,
        trainingTime
      )

      // Select the best model using validation MAE
      // Use RMSE as a tie-breaker
      if (
        mae < bestMAE ||
          (mae == bestMAE && rmse < bestRMSE)
      ) {

        bestMAE = mae
        bestRMSE = rmse
        bestModel = Some(model)
        bestConfig = config.name

        println("New Best Configuration")
      }

      // Release current prediction cache
      predictionsDF.unpersist()
    }

    // Release training vectors after tuning
    trainingVectorsDF.unpersist()

    // ==========================================
    // 8. Configuration comparison
    // ==========================================

    println("========== Configuration Comparison ==========")

    val comparisonDF = results
      .toDF()
      .orderBy("MAE", "RMSE")

    comparisonDF.show(false)

    println(s"Best Configuration: $bestConfig")
    println(f"Best MAE: $bestMAE%.4f")
    println(f"Best RMSE: $bestRMSE%.4f")

    val finalModel = bestModel.getOrElse(
      throw new IllegalStateException(
        "No valid Random Forest model"
      )
    )

    // ==========================================
    // 9. Final validation predictions
    // ==========================================

    val finalPredictionsDF = generatePredictions(
      finalModel,
      enhancedValidationDF
    )
      .withColumn(
        "model_version",
        lit("v4")
      )
      .withColumn(
        "model_type",
        lit("random_forest")
      )
      .withColumn(
        "learning_strategy",
        lit("residual_learning")
      )
      .withColumn(
        "configuration",
        lit(bestConfig)
      )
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
        "recent_historical_demand",
        "historical_median",
        "historical_stddev",
        "zero_demand_ratio",
        "demand_growth_ratio",
        "training_samples",
        "predicted_residual",
        "actual_demand",
        "predicted_demand",
        "absolute_error",
        "squared_error",
        "dataset_split",
        "model_version",
        "model_type",
        "learning_strategy",
        "configuration"
      )
      .persist(StorageLevel.DISK_ONLY)

    val finalPredictionCount =
      finalPredictionsDF.count()

    require(
      finalPredictionCount == validationCount,
      "Final prediction count mismatch"
    )

    // ==========================================
    // 10. Overall evaluation
    // ==========================================

    println("========== Overall Evaluation ==========")

    finalPredictionsDF.agg(

      count("*")
        .alias("evaluated_records"),

      avg("absolute_error")
        .alias("MAE"),

      sqrt(avg("squared_error"))
        .alias("RMSE"),

      max("absolute_error")
        .alias("max_absolute_error"),

      avg("actual_demand")
        .alias("mean_actual_demand"),

      avg("predicted_demand")
        .alias("mean_predicted_demand"),

      avg(
        col("predicted_demand") -
          col("actual_demand")
      ).alias("bias")

    ).show(false)

    // ==========================================
    // 11. Positive demand evaluation
    // ==========================================

    println("========== Positive Demand Evaluation ==========")

    finalPredictionsDF
      .filter(col("actual_demand") > 0)
      .agg(
        count("*").alias("evaluated_records"),
        avg("absolute_error").alias("MAE"),
        sqrt(avg("squared_error")).alias("RMSE")
      )
      .show(false)

    // ==========================================
    // 12. Zero demand evaluation
    // ==========================================

    println("========== Zero Demand Evaluation ==========")

    finalPredictionsDF
      .filter(col("actual_demand") === 0)
      .agg(
        count("*").alias("evaluated_records"),
        avg("absolute_error").alias("MAE"),
        sqrt(avg("squared_error")).alias("RMSE")
      )
      .show(false)

    // ==========================================
    // 13. High-demand areas evaluation
    // ==========================================

    println("========== High Demand Areas Evaluation ==========")

    finalPredictionsDF
      .filter(
        col("pickup_community_area")
          .isin(8, 32, 76)
      )
      .groupBy("pickup_community_area")
      .agg(

        count("*")
          .alias("evaluated_records"),

        avg("absolute_error")
          .alias("MAE"),

        sqrt(avg("squared_error"))
          .alias("RMSE"),

        avg("actual_demand")
          .alias("mean_actual"),

        avg("predicted_demand")
          .alias("mean_predicted"),

        avg(
          col("predicted_demand") -
            col("actual_demand")
        ).alias("bias")
      )
      .orderBy("pickup_community_area")
      .show(false)

    // ==========================================
    // 14. Prediction samples
    // ==========================================

    println("========== Prediction Samples ==========")

    finalPredictionsDF
      .filter(
        col("pickup_community_area") === 8
      )
      .select(
        "pickup_community_area",
        "window_start",
        "historical_demand",
        "recent_historical_demand",
        "predicted_residual",
        "actual_demand",
        "predicted_demand",
        "absolute_error"
      )
      .orderBy("window_start")
      .show(15, false)

    // ==========================================
    // 15. Save selected model and results
    // ==========================================

    println("========== Saving Results ==========")

    // Save best fitted Random Forest pipeline
    finalModel.write
      .overwrite()
      .save("data/models/v4_random_forest")

    // Save historical statistics for future predictions
    historicalFeaturesDF.write
      .mode("overwrite")
      .parquet(
        "data/models/v4_historical_features"
      )

    // Save hyperparameter tuning results
    comparisonDF.write
      .mode("overwrite")
      .parquet(
        "data/models/v4_tuning_results"
      )

    // Save validation predictions
    finalPredictionsDF.write
      .mode("overwrite")
      .parquet(
        "data/predictions/v4_validation"
      )

    // ==========================================
    // 16. Save verification
    // ==========================================

    val savedCount = spark.read
      .parquet(
        "data/predictions/v4_validation"
      )
      .count()

    val savedConfigurations = spark.read
      .parquet(
        "data/models/v4_tuning_results"
      )
      .count()

    println("========== Save Verification ==========")

    println(s"Saved Predictions: $savedCount")

    println(
      s"Saved Configurations: $savedConfigurations"
    )

    println(
      s"Save Verification: ${savedCount == validationCount}"
    )

    require(
      savedCount == validationCount,
      "Saved prediction count mismatch"
    )

    require(
      savedConfigurations == configurations.size,
      "Saved configuration count mismatch"
    )

    // ==========================================
    // 17. Release resources
    // ==========================================

    enhancedValidationDF.unpersist()
    historicalFeaturesDF.unpersist()
    finalPredictionsDF.unpersist()

    val totalExecutionTime =
      (System.nanoTime() - totalStartTime) / 1e9

    println("========== Execution Summary ==========")

    println(s"Selected Configuration: $bestConfig")
    println(f"Final MAE: $bestMAE%.4f")
    println(f"Final RMSE: $bestRMSE%.4f")

    println(
      f"Total Execution Time: $totalExecutionTime%.2f seconds"
    )

    spark.stop()
  }
}