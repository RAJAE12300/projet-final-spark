import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.tuning.{CrossValidator, ParamGridBuilder}

/**
 * Rajae Fdili — Airbnb, questions 6 à 9.
 * Réutilise le prétraitement (Aya) et le pipeline Random Forest (Khadija).
 * La validation et le choix des paramètres utilisent exclusivement les données d'entraînement.
 */
object AirbnbTask3 {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Airbnb - Validation croisee et prediction")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      val seed = 42L
      val dataPath = args.headOption.getOrElse("data/airbnb-data.csv")
      val data = AirbnbPreprocessing.preprocess(AirbnbPreprocessing.load(spark, dataPath)).cache()
      val total = data.count()
      val Array(trainingRaw, testRaw) = data.randomSplit(Array(0.8, 0.2), seed)
      val numFolds = 3

      // Q6 : les 3 plis de validation sont construits UNIQUEMENT à partir des 80 %.
      // Le hash de l'identifiant composite rend l'affectation des annonces reproductible.
      val training = trainingRaw.withColumn("cv_fold",
        pmod(xxhash64(col("id")), lit(numFolds)).cast("int")).cache()
      val test = testRaw.cache()
      val trainCount = training.count()
      val testCount = test.count()

      println("\n=== Q6 : Entraînement, validation et test ===")
      println(s"Total : $total | Entrainement : $trainCount | Test : $testCount")
      println("Effectifs des plis de validation (le test reste isole) :")
      training.groupBy("cv_fold").count().orderBy("cv_fold").show(numFolds, truncate = false)

      // Q7 : reprendre exactement les mêmes transformations et le même estimateur.
      // Les transformations sont ajustées à nouveau dans chaque pli, sans fuite de données.
      val (pipeline, rf) = AirbnbPipeline.buildPipeline()
      val paramGrid = new ParamGridBuilder()
        .addGrid(rf.numTrees, Array(20, 40))
        .addGrid(rf.maxDepth, Array(5, 9))
        .build()
      println(s"\n=== Q7 : Grille d'hyperparametres (${paramGrid.length} configurations) ===")
      paramGrid.zipWithIndex.foreach { case (params, i) =>
        println(s"${i + 1}. numTrees=${params(rf.numTrees)}, maxDepth=${params(rf.maxDepth)}")
      }

      // Q8 : minimiser la RMSE moyenne des 3 plis, puis réentraîner le meilleur
      // pipeline sur l'intégralité des données d'entraînement (comportement CrossValidator).
      val evaluator = new RegressionEvaluator()
        .setLabelCol("price")
        .setPredictionCol("prediction")
        .setMetricName("rmse")
      val cv = new CrossValidator()
        .setEstimator(pipeline)
        .setEstimatorParamMaps(paramGrid)
        .setEvaluator(evaluator)
        .setNumFolds(numFolds)
        .setFoldCol("cv_fold")
        .setSeed(seed)
        .setParallelism(1)

      println("\n=== Q8 : Cross Validation (RMSE) ===")
      println(s"${paramGrid.length * numFolds} entrainements de validation + reentrainement final.")
      val cvModel = cv.fit(training)
      val ranked = paramGrid.zip(cvModel.avgMetrics).sortBy(_._2)
      ranked.zipWithIndex.foreach { case ((params, rmse), i) =>
        println(f"${i + 1}%d. arbres=${params(rf.numTrees)}%d | profondeur=${params(rf.maxDepth)}%d | RMSE CV=$rmse%.4f")
      }
      val (bestParams, bestCvRmse) = ranked.head
      println(f"Meilleurs parametres : numTrees=${bestParams(rf.numTrees)}%d, maxDepth=${bestParams(rf.maxDepth)}%d")
      println(f"Meilleure RMSE moyenne CV : $bestCvRmse%.4f")

      // Q9 : le meilleur modèle a été choisi sans consulter les labels du test.
      val bestModel = cvModel.bestModel.asInstanceOf[PipelineModel]
      val predictions = bestModel.transform(test).cache()
      val rmseTest = evaluator.evaluate(predictions)
      val maeTest = new RegressionEvaluator().setLabelCol("price")
        .setPredictionCol("prediction").setMetricName("mae").evaluate(predictions)
      val r2Test = new RegressionEvaluator().setLabelCol("price")
        .setPredictionCol("prediction").setMetricName("r2").evaluate(predictions)

      // Référence simple : prédire systématiquement le prix moyen du train.
      val trainMean = training.agg(avg("price")).first().getDouble(0)
      val baselineRmse = evaluator.evaluate(test.withColumn("prediction", lit(trainMean)))

      println("\n=== Q9 : Evaluation finale sur les 20 % de test ===")
      println(f"RMSE test : $rmseTest%.4f")
      println(f"MAE test  : $maeTest%.4f")
      println(f"R2 test   : $r2Test%.4f")
      println(f"RMSE de reference (prix moyen du train) : $baselineRmse%.4f")
      if (baselineRmse > 0.0) {
        println(f"Reduction de RMSE par rapport a la reference : ${100.0 * (baselineRmse - rmseTest) / baselineRmse}%.2f %%")
      }

      println("\n=== Q9 : Exemples de predictions ===")
      predictions.select(
        col("id"), col("neighbourhood"), col("room_type"),
        round(col("price"), 2).as("prix_reel"),
        round(col("prediction"), 2).as("prix_predit"),
        round(abs(col("price") - col("prediction")), 2).as("erreur_absolue")
      ).orderBy("id").show(20, truncate = false)

      println("Interpretation : RMSE et MAE plus faibles = erreurs plus faibles ;")
      println("R2 indique la part de variance expliquee (peut etre negatif sur le test).")
      println("Les prix extremes peuvent peser fortement dans la RMSE.")

      predictions.unpersist()
      training.unpersist()
      test.unpersist()
      data.unpersist()
    } finally spark.stop()
  }
}
