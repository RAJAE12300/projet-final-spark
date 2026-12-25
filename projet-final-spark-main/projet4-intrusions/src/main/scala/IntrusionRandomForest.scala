import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.sql.SparkSession

object IntrusionRandomForest {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Random Forest")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train = IntrusionFeatures.addTarget(IntrusionSplit.loadTrain(spark))
    val test  = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))
    val featureCols = IntrusionFeatures.featureColumns(train)
    println(s"=== Variables d'entrée : ${featureCols.length}")

    val rf = new RandomForestClassifier()
      .setLabelCol("is_attack")
      .setFeaturesCol("features")
      .setNumTrees(20)
      .setMaxDepth(10)
      .setSeed(42)

    val pipeline = new Pipeline()
      .setStages(IntrusionModeling.commonStages(featureCols) :+ rf)

    val debut = System.nanoTime()
    val model = pipeline.fit(train)
    println(f"=== Temps d'entraînement : ${(System.nanoTime() - debut) / 1e9}%.0f secondes")

    IntrusionModeling.evaluate("Random Forest", model.transform(test))

    // Sauvegarde du pipeline complet (transformations + Random Forest)
    model.write.overwrite().save("models/rf_pipeline")

    // Sauvegarde de la liste des variables d'entrée (pour Aya)
    import spark.implicits._
    featureCols.toSeq.toDF("variable")
      .coalesce(1)
      .write.mode("overwrite").option("header", "true")
      .csv("models/rf_features")

    println("=== Modèle sauvegardé dans : models/rf_pipeline")
    println(s"=== Variables sauvegardées : ${featureCols.length}")

    spark.stop()
  }
}