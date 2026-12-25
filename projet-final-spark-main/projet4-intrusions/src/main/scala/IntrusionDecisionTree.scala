import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.sql.SparkSession

object IntrusionDecisionTree {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Decision Tree")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train = IntrusionFeatures.addTarget(IntrusionSplit.loadTrain(spark))
    val test  = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))
    val featureCols = IntrusionFeatures.featureColumns(train)
    println(s"=== Variables d'entrée : ${featureCols.length}")

    val dt = new DecisionTreeClassifier()
      .setLabelCol("is_attack")
      .setFeaturesCol("features")
      .setMaxDepth(10)
      .setSeed(42)

    val pipeline = new Pipeline()
      .setStages(IntrusionModeling.commonStages(featureCols) :+ dt)

    val debut = System.nanoTime()
    val model = pipeline.fit(train)
    println(f"=== Temps d'entraînement : ${(System.nanoTime() - debut) / 1e9}%.0f secondes")

    IntrusionModeling.evaluate("Decision Tree", model.transform(test))

    spark.stop()
  }
}