import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{LogisticRegression, RandomForestClassifier}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object IntrusionWeights {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Poids de classes")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train0 = IntrusionFeatures.addTarget(IntrusionSplit.loadTrain(spark))
    val test   = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))
    val featureCols = IntrusionFeatures.featureColumns(train0)

    // Poids : les attaques (minoritaires) pèsent plus que le trafic normal
    val nAttaque = train0.filter(col("is_attack") === 1.0).count().toDouble
    val nNormal  = train0.filter(col("is_attack") === 0.0).count().toDouble
    val poidsAttaque = nNormal / nAttaque
    println(f"=== Poids d'une attaque : $poidsAttaque%.2f | Poids du trafic normal : 1.00")

    val train = train0.withColumn("poids",
      when(col("is_attack") === 1.0, poidsAttaque).otherwise(1.0))

    // Logistic Regression avec poids
    val lr = new LogisticRegression()
      .setLabelCol("is_attack").setFeaturesCol("features")
      .setWeightCol("poids").setMaxIter(20)
    val modelLr = new Pipeline()
      .setStages(IntrusionModeling.commonStages(featureCols) :+ lr).fit(train)
    IntrusionModeling.evaluate("Logistic Regression (avec poids)", modelLr.transform(test))

    // Random Forest avec poids
    val rf = new RandomForestClassifier()
      .setLabelCol("is_attack").setFeaturesCol("features")
      .setWeightCol("poids")
      .setNumTrees(20).setMaxDepth(10).setSeed(42)
    val modelRf = new Pipeline()
      .setStages(IntrusionModeling.commonStages(featureCols) :+ rf).fit(train)
    IntrusionModeling.evaluate("Random Forest (avec poids)", modelRf.transform(test))

    spark.stop()
  }
}