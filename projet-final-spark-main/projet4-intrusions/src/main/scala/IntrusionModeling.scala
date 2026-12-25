import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.feature.{StandardScaler, VectorAssembler}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object IntrusionModeling {

  /** Étapes communes à tous les modèles : assembler les 78 variables, puis les mettre à l'échelle */
  def commonStages(featureCols: Array[String]): Array[PipelineStage] = {
    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features_raw")
      .setHandleInvalid("keep")   // un NaN en streaming ne doit pas arrêter la détection
    val scaler = new StandardScaler()
      .setInputCol("features_raw")
      .setOutputCol("features")
      .setWithMean(false)          // garde les vecteurs creux, plus léger
      .setWithStd(true)
    Array(assembler, scaler)
  }

  /** Affiche les mesures demandées. Classe positive = attaque (1.0) */
  def evaluate(name: String, predictions: DataFrame): Unit = {
    val c = predictions.groupBy("is_attack", "prediction").count().collect()
      .map(r => ((r.getDouble(0), r.getDouble(1)), r.getLong(2))).toMap
    val tp = c.getOrElse((1.0, 1.0), 0L).toDouble
    val fp = c.getOrElse((0.0, 1.0), 0L).toDouble
    val tn = c.getOrElse((0.0, 0.0), 0L).toDouble
    val fn = c.getOrElse((1.0, 0.0), 0L).toDouble

    val accuracy  = (tp + tn) / (tp + tn + fp + fn)
    val precision = if (tp + fp > 0) tp / (tp + fp) else 0.0
    val recall    = if (tp + fn > 0) tp / (tp + fn) else 0.0
    val f1        = if (precision + recall > 0) 2 * precision * recall / (precision + recall) else 0.0
    val fpr       = if (fp + tn > 0) fp / (fp + tn) else 0.0

    println(s"=== Résultats : $name ===")
    println(f"Accuracy  : $accuracy%.4f")
    println(f"Precision : $precision%.4f")
    println(f"Recall    : $recall%.4f")
    println(f"F1-score  : $f1%.4f")
    println(f"Taux de faux positifs : $fpr%.4f")
    println("Matrice de confusion (lignes = réalité, colonnes = prédiction)")
    println(f"                 prédit normal   prédit attaque")
    println(f"réel normal      ${tn.toLong}%13d   ${fp.toLong}%14d")
    println(f"réel attaque     ${fn.toLong}%13d   ${tp.toLong}%14d")
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Logistic Regression")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train = IntrusionFeatures.addTarget(IntrusionSplit.loadTrain(spark))
    val test  = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))
    val featureCols = IntrusionFeatures.featureColumns(train)
    println(s"=== Variables d'entrée : ${featureCols.length}")

    val lr = new LogisticRegression()
      .setLabelCol("is_attack")
      .setFeaturesCol("features")
      .setMaxIter(20)

    val pipeline = new Pipeline().setStages(commonStages(featureCols) :+ lr)

    val debut = System.nanoTime()
    val model = pipeline.fit(train)
    println(f"=== Temps d'entrainement : ${(System.nanoTime() - debut) / 1e9}%.0f secondes")

    evaluate("Logistic Regression", model.transform(test))

    spark.stop()
  }
}