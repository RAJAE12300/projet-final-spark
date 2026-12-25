import org.apache.spark.ml.PipelineModel
import org.apache.spark.sql.SparkSession

object IntrusionCheckModel {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Verification du modele sauvegarde")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val test = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))

    // Rechargement du modèle depuis le disque
    val model = PipelineModel.load("models/rf_pipeline")

    // Prédiction sur un échantillon, en gardant les colonnes d'identification
    val echantillon = test.limit(2000)
    val resultat = model.transform(echantillon)

    println("=== Exemples de prédictions (modèle rechargé) ===")
    resultat
      .select("Source IP", "Destination IP", "Protocol", "Timestamp",
        "Label", "is_attack", "prediction")
      .show(10, truncate = false)

    spark.stop()
  }
}