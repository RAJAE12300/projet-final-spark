import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.NumericType

object IntrusionFeatures {

  /** Colonnes qui ne sont PAS données au modèle */
  val excluded: Seq[String] =
    Seq("Flow ID", "Source IP", "Destination IP", "Timestamp", "Source Port",
      "Label", "is_attack")

  /** Colonnes d'entrée du modèle : toutes les autres */
  def featureColumns(df: DataFrame): Array[String] =
    df.columns.filterNot(excluded.contains)

  /** Cible binaire : 0.0 = BENIGN, 1.0 = attaque */
  def addTarget(df: DataFrame): DataFrame =
    df.withColumn("is_attack", when(col("Label") === "BENIGN", 0.0).otherwise(1.0))

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Variables")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train = addTarget(IntrusionSplit.loadTrain(spark))
    val test  = addTarget(IntrusionSplit.loadTest(spark))

    val features = featureColumns(train)
    println(s"=== Nombre de variables d'entrée : ${features.length}")

    val nonNumeriques = train.schema.fields
      .filter(f => features.contains(f.name) && !f.dataType.isInstanceOf[NumericType])
      .map(_.name)
    println(s"=== Variables d'entrée non numériques : ${nonNumeriques.mkString(", ")}")

    println("=== Liste des variables d'entrée ===")
    features.foreach(c => println(s"[$c]"))

    for ((nom, df) <- Seq("Entraînement" -> train, "Test" -> test)) {
      println(s"=== Cible is_attack : $nom ===")
      df.groupBy("is_attack").count()
        .withColumn("pourcentage", round(col("count") * 100.0 / df.count(), 2))
        .orderBy("is_attack")
        .show()
    }

    spark.stop()
  }
}