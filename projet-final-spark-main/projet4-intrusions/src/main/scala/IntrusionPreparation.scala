import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object IntrusionPreparation {

  /** Lecture des 8 CSV */
  def load(spark: SparkSession, path: String): DataFrame =
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)

  /** Retire les espaces au début et à la fin des noms de colonnes */
  def cleanColumnNames(df: DataFrame): DataFrame =
    df.toDF(df.columns.map(_.trim): _*)

  /** Supprime le doublon "Fwd Header Length" (les deux colonnes sont identiques) */
  def dropDuplicateHeader(df: DataFrame): DataFrame =
    df.drop("Fwd Header Length61")
      .withColumnRenamed("Fwd Header Length40", "Fwd Header Length")

  /** Supprime les lignes sans Label (elles sont entièrement vides) */
  def dropEmptyRows(df: DataFrame): DataFrame =
    df.filter(col("Label").isNotNull && trim(col("Label")) =!= "")

  /** Supprime les lignes avec NaN ou Infinity dans Flow Bytes/s et Flow Packets/s */
  def dropInvalidValues(df: DataFrame): DataFrame = {
    val invalide = Seq("Flow Bytes/s", "Flow Packets/s")
      .map(c => col(c).isNaN ||
        col(c) === Double.PositiveInfinity ||
        col(c) === Double.NegativeInfinity)
      .reduce(_ || _)
    df.filter(!invalide)
  }

  /** Corrige le caractère cassé dans "Web Attack ? ..." et retire les espaces du Label */
  def fixLabels(df: DataFrame): DataFrame =
    df.withColumn("Label",
      regexp_replace(trim(col("Label")), "^Web Attack\\s+\\S+\\s+", "Web Attack - "))

  /** Enchaîne le nettoyage du Job 1 (sans la suppression des doublons) */
  def clean(df: DataFrame): DataFrame =
    fixLabels(dropInvalidValues(dropEmptyRows(dropDuplicateHeader(cleanColumnNames(df)))))

  /** Supprime les lignes identiques sur toutes les colonnes (lourd : plusieurs minutes) */
  def removeDuplicates(df: DataFrame): DataFrame = df.dropDuplicates()

  /** Dossier des données nettoyées */
  val cleanedPath = "cleaned/flows.parquet"

  /** Relit les données nettoyées (rapide) */
  def loadCleaned(spark: SparkSession): DataFrame = spark.read.parquet(cleanedPath)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Preparation")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val path = if (args.nonEmpty) args(0) else "data/*.csv"
    val df = removeDuplicates(clean(load(spark, path)))

    // Sauvegarde des données nettoyées
    df.write.mode("overwrite").parquet(cleanedPath)
    println(s"=== Données nettoyees écrites dans : $cleanedPath")

    // Vérification : on relit le dossier
    val relu = loadCleaned(spark)
    val total = relu.count()
    val benign = relu.filter(col("Label") === "BENIGN").count()
    println(s"=== Lignes relues : $total")
    println(s"=== BENIGN : $benign | Attaques : ${total - benign}")
    println(s"=== Nombre de colonnes : ${relu.columns.length}")

    spark.stop()
  }
}