import org.apache.spark.sql.SparkSession

object IntrusionExploration {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Exploration")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Job 1 : charger les 8 fichiers CSV du dossier data
    val raw = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/*.csv")

    println(s"=== Nombre de lignes : ${raw.count()} | colonnes : ${raw.columns.length}")

    // Les crochets montrent les espaces cachés au début des noms
    println("=== Les 10 premiers noms de colonnes ===")
    println(raw.columns.take(10).map(c => s"[$c]").mkString(" "))

    println("=== Schéma ===")
    raw.printSchema()

    spark.stop()
  }
}