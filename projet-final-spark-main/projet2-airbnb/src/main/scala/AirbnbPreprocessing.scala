import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DoubleType, IntegerType}

object AirbnbPreprocessing {

  /** 1. Lecture du CSV */
  def load(spark: SparkSession, path: String): DataFrame =
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .option("multiLine", "true")   // certains noms contiennent des virgules / retours à la ligne
      .option("quote", "\"")
      .option("escape", "\"")
      .csv(path)

  /** 1. Analyse exploratoire */
  def explore(df: DataFrame): Unit = {
    println("=== Schéma ===");              df.printSchema()
    println(s"=== Nombre de lignes : ${df.count()} | colonnes : ${df.columns.length}")
    println("=== Aperçu ===");              df.show(5, truncate = false)
    println("=== Statistiques descriptives ===")
    df.describe("price", "minimum_nights", "number_of_reviews",
                "reviews_per_month", "calculated_host_listings_count",
                "availability_365").show()

    println("=== Valeurs nulles par colonne ===")
    df.select(df.columns.map(c =>
      sum(when(col(c).isNull || trim(col(c).cast("string")) === "", 1).otherwise(0)).alias(c)): _*
    ).show(truncate = false)

    println("=== Répartition par room_type ===")
    df.groupBy("room_type").agg(count("*").alias("nb"), round(avg("price"), 2).alias("prix_moyen"))
      .orderBy(desc("nb")).show()

    println("=== Top 10 quartiers (nb annonces, prix moyen) ===")
    df.groupBy("neighbourhood").agg(count("*").alias("nb"), round(avg("price"), 2).alias("prix_moyen"))
      .orderBy(desc("nb")).show(10, truncate = false)

    println("=== Quantiles du prix ===")
    println(df.stat.approxQuantile("price", Array(0.0, 0.25, 0.5, 0.75, 0.95, 0.99, 1.0), 0.01).mkString(" | "))
  }

  /** 2. Préparation des données */
  def preprocess(df: DataFrame): DataFrame = {
    df
      // id = (host_id, id)
      .withColumn("id", concat_ws(",", col("host_id"), col("id")))
      // types
      .withColumn("number_of_reviews", col("number_of_reviews").cast(IntegerType))
      .withColumn("reviews_per_month", col("reviews_per_month").cast(DoubleType))
      .withColumn("price", col("price").cast(DoubleType))          // label
      // colonnes à supprimer
      .drop("host_id", "neighbourhood_group")
      // lignes avec neighbourhood / room_type nuls
      .na.drop(Seq("neighbourhood", "room_type"))
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Airbnb - Preprocessing")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val path = if (args.nonEmpty) args(0) else "data/airbnb-data.csv"

    val raw = load(spark, path)
    explore(raw)

    val clean = preprocess(raw)
    println("=== Schéma après préparation ===")
    clean.printSchema()
    clean.show(5, truncate = false)
    println(s"Lignes avant : ${raw.count()} | après : ${clean.count()}")

    spark.stop()
  }
}