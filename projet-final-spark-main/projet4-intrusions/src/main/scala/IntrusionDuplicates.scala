import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object IntrusionDuplicates {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Doublons")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val path = if (args.nonEmpty) args(0) else "data/*.csv"
    val df = IntrusionPreparation.clean(IntrusionPreparation.load(spark, path))

    val total = df.count()
    println(s"=== Lignes : $total")

    // Lignes identiques sur toutes les colonnes
    val sansDoublons = df.dropDuplicates()
    val nbDistinct = sansDoublons.count()
    println(s"=== Lignes distinctes : $nbDistinct")
    println(s"=== Doublons exacts : ${total - nbDistinct}")

    println("=== Doublons par classe ===")
    val avant = df.groupBy("Label").count().withColumnRenamed("count", "avant")
    val apres = sansDoublons.groupBy("Label").count().withColumnRenamed("count", "apres")
    avant.join(apres, "Label")
      .withColumn("doublons", col("avant") - col("apres"))
      .orderBy(desc("doublons"))
      .show(20, truncate = false)

    spark.stop()
  }
}