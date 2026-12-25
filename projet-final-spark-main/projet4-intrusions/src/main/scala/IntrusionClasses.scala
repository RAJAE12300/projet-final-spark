import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object IntrusionClasses {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Classes")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val path = if (args.nonEmpty) args(0) else "data/*.csv"
    val df = IntrusionPreparation.dropDuplicateHeader(
      IntrusionPreparation.cleanColumnNames(IntrusionPreparation.load(spark, path)))

    val total = df.count()
    println(s"=== Total de lignes : $total")

    val sansLabel = df.filter(col("Label").isNull || trim(col("Label")) === "").count()
    println(s"=== Lignes sans Label : $sansLabel")

    println("=== Distribution des classes ===")
    df.groupBy("Label")
      .agg(count("*").alias("nb"))
      .withColumn("pourcentage", round(col("nb") * 100.0 / total, 3))
      .orderBy(desc("nb"))
      .show(50, truncate = false)

    val benign = df.filter(col("Label") === "BENIGN").count()
    println(s"=== BENIGN : $benign | Attaques : ${total - benign - sansLabel}")

    spark.stop()
  }
}