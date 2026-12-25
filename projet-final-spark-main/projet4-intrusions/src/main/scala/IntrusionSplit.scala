import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object IntrusionSplit {

  val trainPath = "cleaned/train.parquet"
  val testPath  = "cleaned/test.parquet"

  def loadTrain(spark: SparkSession): DataFrame = spark.read.parquet(trainPath)
  def loadTest(spark: SparkSession): DataFrame  = spark.read.parquet(testPath)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Split")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val df = IntrusionPreparation.loadCleaned(spark)

    // Séparation 80 % / 20 % avec graine fixe
    val Array(train, test) = df.randomSplit(Array(0.8, 0.2), seed = 42)
    train.write.mode("overwrite").parquet(trainPath)
    test.write.mode("overwrite").parquet(testPath)
    println(s"=== Fichiers écrits : $trainPath et $testPath")

    // Vérification sur les fichiers relus
    val tr = loadTrain(spark)
    val te = loadTest(spark)
    val nTr = tr.count()
    val nTe = te.count()
    val total = nTr + nTe
    println(s"=== Entraînement : $nTr | Test : $nTe | Total : $total")
    println(f"=== Part du test : ${nTe * 100.0 / total}%.2f %%")

    println("=== Répartition par classe ===")
    val a = tr.groupBy("Label").count().withColumnRenamed("count", "train")
    val b = te.groupBy("Label").count().withColumnRenamed("count", "test")
    a.join(b, Seq("Label"), "full_outer")
      .na.fill(0)
      .withColumn("part_test_%", round(col("test") * 100.0 / (col("train") + col("test")), 2))
      .orderBy(desc("train"))
      .show(20, truncate = false)

    spark.stop()
  }
}