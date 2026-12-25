import org.apache.spark.ml.PipelineModel
import org.apache.spark.sql.SparkSession

object IntrusionCheckFull {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Verification complete")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "64")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val test  = IntrusionFeatures.addTarget(IntrusionSplit.loadTest(spark))
    val model = PipelineModel.load("models/rf_pipeline")

    IntrusionModeling.evaluate("Random Forest (modèle rechargé)", model.transform(test))

    spark.stop()
  }
}