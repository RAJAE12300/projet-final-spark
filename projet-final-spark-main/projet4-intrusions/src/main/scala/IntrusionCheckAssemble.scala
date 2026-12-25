import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession

object IntrusionCheckAssembler {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Verification assembleur")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val model = PipelineModel.load("models/rf_pipeline")
    val va = model.stages(0).asInstanceOf[VectorAssembler]
    println(s"=== handleInvalid du modele sauvegarde : ${va.getHandleInvalid}")

    spark.stop()
  }
}