import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.RandomForestClassificationModel
import org.apache.spark.sql.SparkSession

object IntrusionImportance {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Importance des variables")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val train = IntrusionFeatures.addTarget(IntrusionSplit.loadTrain(spark))
    val featureCols = IntrusionFeatures.featureColumns(train)

    val model = PipelineModel.load("models/rf_pipeline")
    val rf = model.stages.last.asInstanceOf[RandomForestClassificationModel]

    println("=== 15 variables les plus importantes (Random Forest) ===")
    featureCols.zip(rf.featureImportances.toArray)
      .sortBy(-_._2)
      .take(15)
      .foreach { case (nom, imp) => println(f"$nom%-32s $imp%.4f") }

    spark.stop()
  }
}