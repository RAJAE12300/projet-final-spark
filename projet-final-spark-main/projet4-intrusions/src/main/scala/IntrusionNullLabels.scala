import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object IntrusionNullLabels {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Lignes sans Label")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val path = if (args.nonEmpty) args(0) else "data/*.csv"
    val df = IntrusionPreparation.dropDuplicateHeader(
      IntrusionPreparation.cleanColumnNames(IntrusionPreparation.load(spark, path)))

    val sansLabel = df.filter(col("Label").isNull || trim(col("Label")) === "")
    val nbSansLabel = sansLabel.count()
    println(s"=== Lignes sans Label : $nbSansLabel")

    // Lignes dont TOUTES les colonnes sont vides
    val auMoinsUneValeur = sansLabel.na.drop("all").count()
    println(s"=== Parmi elles, entierement vides : ${nbSansLabel - auMoinsUneValeur}")
    println(s"=== Parmi elles, avec au moins une valeur : $auMoinsUneValeur")

    println("=== Exemples de lignes sans Label mais avec des valeurs ===")
    sansLabel.na.drop("all")
      .select("Flow ID", "Source IP", "Destination IP", "Timestamp", "Flow Duration", "Label")
      .show(5, truncate = false)

    spark.stop()
  }
}