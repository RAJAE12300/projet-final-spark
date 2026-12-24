import org.apache.spark.sql.SparkSession
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{StringIndexer, Imputer, OneHotEncoder, VectorAssembler}
import org.apache.spark.ml.regression.RandomForestRegressor

object AirbnbPipeline {

  /** Pipeline Q3-Q4 partagé avec la validation croisée (Q6-Q9).
    * Retourne aussi l'estimateur RF pour construire sa grille de paramètres.
    */
  def buildPipeline(): (Pipeline, RandomForestRegressor) = {
    // Q3 - étape 1 : convertir les catégories en index
    val indexer = new StringIndexer()
      .setInputCols(Array("neighbourhood", "room_type"))
      .setOutputCols(Array("neighbourhood_index", "room_type_index"))
      .setHandleInvalid("keep")

    // Q3 - étape 2 : remplacer les valeurs nulles par la moyenne
    val imputer = new Imputer()
      .setInputCols(Array("reviews_per_month"))
      .setOutputCols(Array("reviews_per_month_imputed"))
      .setStrategy("mean")

    // Q3 - étape 3 : encoder les colonnes indexées
    val encoder = new OneHotEncoder()
      .setInputCols(Array("neighbourhood_index", "room_type_index"))
      .setOutputCols(Array("neighbourhood_vec", "room_type_vec"))

    // Q3 - étape 4 : assembler les colonnes dans "features"
    val assembler = new VectorAssembler()
      .setInputCols(Array(
        "neighbourhood_vec", "room_type_vec",
        "latitude", "longitude", "minimum_nights", "number_of_reviews",
        "reviews_per_month_imputed", "calculated_host_listings_count",
        "availability_365"))
      .setOutputCol("features")

    // Q3 - algorithme de régression
    val rf = new RandomForestRegressor()
      .setLabelCol("price")
      .setFeaturesCol("features")
      .setSeed(42)

    // Q4 : le pipeline avec toutes les étapes
    val pipeline = new Pipeline()
      .setStages(Array(indexer, imputer, encoder, assembler, rf))
    (pipeline, rf)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Airbnb - Pipeline")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // Données préparées avec le code d'Aya (Q1 et Q2)
    val raw = AirbnbPreprocessing.load(spark, "data/airbnb-data.csv")
    val data = AirbnbPreprocessing.preprocess(raw)

    val (pipeline, _) = buildPipeline()

    // Q5 : diviser en 80 % entraînement et 20 % test
    val Array(trainingData, testData) = data.randomSplit(Array(0.8, 0.2), seed = 42)
    println(s"Entraînement : ${trainingData.count()} lignes | Test : ${testData.count()} lignes")

    // Entraîner sur les 80 %, puis prédire sur les 20 %
    val model = pipeline.fit(trainingData)
    model.transform(testData)
      .select("price", "prediction")
      .show(10)


    spark.stop()
  }
}
