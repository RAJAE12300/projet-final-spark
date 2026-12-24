import java.nio.file.{Files, Paths}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.graphframes.GraphFrame

/**
 * Rajae Fdili — Mini-projet I.2, questions 1 et 2.
 * Les arêtes sont orientées du vainqueur vers le perdant.
 * Les fonctions publiques sont réutilisables pour les questions 3 à 8.
 */
object ATPWorldTourGraph {

  private def inputPath(dataDir: String, fileName: String): String = {
    val csv = Paths.get(dataDir, fileName)
    val compressed = Paths.get(dataDir, fileName + ".gz")
    if (Files.isRegularFile(csv)) csv.toString
    else if (Files.isRegularFile(compressed)) compressed.toString
    else throw new IllegalArgumentException(s"Fichier introuvable : $csv ou $compressed")
  }

  private def readCsv(spark: SparkSession, path: String): DataFrame =
    spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .option("multiLine", "true")
      .option("quote", "\"")
      .option("escape", "\"")
      .csv(path)

  // Q1 — DataFrame des joueurs : identifiants texte, attributs pertinents, date typée.
  def loadPlayers(spark: SparkSession, dataDir: String = "data"): DataFrame = {
    val raw = readCsv(spark, inputPath(dataDir, "player_overviews.csv"))
    val selected = raw.select(
      lower(trim(col("player_id"))).as("id"),
      trim(col("player_slug")).as("player_slug"),
      trim(col("first_name")).as("first_name"),
      trim(col("last_name")).as("last_name"),
      trim(col("flag_code")).as("country"),
      to_date(trim(col("birthdate")), "yyyy.MM.dd").as("birthdate"),
      col("turned_pro").cast("int").as("turned_pro"),
      col("height_cm").cast("double").as("height_cm"),
      col("weight_kg").cast("double").as("weight_kg"),
      trim(col("handedness")).as("handedness")
    ).filter(col("id").isNotNull && length(col("id")) > 0)
      .withColumn("name", trim(concat_ws(" ", col("first_name"), col("last_name"))))
      .withColumn("name", when(length(col("name")) > 0, col("name")).otherwise(col("id")))

    // Une seule ligne par identifiant ; préférer un profil renseigné.
    val order = Window.partitionBy("id").orderBy(
      col("birthdate").isNotNull.desc,
      col("first_name").isNotNull.desc,
      col("last_name").isNotNull.desc,
      col("name").asc, col("player_slug").asc_nulls_last,
      col("country").asc_nulls_last, col("birthdate").asc_nulls_last,
      col("turned_pro").asc_nulls_last, col("height_cm").asc_nulls_last,
      col("weight_kg").asc_nulls_last, col("handedness").asc_nulls_last
    )
    selected.withColumn("_row", row_number().over(order))
      .filter(col("_row") === 1).drop("_row")
  }

  // Q1 — DataFrame des matchs : une arête par match, du gagnant src au perdant dst.
  def loadMatches(spark: SparkSession, dataDir: String = "data"): DataFrame = {
    val raw = readCsv(spark, inputPath(dataDir, "match_scores_2020-2022.csv"))
    raw.select(
      trim(col("match_id")).as("match_id"),
      lower(trim(col("winner_id"))).as("src"),
      lower(trim(col("loser_id"))).as("dst"),
      trim(col("tourn_id")).as("tourn_id"),
      trim(col("tourn_name")).as("tourn_name"),
      trim(col("tourn_place")).as("tourn_place"),
      to_date(trim(col("tourn_start_date")), "yyyy.MM.dd").as("tourn_start_date"),
      col("tourn_start_year").cast("int").as("tourn_start_year"),
      trim(col("tourn_round")).as("tourn_round"),
      col("tourn_round_order").cast("int").as("tourn_round_order"),
      col("match_order").cast("int").as("match_order"),
      trim(col("match_score")).as("match_score"),
      col("winner_seed").cast("int").as("winner_seed"),
      col("loser_seed").cast("int").as("loser_seed"),
      col("winner_sets").cast("int").as("winner_sets"),
      col("loser_sets").cast("int").as("loser_sets"),
      col("winner_games").cast("int").as("winner_games"),
      col("loser_games").cast("int").as("loser_games"),
      col("winner_tiebreaks_won").cast("int").as("winner_tiebreaks_won"),
      col("loser_tiebreaks_won").cast("int").as("loser_tiebreaks_won")
    ).filter(col("match_id").isNotNull && length(col("match_id")) > 0 &&
      col("src").isNotNull && length(col("src")) > 0 &&
      col("dst").isNotNull && length(col("dst")) > 0 &&
      col("tourn_start_year").between(2020, 2022))
  }

  // Q2 — Conserver tous les participants, même en l'absence de fiche joueur.
  // Les anciens joueurs sans match en 2020–2022 ne sont pas des sommets isolés du graphe.
  def buildGraph(players: DataFrame, matches: DataFrame): GraphFrame = {
    val participants = matches.select(col("src").as("id"))
      .union(matches.select(col("dst").as("id"))).distinct()
    val profiles = players.withColumn("profile_available", lit(true))
    val vertices = participants.join(profiles, Seq("id"), "left")
      .withColumn("profile_available", coalesce(col("profile_available"), lit(false)))
      .withColumn("name", coalesce(col("name"), col("id")))
    GraphFrame(vertices, matches)
  }

  def loadGraph(spark: SparkSession, dataDir: String = "data"): GraphFrame =
    buildGraph(loadPlayers(spark, dataDir), loadMatches(spark, dataDir))

  def main(args: Array[String]): Unit = {
    val dataDir = args.headOption.getOrElse("data")
    val spark = SparkSession.builder()
      .appName("ATP World Tour 2020-2022 - GraphFrames")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val players = loadPlayers(spark, dataDir).cache()
      val matches = loadMatches(spark, dataDir).cache()

      println("\n=== Q1 : DataFrame des joueurs ===")
      players.printSchema()
      players.select("id", "name", "country", "birthdate").show(10, truncate = false)
      println(s"Profils joueurs uniques : ${players.count()}")

      println("\n=== Q1 : DataFrame des matchs ===")
      matches.printSchema()
      matches.select("src", "dst", "tourn_name", "tourn_start_date", "tourn_round", "match_score")
        .show(10, truncate = false)

      println("\n=== Q2 : Graphe ATP 2020-2022 ===")
      val graph = buildGraph(players, matches)
      graph.vertices.cache()
      val nVertices = graph.vertices.count()
      val nEdges = graph.edges.count()
      val missing = graph.vertices.filter(!col("profile_available")).count()
      println(s"Sommets (participants) : $nVertices")
      println(s"Arêtes (matchs) : $nEdges")
      println(s"Participants avec profil : ${nVertices - missing}")
      println(s"Participants sans profil (ID conservé) : $missing")
      graph.edges.groupBy("tourn_start_year").count().orderBy("tourn_start_year").show()
      graph.vertices.select("id", "name", "country", "profile_available").show(10, truncate = false)
      graph.triplets.select(col("src.name").as("winner"), col("edge.tourn_round"),
        col("edge.match_score"), col("dst.name").as("loser")).show(10, truncate = false)
      graph.vertices.unpersist()
      players.unpersist()
      matches.unpersist()
    } finally spark.stop()
  }
}
