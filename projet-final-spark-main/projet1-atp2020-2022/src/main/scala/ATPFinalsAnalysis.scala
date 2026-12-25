import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.graphframes.GraphFrame

// Mini-projet 02 - Tache 2 (Aya) : Q3 a Q6
// Reutilise le graphe construit par ATPWorldTourGraph (Q1-Q2, Rajae)
object ATPFinalsAnalysis {

  val Tournoi = "nitto-atp-finals"
  val Annee = 2020

  // Sous-graphe des matchs d'un tournoi pour une annee (sert a Q3 et Q4)
  def sousGrapheTournoi(graph: GraphFrame, tournoi: String, annee: Int): GraphFrame =
    graph
      .filterEdges(col("tourn_name") === tournoi && col("tourn_start_year") === annee)
      .dropIsolatedVertices()

  // Q3 : resultats d'un tournoi, du premier tour jusqu'a la finale
  // (round_order = 1 correspond a la finale, d'ou le tri decroissant)
  def afficherResultats(graph: GraphFrame, tournoi: String, annee: Int): Unit =
    sousGrapheTournoi(graph, tournoi, annee)
      .find("(w)-[m]->(l)")
      .select(
        col("m.tourn_start_year").as("year"),
        col("m.tourn_round").as("round"),
        col("m.tourn_round_order").as("round_order"),
        col("w.name").as("Winner"),
        col("l.name").as("Loser"),
        col("m.match_score").as("match_score"),
        col("m.match_order").as("match_order"))
      .orderBy(col("round_order").desc, col("match_order").desc)
      .drop("match_order")
      .show(200, truncate = false)

  def run(spark: SparkSession, dataDir: String = "data"): Unit = {
    // necessaire pour connectedComponents
    spark.sparkContext.setCheckpointDir("checkpoints/atp-finals")

    val graph = ATPWorldTourGraph.loadGraph(spark, dataDir)

    println(s"\n=== Q3 : resultats $Tournoi $Annee ===")
    afficherResultats(graph, Tournoi, Annee)

    println(s"\n=== Q4 : sous-graphe $Tournoi $Annee ===")
    val finals = sousGrapheTournoi(graph, Tournoi, Annee).cache()
    println(s"Joueurs : ${finals.vertices.count()}")
    println(s"Matchs  : ${finals.edges.count()}")
    finals.vertices.select("id", "name", "country").orderBy("name").show(truncate = false)

    // Q5 : en poules, on n'affronte que les joueurs de son groupe,
    // donc chaque groupe est une composante connexe des matchs "Round Robin"
    println("\n=== Q5 : composition des groupes ===")
    val poules = finals
      .filterEdges(col("tourn_round") === "Round Robin")
      .dropIsolatedVertices()

    val groupes = poules.connectedComponents.run()
      .withColumn("groupe", dense_rank().over(Window.orderBy("component")))
      .select("id", "name", "groupe")
      .cache()
    groupes.orderBy("groupe", "name").show(truncate = false)

    // Q6 : src = vainqueur, donc victoires en poules = degre sortant
    println("=== Q6 : classement des poules ===")
    val parGroupe = Window.partitionBy("groupe").orderBy(col("victoires").desc)
    val classement = groupes
      .join(poules.outDegrees, Seq("id"), "left") // garde un joueur a 0 victoire
      .withColumn("victoires", coalesce(col("outDegree"), lit(0)))
      .withColumn("rang", rank().over(parGroupe))
      .select("groupe", "name", "victoires", "rang")
    classement.orderBy("groupe", "rang", "name").show(truncate = false)

    println("Qualifies :")
    classement.filter(col("rang") <= 2)
      .orderBy("groupe", "rang", "name")
      .show(truncate = false)

    groupes.unpersist()
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ATP Finals 2020 - GraphFrames")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try run(spark, args.headOption.getOrElse("data"))
    finally spark.stop()
  }
}
