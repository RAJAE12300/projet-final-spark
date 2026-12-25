import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, desc}
import org.graphframes.GraphFrame

object ATPRankingAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ATP Ranking Analysis")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    // ===== Question 7 : sous-graphe des tournois importants =====
    val graph = ATPWorldTourGraph.loadGraph(spark, "data")

    val importantTournaments = spark.read
      .option("header", "true")
      .csv("data/tournaments_2020-2022.csv.gz")
      .filter(col("tourn_type").isin("Grand Slam", "Masters 1000", "ATP 500"))
      .select(
        col("tourn_id"),
        col("tourn_start_year").cast("int").as("tourn_start_year"),
        col("tourn_type")
      )

    val importantMatches = graph.edges
      .join(importantTournaments, Seq("tourn_id", "tourn_start_year"))

    val subGraph = GraphFrame(graph.vertices, importantMatches).dropIsolatedVertices()

    println("=== Q7 : sous-graphe des tournois importants ===")
    println(s"Joueurs : ${subGraph.vertices.count()}")
    println(s"Matchs : ${subGraph.edges.count()}")
    subGraph.edges.groupBy("tourn_start_year", "tourn_type").count()
      .orderBy("tourn_start_year", "tourn_type").show()

    // ===== Question 8 : top 10 des joueurs en 2020 =====
    // Matchs de 2020, sans les qualifications
    val matches2020 = subGraph.edges
      .filter(col("tourn_start_year") === 2020)
      .filter(!col("tourn_round").contains("Qualifying"))

    val graph2020 = GraphFrame(subGraph.vertices, matches2020).dropIsolatedVertices()

    // Méthode 1 : nombre de victoires
    println("=== Q8 - Methode 1 : nombre de victoires ===")
    graph2020.edges
      .groupBy(col("src").as("id")).count()
      .withColumnRenamed("count", "victoires")
      .join(graph2020.vertices, "id")
      .select("name", "country", "victoires")
      .orderBy(desc("victoires"), col("name"))
      .show(10, truncate = false)

    // Méthode 2 : PageRank (arêtes inversées : perdant -> vainqueur)
    val reversedEdges = graph2020.edges
      .select(col("dst").as("src"), col("src").as("dst"))

    val ranks = GraphFrame(graph2020.vertices, reversedEdges)
      .pageRank.resetProbability(0.15).maxIter(20).run()

    println("=== Q8 - Methode 2 : PageRank ===")
    ranks.vertices
      .select("name", "country", "pagerank")
      .orderBy(desc("pagerank"))
      .show(10, truncate = false)

    // Vérification : les tours "Qualifying" ne doivent plus apparaître
    println("=== Verification : tours inclus en 2020 ===")
    matches2020.groupBy("tourn_round").count().show(30, truncate = false)

    spark.stop()
  }
}