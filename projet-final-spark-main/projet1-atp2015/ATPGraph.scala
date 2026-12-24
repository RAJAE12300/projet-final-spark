import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

object ATPGraph {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ATP Final Tour 2015")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // ==========================================================
    // CONSTRUCTION DU GRAPHE
    // ==========================================================

    // Sommets : les joueurs
    val players = spark.sparkContext.parallelize(Seq(
      (1L,  Player("Novak Djokovic", "SRB")),
      (3L,  Player("Roger Federer", "SUI")),
      (5L,  Player("Tomas Berdych", "CZE")),
      (7L,  Player("Kei Nishikori", "JPN")),
      (11L, Player("Andy Murray", "GBR")),
      (15L, Player("Stan Wawrinka", "SUI")),
      (17L, Player("Rafael Nadal", "ESP")),
      (19L, Player("David Ferrer", "ESP"))
    ))

    // Arêtes : les matchs (du gagnant vers le perdant)
    val matches = spark.sparkContext.parallelize(Seq(
      Edge(1L, 5L, Match("G1", 1, 1)),
      Edge(1L, 7L, Match("G1", 1, 1)),
      Edge(3L, 1L, Match("G1", 1, 1)),
      Edge(3L, 5L, Match("G1", 1, 1)),
      Edge(3L, 7L, Match("G1", 1, 1)),
      Edge(7L, 5L, Match("G1", 1, 1)),
      Edge(11L, 19L, Match("G2", 1, 1)),
      Edge(15L, 11L, Match("G2", 1, 1)),
      Edge(15L, 19L, Match("G2", 1, 1)),
      Edge(17L, 11L, Match("G2", 1, 1)),
      Edge(17L, 15L, Match("G2", 1, 1)),
      Edge(17L, 19L, Match("G2", 1, 1)),
      Edge(3L, 15L, Match("S", 5, 1)),
      Edge(1L, 17L, Match("S", 5, 1)),
      Edge(1L, 3L, Match("F", 11, 1))
    ))

    // Création du graphe à partir des sommets et des arêtes
    val graph = Graph(players, matches)

    println("Sommets du graphe : " + graph.vertices.count())
    println("Arêtes du graphe : " + graph.edges.count())

    // ==========================================================
    // QUESTION 1 : Lister tous les détails des matchs
    // ==========================================================
    println("\n--- Question 1 : détails des matchs ---")
    graph.triplets.collect().foreach { t =>
      println(t.srcAttr + " | " + t.attr + " | " + t.dstAttr)
    }

    // ==========================================================
    // QUESTION 2 : Lister les matchs sous la forme
    println("\n--- Question 2 : résultats des matchs ---")
    graph.triplets.collect().foreach { t =>
      println(t.srcAttr.name + " a battu " + t.dstAttr.name + " lors du match " + t.attr.matchType)
    }

    // ==========================================================
    // QUESTION 3 : Lister en ordre les vainqueurs du Groupe 1
    println("\n--- Question 3 : classement des vainqueurs du Groupe 1 ---")
    graph.triplets
      .filter(t => t.attr.matchType == "G1")
      .map(t => (t.srcAttr.name, t.attr.points))
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
      .collect()
      .foreach(println)

    spark.stop()
  }
}
