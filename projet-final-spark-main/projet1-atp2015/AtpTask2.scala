import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

/** Tâche 2 (Aya) : Q4 à Q8.
  * Réutilise les classes Player.scala et Match.scala de Khadija.
  * Le graphe est reconstruit ici avec les mêmes données que ATPGraph.scala
  * (fichier de Khadija non modifié, donc pas de conflit Git).
  */
object AtpTask2 {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ATP Final Tour 2015 - Tache 2")
      .master("local[*]")
      .getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    // ---------- Même graphe que ATPGraph.scala ----------
    val players: RDD[(VertexId, Player)] = sc.parallelize(Seq(
      (1L, Player("Novak Djokovic", "SRB")), (3L, Player("Roger Federer", "SUI")),
      (5L, Player("Tomas Berdych", "CZE")),  (7L, Player("Kei Nishikori", "JPN")),
      (11L, Player("Andy Murray", "GBR")),   (15L, Player("Stan Wawrinka", "SUI")),
      (17L, Player("Rafael Nadal", "ESP")),  (19L, Player("David Ferrer", "ESP"))))

    val matches: RDD[Edge[Match]] = sc.parallelize(Seq(
      Edge(1L, 5L, Match("G1", 1, 1)),   Edge(1L, 7L, Match("G1", 1, 1)),
      Edge(3L, 1L, Match("G1", 1, 1)),   Edge(3L, 5L, Match("G1", 1, 1)),
      Edge(3L, 7L, Match("G1", 1, 1)),   Edge(7L, 5L, Match("G1", 1, 1)),
      Edge(11L, 19L, Match("G2", 1, 1)), Edge(15L, 11L, Match("G2", 1, 1)),
      Edge(15L, 19L, Match("G2", 1, 1)), Edge(17L, 11L, Match("G2", 1, 1)),
      Edge(17L, 15L, Match("G2", 1, 1)), Edge(17L, 19L, Match("G2", 1, 1)),
      Edge(3L, 15L, Match("S", 5, 1)),   Edge(1L, 17L, Match("S", 5, 1)),
      Edge(1L, 3L, Match("F", 11, 1))))

    val graph: Graph[Player, Match] = Graph(players, matches)

    // ---------- Q4 : vainqueurs du Groupe 2 (ordre décroissant des points) ----------
    println("\n--- Question 4 : classement des vainqueurs du Groupe 2 ---")
    graph.triplets
      .filter(t => t.attr.matchType == "G2")
      .map(t => (t.srcAttr.name, t.attr.points))
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
      .collect()
      .foreach(println)

    // ---------- Q5 : vainqueurs des demi-finales ----------
    println("\n--- Question 5 : vainqueurs des demi-finales ---")
    graph.triplets
      .filter(t => t.attr.matchType == "S")
      .collect()
      .foreach(t => println(t.srcAttr.name + " (a battu " + t.dstAttr.name + ") : " + t.attr.points + " points"))

    // ---------- Q6 : vainqueur de la finale ----------
    println("\n--- Question 6 : vainqueur de la finale ---")
    graph.triplets
      .filter(t => t.attr.matchType == "F")
      .collect()
      .foreach(t => println(t.srcAttr.name + " a battu " + t.dstAttr.name + " : " + t.attr.points + " points"))

    // ---------- Q7 : total des points de chaque joueur (0 pour ceux sans victoire) ----------
    println("\n--- Question 7 : total des points par joueur ---")
    val pointsGagnes: VertexRDD[Int] =
      graph.aggregateMessages[Int](ctx => ctx.sendToSrc(ctx.attr.points), _ + _)

    val totaux: RDD[(String, Int)] = graph.vertices
      .leftJoin(pointsGagnes) { (_, joueur, pts) => (joueur.name, pts.getOrElse(0)) }
      .map(_._2)
      .sortBy(_._2, ascending = false)

    totaux.collect().foreach(println)

    // ---------- Q8 : vainqueur du tournoi ----------
    println("\n--- Question 8 : vainqueur du tournoi ---")
    val (gagnant, pts) = totaux.reduce((a, b) => if (a._2 >= b._2) a else b)
    println("Vainqueur : " + gagnant + " avec " + pts + " points")

    spark.stop()
  }
}
