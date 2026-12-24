import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession

object AtpTask3 {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ATP Final Tour 2015 - Tache 3")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try {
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

      val graph = Graph(players, matches).cache()

      println("=== ATP Final Tour 2015 : Questions 9 a 13 ===")
      println(s"Sommets : ${graph.vertices.count()} | Matchs : ${graph.edges.count()}")

      println("\n=== Q9 : Joueurs qui se sont affrontes plusieurs fois ===")
      val names = graph.vertices.map { case (id, p) => (id, p.name) }.collectAsMap()
      val repeatPairs = graph.edges.map { edge =>
        ((math.min(edge.srcId, edge.dstId), math.max(edge.srcId, edge.dstId)), 1)
      }.reduceByKey(_ + _)
        .filter(_._2 > 1)
        .sortBy { case ((a, b), count) => (-count, a, b) }
        .collect()

      if (repeatPairs.isEmpty) println("Aucune confrontation repetee.")
      repeatPairs.foreach { case ((a, b), count) =>
        println(s"${names(a)} et ${names(b)} ont joue $count fois.")
      }

      val counts = graph.aggregateMessages[(Int, Int)](
        ctx => {
          ctx.sendToSrc((1, 0))
          ctx.sendToDst((0, 1))
        },
        (a, b) => (a._1 + b._1, a._2 + b._2)
      )

      val stats = graph.vertices.leftJoin(counts) { (_, player, result) =>
        val (wins, losses) = result.getOrElse((0, 0))
        (player, wins, losses)
      }.cache()

      def showPlayers(title: String, predicate: ((Player, Int, Int)) => Boolean): Unit = {
        println(title)
        val rows = stats.map(_._2).filter(predicate)
          .sortBy { case (p, wins, losses) => (-wins, losses, p.name) }.collect()
        if (rows.isEmpty) println("  Aucun joueur.")
        else rows.foreach { case (p, wins, losses) =>
          println(s"  ${p.name} (${p.country}) : $wins victoire(s), $losses defaite(s)")
        }
      }

      println("\n=== Q10 : Joueurs ayant gagne et/ou perdu ===")
      showPlayers("Au moins une victoire :", s => s._2 >= 1)
      showPlayers("Au moins une defaite :", s => s._3 >= 1)
      showPlayers("Au moins une victoire ET une defaite :", s => s._2 >= 1 && s._3 >= 1)

      println("\n=== Q11 : Joueurs sans victoire ===")
      showPlayers("Aucune victoire :", s => s._2 == 0)

      println("\n=== Q12 : Joueurs sans defaite ===")
      showPlayers("Aucune defaite :", s => s._3 == 0)

      println("\n=== Q13 : Top 3 PageRank (graphe inverse) ===")
      val rankGraph = graph.reverse.pageRank(0.0001, 0.15)
      val ranking = stats.innerJoin(rankGraph.vertices) { (_, s, rank) =>
        (s._1, s._2, s._3, rank)
      }.map(_._2)
        .sortBy { case (p, _, _, rank) => (-rank, p.name) }

      val topPageRank = ranking.take(3)
      topPageRank.zipWithIndex.foreach { case ((player, wins, losses, rank), index) =>
        println(f"${index + 1}%d. ${player.name}%s (${player.country}%s) | PageRank = $rank%.6f | victoires = $wins%d | defaites = $losses%d")
      }

      println("\nTop 3 selon le nombre de victoires (ordre alphabetique en cas d'egalite) :")
      val topWins = stats.map(_._2).sortBy { case (p, wins, _) =>
        (-wins, p.name)
      }.take(3)
      topWins.zipWithIndex.foreach { case ((player, wins, losses), index) =>
        println(s"${index + 1}. ${player.name} : $wins victoire(s), $losses defaite(s)")
      }

      val samePlayers = topPageRank.map(_._1.name).toSet == topWins.map(_._1.name).toSet
      println(s"Memes trois joueurs dans les deux classements : $samePlayers")
      println("Observation : le nombre de victoires mesure la quantite de matchs gagnes.")
      println("PageRank evalue aussi l'importance des adversaires battus et distingue des joueurs a egalite.")
      rankGraph.unpersist()
      stats.unpersist()
      graph.unpersist()
    } finally spark.stop()
  }
}
