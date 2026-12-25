import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object IntrusionInvalidValues {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Intrusion - Valeurs invalides")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val path = if (args.nonEmpty) args(0) else "data/*.csv"
    val df = IntrusionPreparation.dropEmptyRows(
      IntrusionPreparation.dropDuplicateHeader(
        IntrusionPreparation.cleanColumnNames(IntrusionPreparation.load(spark, path))))

    println(s"=== Total de lignes : ${df.count()}")

    // 1. Valeurs nulles, sur toutes les colonnes
    val nullAggs = df.columns.map(c => sum(col(c).isNull.cast("int")).alias(c))
    val nullRow = df.agg(nullAggs.head, nullAggs.tail: _*).first()
    println("=== Colonnes avec des valeurs nulles ===")
    df.columns.zipWithIndex.foreach { case (c, i) =>
      val n = nullRow.getLong(i)
      if (n > 0) println(s"[$c] : $n")
    }

    // 2. NaN et Infinity, sur les colonnes décimales
    val doubles = df.schema.fields.filter(_.dataType == DoubleType).map(_.name)
    println(s"=== Colonnes decimales analysees : ${doubles.length}")

    val aggs = doubles.flatMap(c => Seq(
      sum(col(c).isNaN.cast("int")).alias(s"$c#NaN"),
      sum((col(c) === Double.PositiveInfinity).cast("int")).alias(s"$c#+Inf"),
      sum((col(c) === Double.NegativeInfinity).cast("int")).alias(s"$c#-Inf")))
    val row = df.agg(aggs.head, aggs.tail: _*).first()
    println("=== Colonnes avec NaN ou Infinity ===")
    aggs.indices.foreach { i =>
      val n = row.getLong(i)
      if (n > 0) println(s"${row.schema.fieldNames(i)} : $n")
    }

    // 3. Combien de lignes sont concernées, et de quelle classe ?
    val probleme = doubles
      .map(c => col(c).isNaN || col(c) === Double.PositiveInfinity ||
        col(c) === Double.NegativeInfinity || col(c).isNull)
      .reduce(_ || _)
    val lignesProbleme = df.filter(probleme)
    println(s"=== Lignes avec au moins une valeur NaN/Infinity/nulle (colonnes decimales) : ${lignesProbleme.count()}")
    lignesProbleme.groupBy("Label").count().orderBy(desc("count")).show(20, truncate = false)

    spark.stop()
  }
}