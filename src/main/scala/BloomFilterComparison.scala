import org.apache.spark.sql.SparkSession
import scala.collection.mutable
import scala.util.hashing.MurmurHash3
import java.nio.file.Paths

object BloomFilterComparison {

  class BloomFilter(n: Int, fpr: Double) {
    private val m = math.max(64,
      math.ceil(-n * math.log(fpr) / math.pow(math.log(2), 2)).toInt)
    private val k = math.max(1,
      math.round(m.toDouble / n * math.log(2)).toInt)
    private val bits = new Array[Long]((m + 63) / 64)

    val memoryBytes: Long = bits.length * 8L

    private def indexes(s: String) = {
      val h1 = MurmurHash3.stringHash(s, 17).toLong
      val h2 = MurmurHash3.stringHash(s, 31).toLong | 1L
      (0 until k).map(i =>
        Math.floorMod(h1 + i.toLong * h2, m.toLong).toInt)
    }

    def add(s: String): Unit =
      indexes(s).foreach(i => bits(i / 64) |= 1L << (i % 64))

    def mightContain(s: String): Boolean =
      indexes(s).forall(i => (bits(i / 64) & (1L << (i % 64))) != 0)
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("BloomFilterComparison")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val path = Paths.get("data", "historical_earthquakes_1year.jsonl")
      .toAbsolutePath.toString

    val ids = spark.read.json(path)
      .select("id")
      .filter("id IS NOT NULL")
      .distinct()
      .as[String]
      .collect()
      .toSeq

    if (ids.isEmpty) {
      println("No earthquake data found.")
      spark.stop()
      return
    }

    val hashSet = mutable.HashSet.empty[String]
    val hsStart = System.nanoTime()
    ids.foreach(hashSet.add)
    val hsTime = (System.nanoTime() - hsStart) / 1e6
    val hsMemory = ids.size.toLong * 64

    val bloom = new BloomFilter(ids.size, 0.01)
    val bfStart = System.nanoTime()
    ids.foreach(bloom.add)
    val bfTime = (System.nanoTime() - bfStart) / 1e6

    val testIDs = (1 to 10000).map(i => s"unseen-test-$i")
    val bfFP = testIDs.count(bloom.mightContain)
    val hsFP = testIDs.count(hashSet.contains)

    println("========== BLOOM FILTER COMPARISON ==========")
    println(s"Unique real earthquake IDs: ${ids.size}")
    println(f"HashSet insertion time: $hsTime%.4f ms")
    println(f"Bloom Filter insertion time: $bfTime%.4f ms")
    println(s"HashSet memory estimate: $hsMemory bytes")
    println(s"Bloom Filter memory: ${bloom.memoryBytes} bytes")
    println(s"Bloom False Negatives: ${ids.count(id => !bloom.mightContain(id))}")
    println(s"HashSet False Negatives: ${ids.count(id => !hashSet.contains(id))}")
    println(s"Bloom False Positives: $bfFP / 10000")
    println(f"Bloom FPR: ${bfFP.toDouble / testIDs.size * 100}%.3f%%")
    println(s"HashSet False Positives: $hsFP")
    println(f"Memory savings: ${(1 - bloom.memoryBytes.toDouble / hsMemory) * 100}%.2f%%")
    println("=============================================")

    spark.stop()
  }
}
