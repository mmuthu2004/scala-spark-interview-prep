// ============================================================
// Module 06 — Partitioning & Bucketing
// ============================================================

import org.apache.spark.sql.functions._

val employees = Seq(
  (1, "Alice",  "Engineering", 95000),
  (2, "Bob",    "Marketing",   72000),
  (3, "Carol",  "Engineering", 105000),
  (4, "David",  "HR",          68000),
  (5, "Eve",    "Marketing",   78000)
).toDF("id", "name", "dept", "salary")


// ------------------------------------------------------------
// Exercise 1 — repartition vs coalesce
// ------------------------------------------------------------
println(s"Default partitions: ${employees.rdd.getNumPartitions}")

// repartition: full shuffle, evenly distributes data
val rep = employees.repartition(4)
println(s"After repartition(4): ${rep.rdd.getNumPartitions}")

// repartition by column: all rows with same dept go to same partition
val repByDept = employees.repartition($"dept")
println(s"After repartition(dept): ${repByDept.rdd.getNumPartitions}")

// coalesce: reduces partitions WITHOUT a full shuffle (merge nearby)
// Only use to go DOWN in partition count — not up
val coalesced = employees.repartition(10).coalesce(3)
println(s"After coalesce(3): ${coalesced.rdd.getNumPartitions}")


// ------------------------------------------------------------
// Exercise 2 — Write with partitionBy (Hive-style directories)
// ------------------------------------------------------------
employees.write
  .mode("overwrite")
  .partitionBy("dept")
  .parquet("/tmp/emp_by_dept")
// Creates: dept=Engineering/, dept=Marketing/, dept=HR/
// Benefit: queries filtering on dept skip irrelevant folders entirely


// ------------------------------------------------------------
// Exercise 3 — Bucketing (for repeated joins/aggregations)
// ------------------------------------------------------------
// Bucketing pre-shuffles data into a fixed number of files
// If both tables are bucketed the same way → join skips shuffle
employees.write
  .mode("overwrite")
  .bucketBy(8, "id")    // 8 buckets, bucketed on "id"
  .sortBy("id")
  .saveAsTable("employees_bucketed")

val orders = Seq(
  (1, 101, 500),
  (2, 102, 300),
  (1, 103, 700)
).toDF("emp_id", "order_id", "amount")

orders.write
  .mode("overwrite")
  .bucketBy(8, "emp_id")
  .sortBy("emp_id")
  .saveAsTable("orders_bucketed")

// This join skips the shuffle — both tables already co-partitioned
val bucketed = spark.table("employees_bucketed")
val bucketedOrders = spark.table("orders_bucketed")
bucketed.join(bucketedOrders, $"id" === $"emp_id").explain()
// Look for "SortMergeJoin" WITHOUT Exchange (no shuffle!)


// ------------------------------------------------------------
// Exercise 4 — Check and fix partition skew
// ------------------------------------------------------------
val skewed = employees.repartition($"dept")

// Check partition sizes
skewed.rdd.mapPartitionsWithIndex { (idx, iter) =>
  val rows = iter.toList
  List((idx, rows.size)).iterator
}.toDF("partition", "row_count").show()

// If one partition is much larger → use salting (see Module 04)
// Or repartition with a higher number + specific column:
val balanced = employees.repartition(10, $"dept", $"id")


// ------------------------------------------------------------
// Exercise 5 — Tune spark.sql.shuffle.partitions
// ------------------------------------------------------------
// Default is 200 — way too many for small data, too few for huge data
spark.conf.set("spark.sql.shuffle.partitions", "50")
// Rule of thumb: target 100–200MB per partition after shuffle
// For a 10GB dataset: 10GB / 150MB ≈ 67 partitions → set to 50-100


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: Difference between repartition and coalesce?
// A: repartition does a full shuffle — can increase or decrease,
//    data is evenly distributed. Use before a join or heavy agg.
//    coalesce merges existing partitions without shuffle — only
//    reduces count. Use before writing to avoid tiny output files.
//
// Q: What is the small files problem?
// A: Too many small Parquet/ORC files → slow reads (S3/HDFS metadata
//    overhead). Fix: coalesce before write, or use Delta Lake OPTIMIZE.
//
// Q: When does bucketing help?
// A: Repeated joins or aggregations on the same column. Both tables
//    must be bucketed on the join key with the same number of buckets.
//    Spark skips the shuffle entirely — big win on large tables.
//
// Q: How do you pick spark.sql.shuffle.partitions?
// A: Target ~100-200MB per partition post-shuffle.
//    total_shuffle_data / 150MB = good partition count.
//    AQE (Adaptive Query Execution) can tune this automatically in Spark 3+.
// ============================================================
