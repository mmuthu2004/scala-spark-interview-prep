// ============================================================
// Module 01 — Reading & Writing Data
// Run each exercise in a Databricks Scala notebook cell
// ============================================================

// ------------------------------------------------------------
// SETUP — run this cell first in every session
// ------------------------------------------------------------
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

val spark = SparkSession.builder()
  .appName("Module01")
  .getOrCreate()

import spark.implicits._


// ------------------------------------------------------------
// Exercise 1 — Create a DataFrame from inline data
// ------------------------------------------------------------
val employees = Seq(
  (1, "Alice",  "Engineering", 95000),
  (2, "Bob",    "Marketing",   72000),
  (3, "Carol",  "Engineering", 105000),
  (4, "David",  "HR",          68000),
  (5, "Eve",    "Marketing",   78000)
).toDF("id", "name", "dept", "salary")

employees.show()
employees.printSchema()


// ------------------------------------------------------------
// Exercise 2 — Write as Parquet (columnar, compressed)
// ------------------------------------------------------------
employees.write
  .mode("overwrite")
  .parquet("/tmp/employees_parquet")

// Read it back
val fromParquet = spark.read.parquet("/tmp/employees_parquet")
fromParquet.show()


// ------------------------------------------------------------
// Exercise 3 — Write as CSV with header
// ------------------------------------------------------------
employees.write
  .mode("overwrite")
  .option("header", "true")
  .csv("/tmp/employees_csv")

// Read it back — note: all columns come back as String
val fromCSV = spark.read
  .option("header", "true")
  .option("inferSchema", "true")   // infer types automatically
  .csv("/tmp/employees_csv")

fromCSV.show()
fromCSV.printSchema()


// ------------------------------------------------------------
// Exercise 4 — Write partitioned by dept (very common pattern)
// ------------------------------------------------------------
employees.write
  .mode("overwrite")
  .partitionBy("dept")
  .parquet("/tmp/employees_partitioned")

// Spark creates folders: dept=Engineering/, dept=Marketing/, dept=HR/
// Reading back — Spark auto-reads all partitions
val fromPartitioned = spark.read.parquet("/tmp/employees_partitioned")
fromPartitioned.show()

// Key insight: partition pruning — only reads the folder you need
val engOnly = spark.read.parquet("/tmp/employees_partitioned")
  .where($"dept" === "Engineering")
engOnly.show()


// ------------------------------------------------------------
// Exercise 5 — Define an explicit schema (production best practice)
// Never rely on inferSchema in production — it's slow and fragile
// ------------------------------------------------------------
import org.apache.spark.sql.types._

val schema = StructType(Seq(
  StructField("id",     IntegerType, nullable = false),
  StructField("name",   StringType,  nullable = true),
  StructField("dept",   StringType,  nullable = true),
  StructField("salary", IntegerType, nullable = true)
))

val withSchema = spark.read
  .schema(schema)
  .option("header", "true")
  .csv("/tmp/employees_csv")

withSchema.printSchema()
withSchema.show()


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: Why Parquet over CSV?
// A: Parquet is columnar — queries that touch only some columns
//    skip the rest entirely. Also compressed by default (Snappy).
//    CSV reads every column every time.
//
// Q: Why partitionBy()?
// A: Partition pruning — Spark skips entire folders that don't
//    match your filter. On a 1TB dataset filtered to one dept,
//    you might read only 50GB.
//
// Q: Why explicit schema vs inferSchema?
// A: inferSchema does a full extra scan of the data to guess types.
//    On large files that's expensive. Also fragile — a dirty row
//    can cause wrong type inference. Always define schema in prod.
// ============================================================
