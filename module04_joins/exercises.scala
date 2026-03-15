// ============================================================
// Module 04 — Joins (broadcast, shuffle, skew handling)
// ============================================================

import org.apache.spark.sql.functions._

val employees = Seq(
  (1, "Alice",  10),
  (2, "Bob",    20),
  (3, "Carol",  10),
  (4, "David",  30),
  (5, "Eve",    null.asInstanceOf[Int])
).toDF("id", "name", "dept_id")

val departments = Seq(
  (10, "Engineering"),
  (20, "Marketing"),
  (40, "Finance")            // dept 30 (HR) missing — David will be lost on inner join
).toDF("dept_id", "dept_name")


// ------------------------------------------------------------
// Exercise 1 — Join types
// ------------------------------------------------------------
// INNER: only rows that match on both sides
employees.join(departments, "dept_id").show()

// LEFT: all employees, null dept_name if no match
employees.join(departments, Seq("dept_id"), "left").show()

// RIGHT: all departments, null employee if no match
employees.join(departments, Seq("dept_id"), "right").show()

// FULL OUTER: everything from both sides
employees.join(departments, Seq("dept_id"), "full").show()

// ANTI: employees with NO matching dept (finds orphans)
employees.join(departments, Seq("dept_id"), "left_anti").show()

// SEMI: employees that DO have a matching dept (no dept columns added)
employees.join(departments, Seq("dept_id"), "left_semi").show()


// ------------------------------------------------------------
// Exercise 2 — Broadcast join (small table optimization)
// When one table is small (< 10MB default), broadcast it
// Eliminates shuffle entirely — huge performance win
// ------------------------------------------------------------
val result = employees.join(
  broadcast(departments),   // <-- tells Spark: send this to all executors
  Seq("dept_id"),
  "left"
)
result.show()
result.explain()  // look for "BroadcastHashJoin" in the plan


// ------------------------------------------------------------
// Exercise 3 — Join on multiple conditions
// ------------------------------------------------------------
val transactions = Seq(
  (1, "2024-01", 500),
  (2, "2024-01", 300),
  (1, "2024-02", 700)
).toDF("emp_id", "month", "amount")

val targets = Seq(
  (1, "2024-01", 600),
  (2, "2024-01", 250),
  (1, "2024-02", 650)
).toDF("emp_id", "month", "target")

transactions.join(targets, Seq("emp_id", "month"))
  .withColumn("hit_target", $"amount" >= $"target")
  .show()


// ------------------------------------------------------------
// Exercise 4 — Handle column name conflicts after join
// ------------------------------------------------------------
val df1 = Seq((1, "Alice", "2024")).toDF("id", "name", "year")
val df2 = Seq((1, "Engineering", "2024")).toDF("id", "dept", "year")

// Both have "id" and "year" — causes ambiguity
// Option A: use explicit column references
val joined = df1.join(df2, df1("id") === df2("id"))
  .select(df1("id"), df1("name"), df2("dept"), df1("year"))
joined.show()

// Option B: rename before joining (cleaner)
val df2Renamed = df2.withColumnRenamed("id", "dept_emp_id")
                    .withColumnRenamed("year", "dept_year")
df1.join(df2Renamed, $"id" === $"dept_emp_id").show()


// ------------------------------------------------------------
// Exercise 5 — Skew handling with salting
// One key dominates the data → one task runs forever
// Fix: add a random salt to spread the hot key across partitions
// ------------------------------------------------------------
import scala.util.Random

// Simulate skewed data: 80% of rows have dept_id = 10
val skewedEmployees = (1 to 1000).map { i =>
  val dept = if (i <= 800) 10 else if (i <= 900) 20 else 30
  (i, s"emp_$i", dept)
}.toDF("id", "name", "dept_id")

val SALT = 5  // number of salt buckets

// Step 1: replicate the small table for each salt value
val saltedDepts = departments.withColumn("salt", explode(array((0 until SALT).map(lit): _*)))
  .withColumn("salted_dept_id", concat($"dept_id", lit("_"), $"salt"))

// Step 2: add salt to the large table
val saltedEmployees = skewedEmployees
  .withColumn("salt", (rand() * SALT).cast("int"))
  .withColumn("salted_dept_id", concat($"dept_id", lit("_"), $"salt"))

// Step 3: join on salted key
val saltedResult = saltedEmployees
  .join(broadcast(saltedDepts), "salted_dept_id")
  .drop("salt", "salted_dept_id")

saltedResult.show(5)


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: When do you use a broadcast join?
// A: When one side is small enough to fit in executor memory
//    (default threshold: 10MB, tunable via spark.sql.autoBroadcastJoinThreshold).
//    Eliminates the shuffle stage entirely — much faster.
//
// Q: What is data skew and how do you fix it?
// A: Skew = one key has far more rows than others → one task
//    runs 100x longer than the rest (straggler).
//    Fix: salting — append a random number 0..N to the hot key,
//    replicate the small table N times with each salt value,
//    then join. Spreads the hot key across N tasks.
//
// Q: Difference between left_semi and inner join?
// A: left_semi returns only left-side columns and rows that match —
//    it's like EXISTS in SQL. Inner join returns columns from both sides.
//
// Q: What causes an AnalysisException: ambiguous reference?
// A: Two DataFrames have a column with the same name. Fix by renaming
//    before the join or using df1("col") explicit references.
// ============================================================
