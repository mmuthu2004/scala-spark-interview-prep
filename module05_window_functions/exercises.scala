// ============================================================
// Module 05 — Window Functions
// Most commonly tested topic for senior Spark interviews
// ============================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

val sales = Seq(
  ("Alice",   "Engineering", 2023, 88000),
  ("Alice",   "Engineering", 2024, 95000),
  ("Bob",     "Marketing",   2023, 70000),
  ("Bob",     "Marketing",   2024, 72000),
  ("Carol",   "Engineering", 2023, 102000),
  ("Carol",   "Engineering", 2024, 105000),
  ("David",   "HR",          2023, 65000),
  ("David",   "HR",          2024, 68000)
).toDF("name", "dept", "year", "salary")


// ------------------------------------------------------------
// Exercise 1 — rank, dense_rank, row_number
// ------------------------------------------------------------
val byDeptSalary = Window.partitionBy("dept").orderBy($"salary".desc)

sales
  .withColumn("rank",        rank()       .over(byDeptSalary))  // gaps after ties
  .withColumn("dense_rank",  dense_rank() .over(byDeptSalary))  // no gaps
  .withColumn("row_number",  row_number() .over(byDeptSalary))  // always unique
  .select("dept", "name", "salary", "rank", "dense_rank", "row_number")
  .orderBy("dept", "rank")
  .show()

// Classic interview problem: get the top earner per department
val topPerDept = sales
  .withColumn("rnk", rank().over(byDeptSalary))
  .filter($"rnk" === 1)
  .drop("rnk")
topPerDept.show()


// ------------------------------------------------------------
// Exercise 2 — lag and lead (compare rows to previous/next)
// ------------------------------------------------------------
val byNameYear = Window.partitionBy("name").orderBy("year")

sales
  .withColumn("prev_salary",   lag($"salary", 1) .over(byNameYear))
  .withColumn("next_salary",   lead($"salary", 1).over(byNameYear))
  .withColumn("yoy_change",    $"salary" - $"prev_salary")
  .show()


// ------------------------------------------------------------
// Exercise 3 — Running totals and moving averages
// ------------------------------------------------------------
val byDeptYear = Window.partitionBy("dept").orderBy("year")

// Running total within each dept (all rows from start up to current)
val runningTotal = byDeptYear.rowsBetween(Window.unboundedPreceding, Window.currentRow)

// 2-year moving average (current + 1 preceding)
val movingAvg = byDeptYear.rowsBetween(-1, Window.currentRow)

sales
  .withColumn("running_total", sum("salary").over(runningTotal))
  .withColumn("moving_avg",    avg("salary").over(movingAvg))
  .orderBy("dept", "year")
  .show()


// ------------------------------------------------------------
// Exercise 4 — Percent of total within group (common pattern)
// ------------------------------------------------------------
val deptTotal = Window.partitionBy("dept")

sales
  .withColumn("dept_total",   sum("salary").over(deptTotal))
  .withColumn("pct_of_dept",  round($"salary" / $"dept_total" * 100, 1))
  .orderBy("dept", "name")
  .show()


// ------------------------------------------------------------
// Exercise 5 — ntile (split into N buckets)
// ------------------------------------------------------------
val allBySalary = Window.orderBy($"salary".desc)

sales
  .withColumn("quartile", ntile(4).over(allBySalary))  // 1=top 25%, 4=bottom 25%
  .show()


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: Difference between rank, dense_rank, row_number?
// A: Given salaries [100, 100, 80]:
//    rank:        1, 1, 3   (gap after tie)
//    dense_rank:  1, 1, 2   (no gap)
//    row_number:  1, 2, 3   (always unique, arbitrary tiebreak)
//
// Q: How do you get the top N rows per group?
// A: Use row_number() or rank() with partitionBy(group).orderBy(metric),
//    then filter where rank <= N.
//    Never use groupBy + max — that loses the other columns.
//
// Q: What is rowsBetween vs rangeBetween?
// A: rowsBetween: physical rows (positions).
//    rangeBetween: logical value range on the ORDER BY column.
//    rowsBetween(-1, 0) = current + 1 previous row.
//    rangeBetween(-1000, 0) = all rows within 1000 units of current value.
//
// Q: Does a window function reduce row count?
// A: No — unlike groupBy/agg, window functions add a column but
//    keep every row. That's the key difference.
// ============================================================
