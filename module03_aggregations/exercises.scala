// ============================================================
// Module 03 — Aggregations & GroupBy
// ============================================================

import org.apache.spark.sql.functions._

val sales = Seq(
  ("Alice",   "Engineering", 2024, 95000),
  ("Bob",     "Marketing",   2024, 72000),
  ("Carol",   "Engineering", 2024, 105000),
  ("David",   "HR",          2024, 68000),
  ("Eve",     "Marketing",   2023, 78000),
  ("Frank",   "Engineering", 2023, 88000),
  ("Grace",   "HR",          2023, 71000)
).toDF("name", "dept", "year", "salary")


// ------------------------------------------------------------
// Exercise 1 — Basic groupBy + agg
// ------------------------------------------------------------
sales
  .groupBy("dept")
  .agg(
    count("*")             .alias("headcount"),
    sum("salary")          .alias("total_salary"),
    avg("salary")          .alias("avg_salary"),
    max("salary")          .alias("max_salary"),
    min("salary")          .alias("min_salary")
  )
  .orderBy($"avg_salary".desc)
  .show()


// ------------------------------------------------------------
// Exercise 2 — GroupBy multiple columns
// ------------------------------------------------------------
sales
  .groupBy("dept", "year")
  .agg(
    count("*")   .alias("headcount"),
    sum("salary").alias("total_salary")
  )
  .orderBy("dept", "year")
  .show()


// ------------------------------------------------------------
// Exercise 3 — countDistinct, collect_list, collect_set
// ------------------------------------------------------------
val orders = Seq(
  ("Alice", "laptop"),
  ("Alice", "mouse"),
  ("Alice", "laptop"),   // duplicate
  ("Bob",   "keyboard"),
  ("Bob",   "mouse"),
  ("Carol", "laptop")
).toDF("customer", "product")

orders
  .groupBy("customer")
  .agg(
    count("product")          .alias("total_orders"),
    countDistinct("product")  .alias("unique_products"),
    collect_list("product")   .alias("all_products"),    // keeps duplicates
    collect_set("product")    .alias("distinct_products") // removes duplicates
  )
  .show(truncate = false)


// ------------------------------------------------------------
// Exercise 4 — filter after groupBy using .having() equivalent
// In Spark: chain .filter() after .agg()
// ------------------------------------------------------------
sales
  .groupBy("dept")
  .agg(avg("salary").alias("avg_salary"))
  .filter($"avg_salary" > 80000)   // equivalent to SQL HAVING
  .show()


// ------------------------------------------------------------
// Exercise 5 — rollup and cube (multi-level aggregation)
// ------------------------------------------------------------
// rollup: subtotals from left to right (dept → null = grand total)
sales.rollup("dept", "year")
  .agg(sum("salary").alias("total"))
  .orderBy("dept", "year")
  .show()

// cube: subtotals for ALL combinations
sales.cube("dept", "year")
  .agg(sum("salary").alias("total"))
  .orderBy("dept", "year")
  .show()


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: collect_list vs collect_set?
// A: collect_list keeps order and duplicates.
//    collect_set gives you unique values but order is not guaranteed.
//
// Q: How do you do a HAVING clause in Spark?
// A: Chain .filter() after .agg(). Spark's Catalyst pushes it down
//    correctly — it knows it's a post-aggregation filter.
//
// Q: When would you use rollup vs cube?
// A: rollup: hierarchical subtotals — e.g., sales by country > state > city.
//    cube: all possible combinations — e.g., a full BI pivot table.
//    Both are rare in day-to-day work but show up in senior interviews.
// ============================================================
