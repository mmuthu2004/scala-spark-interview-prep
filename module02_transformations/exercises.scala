// ============================================================
// Module 02 — DataFrame Transformations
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
// Exercise 1 — select, filter, withColumn
// ------------------------------------------------------------
// Select specific columns
employees.select("name", "salary").show()

// Filter rows
employees.filter($"salary" > 75000).show()
// Same thing:
employees.where("salary > 75000").show()

// Add a new column
val withBonus = employees.withColumn("bonus", $"salary" * 0.1)
withBonus.show()

// Rename a column
val renamed = employees.withColumnRenamed("dept", "department")
renamed.show()

// Drop a column
val dropped = employees.drop("id")
dropped.show()


// ------------------------------------------------------------
// Exercise 2 — Common column functions
// ------------------------------------------------------------
val data = Seq(
  ("alice smith", "2024-03-15", "  hello world  "),
  ("BOB JONES",   "2023-11-01", "spark is great"),
  ("Carol White", "2024-01-20", null)
).toDF("name", "date_str", "notes")

data
  .withColumn("name_upper",   upper($"name"))
  .withColumn("name_lower",   lower($"name"))
  .withColumn("notes_trimmed", trim($"notes"))
  .withColumn("notes_clean",  coalesce($"notes", lit("N/A")))  // null → "N/A"
  .withColumn("date",         to_date($"date_str", "yyyy-MM-dd"))
  .withColumn("year",         year(to_date($"date_str", "yyyy-MM-dd")))
  .show(truncate = false)


// ------------------------------------------------------------
// Exercise 3 — when / otherwise  (like SQL CASE WHEN)
// ------------------------------------------------------------
val withGrade = employees.withColumn("grade",
  when($"salary" >= 100000, "Senior")
  .when($"salary" >= 80000,  "Mid")
  .otherwise("Junior")
)
withGrade.show()


// ------------------------------------------------------------
// Exercise 4 — Chaining transformations (clean style)
// ------------------------------------------------------------
val result = employees
  .filter($"dept" =!= "HR")
  .withColumn("bonus",      $"salary" * 0.15)
  .withColumn("total_comp", $"salary" + $"bonus")
  .select("name", "dept", "salary", "total_comp")
  .orderBy($"total_comp".desc)

result.show()


// ------------------------------------------------------------
// Exercise 5 — distinct, dropDuplicates
// ------------------------------------------------------------
val dupes = Seq(
  (1, "Alice", "Engineering"),
  (2, "Bob",   "Marketing"),
  (1, "Alice", "Engineering"),   // exact duplicate
  (3, "Alice", "HR")             // same name, different dept
).toDF("id", "name", "dept")

dupes.distinct().show()                    // removes exact duplicates
dupes.dropDuplicates("name").show()        // keep first occurrence per name
dupes.dropDuplicates("name", "dept").show()


// ============================================================
// INTERVIEW TALKING POINTS
// ============================================================
// Q: Difference between select() and withColumn()?
// A: select() replaces the whole column set — you choose what survives.
//    withColumn() adds/replaces one column, keeps everything else.
//    For many column transforms, select() is more efficient because
//    Catalyst can optimize the whole projection at once.
//
// Q: When would you use when/otherwise vs a UDF?
// A: Always prefer when/otherwise — it's a native Spark function,
//    Catalyst can optimize it. UDFs are black boxes — Catalyst
//    can't look inside and optimize them.
//
// Q: Difference between distinct() and dropDuplicates()?
// A: distinct() = all columns must match.
//    dropDuplicates(cols) = deduplicate based on specific columns only.
// ============================================================
