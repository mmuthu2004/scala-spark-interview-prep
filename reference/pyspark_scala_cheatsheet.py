# ============================================================
# PySpark & Scala Spark — Side by Side Reference
# Senior Data Engineer Interview Prep
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("Reference").getOrCreate()

# ============================================================
# 1. READ & WRITE
# ============================================================

# PySpark
df = spark.read.format("csv").option("header", True).option("inferSchema", True).load("file.csv")
df.write.mode("overwrite").parquet("/output/parquet")
df.write.mode("overwrite").partitionBy("department").parquet("/output/partitioned")

# Scala
# val df = spark.read.format("csv").option("header","true").option("inferSchema","true").load("file.csv")
# df.write.mode("overwrite").parquet("/output/parquet")
# df.write.mode("overwrite").partitionBy("department").parquet("/output/partitioned")


# ============================================================
# 2. TRANSFORMATIONS
# ============================================================

# --- Rename Column ---
# PySpark
df2 = df.withColumnRenamed("old_col", "new_col")
# Scala: val df2 = df.withColumnRenamed("old_col", "new_col")

# --- Rename Multiple Columns ---
# PySpark
df2 = df.withColumnRenamed("col1", "new_col1").withColumnRenamed("col2", "new_col2")
# Scala: val df2 = df.withColumnRenamed("col1","new_col1").withColumnRenamed("col2","new_col2")

# --- Add Column ---
# PySpark
df2 = df.withColumn("new_col", lit("value"))
# Scala: val df2 = df.withColumn("new_col", lit("value"))

# --- Drop Column ---
# PySpark
df2 = df.drop("column")
# Scala: val df2 = df.drop("column")

# --- Select Columns ---
# PySpark
df2 = df.select("col1", "col2")
# Scala: val df2 = df.select("col1", "col2")

# --- Filter Rows ---
# PySpark
df2 = df.filter(col("price") > 50)
df3 = df.where(col("price") > 50)
# Scala: val df2 = df.filter(col("price") > 50)
#        val df3 = df.where($"price" > 50)

# --- Sort Rows ---
# PySpark
df.orderBy(col("price").asc()).show()
df.orderBy(col("price").desc()).show()
# Scala: df.orderBy(col("price").asc)
#        df.orderBy(col("price").desc)

# --- Remove Duplicates ---
# PySpark
df.distinct()
df.dropDuplicates()
df.dropDuplicates(["city"])
# Scala: df.distinct()
#        df.dropDuplicates()
#        df.dropDuplicates("city")

# --- Union ---
# PySpark
df3 = df1.union(df2)                  # keeps duplicates (like SQL UNION ALL)
df3 = df1.union(df2).distinct()       # removes duplicates (like SQL UNION)
df3 = df1.unionByName(df2)            # union by column name not position
# Scala: val df3 = df1.union(df2)
#        val df3 = df1.unionByName(df2)

# --- Conditional Logic ---
# PySpark
df2 = df.withColumn("grade",
    when(col("price") >= 75, "High")
    .when(col("price") >= 40, "Medium")
    .otherwise("Low")
)
# Scala: val df2 = df.withColumn("grade",
#          when(col("price") >= 75, "High")
#          .when(col("price") >= 40, "Medium")
#          .otherwise("Low"))

# --- Contains ---
# PySpark
df.filter(col("product").contains("Chicken"))
# Scala: df.filter(col("product").contains("Chicken"))

# --- Summary Statistics ---
# PySpark
df.describe().show()
df.describe("price").show()
# Scala: df.describe().show()

# --- Case Conversion ---
# PySpark
df.select(upper(col("name")), lower(col("name")))
# Scala: df.select(upper(col("name")), lower(col("name")))

# --- Trim ---
# PySpark
df.withColumn("city_clean", trim(col("city")))
# Scala: df.withColumn("city_clean", trim(col("city")))

# --- Round ---
# PySpark
df.withColumn("price_rounded", round(col("price"), 2))
# Scala: df.withColumn("price_rounded", round(col("price"), 2))

# --- Split ---
# PySpark
df.withColumn("email_parts", split(col("email"), "@"))
# Scala: df.withColumn("email_parts", split(col("email"), "@"))

# --- Array Functions ---
# PySpark
df.withColumn("parts_count", size(col("array_col")))
df.withColumn("has_value", array_contains(col("array_col"), "value"))
# Scala: df.withColumn("parts_count", size(col("array_col")))
#        df.withColumn("has_value", array_contains(col("array_col"), "value"))

# --- Explode ---
# PySpark
df.select("id", explode(col("array_col")).alias("element"))
# Scala: df.select($"id", explode(col("array_col")).alias("element"))


# ============================================================
# 3. AGGREGATIONS
# ============================================================

# --- Basic groupBy + agg ---
# PySpark
df.groupBy("department") \
  .agg(
      count("*").alias("total"),
      sum("price").alias("total_revenue"),
      avg("price").alias("avg_price"),
      max("price").alias("max_price"),
      min("price").alias("min_price")
  ) \
  .orderBy(col("avg_price").desc())
# Scala: df.groupBy("department")
#          .agg(count("*").alias("total"), sum("price").alias("total_revenue"), ...)
#          .orderBy(col("avg_price").desc)

# --- GroupBy Multiple Columns ---
# PySpark
df.groupBy("department", "gender").agg(count("*").alias("total"))
# Scala: df.groupBy("department", "gender").agg(count("*").alias("total"))

# --- countDistinct, collect_list, collect_set ---
# PySpark
df.groupBy("department").agg(
    countDistinct("city").alias("unique_cities"),
    collect_set("gender").alias("genders"),       # unique values
    collect_list("product").alias("all_products") # all values with duplicates
)
# Scala: df.groupBy("department").agg(
#          countDistinct("city").alias("unique_cities"),
#          collect_set("gender").alias("genders"),
#          collect_list("product").alias("all_products"))

# --- HAVING equivalent ---
# PySpark
df.groupBy("department") \
  .agg(avg("price").alias("avg_price")) \
  .filter(col("avg_price") > 50)        # HAVING
# Scala: .filter(col("avg_price") > 50)

# --- WHERE vs HAVING ---
# WHERE  → filter BEFORE groupBy (filters raw rows)
df.filter(col("gender") == "Female").groupBy("department").agg(avg("price"))
# HAVING → filter AFTER agg (filters aggregated results)
df.groupBy("department").agg(avg("price").alias("avg_price")).filter(col("avg_price") > 50)

# --- Rollup & Cube ---
# PySpark
df.rollup("department", "city").agg(sum("price").alias("total"))   # hierarchical subtotals
df.cube("department", "city").agg(sum("price").alias("total"))     # all combinations
# Scala: df.rollup("department","city").agg(sum("price").alias("total"))
#        df.cube("department","city").agg(sum("price").alias("total"))


# ============================================================
# 4. JOINS
# ============================================================

# --- Join Types ---
# PySpark
df_inner = df1.join(df2, df1["id"] == df2["id"], "inner")
df_left  = df1.join(df2, df1["id"] == df2["id"], "left")
df_right = df1.join(df2, df1["id"] == df2["id"], "right")
df_full  = df1.join(df2, df1["id"] == df2["id"], "full")
df_anti  = df1.join(df2, df1["id"] == df2["id"], "left_anti")   # no match
df_semi  = df1.join(df2, df1["id"] == df2["id"], "left_semi")   # has match, left cols only

# Scala: val dfInner = df1.join(df2, df1("id") === df2("id"), "inner")
#        val dfLeft  = df1.join(df2, df1("id") === df2("id"), "left")
#        val dfAnti  = df1.join(df2, df1("id") === df2("id"), "left_anti")
#        NOTE: Scala uses === not == for column comparisons

# --- Broadcast Join ---
# PySpark
from pyspark.sql.functions import broadcast
df_result = df1.join(broadcast(df2), df1["id"] == df2["id"], "inner")
# Scala: val result = df1.join(broadcast(df2), df1("id") === df2("id"), "inner")

# --- Join on Multiple Columns ---
# PySpark
df1.join(df2, ["emp_id", "month"])
# Scala: df1.join(df2, Seq("emp_id", "month"))


# ============================================================
# 5. WINDOW FUNCTIONS
# ============================================================

from pyspark.sql.window import Window

# --- rank, dense_rank, row_number ---
w = Window.partitionBy("department").orderBy(col("price").desc())

df.withColumn("rank",       rank()      .over(w)) \
  .withColumn("dense_rank", dense_rank().over(w)) \
  .withColumn("row_number", row_number().over(w))

# Scala: val w = Window.partitionBy("department").orderBy(col("price").desc)
#        df.withColumn("rank", rank().over(w))

# --- Top N per group ---
# PySpark
df.withColumn("rnk", rank().over(w)).filter(col("rnk") <= 2).drop("rnk")
# Scala: df.withColumn("rnk", rank().over(w)).filter(col("rnk") <= 2).drop("rnk")

# --- lag and lead ---
w2 = Window.partitionBy("name").orderBy("year")
df.withColumn("prev_price", lag(col("price"),  1).over(w2)) \
  .withColumn("next_price", lead(col("price"), 1).over(w2))
# Scala: df.withColumn("prev_price", lag(col("price"), 1).over(w2))

# --- Running total ---
w3 = Window.partitionBy("dept").orderBy("year").rowsBetween(Window.unboundedPreceding, Window.currentRow)
df.withColumn("running_total", sum("price").over(w3))
# Scala: same syntax

# --- Percent of total ---
w4 = Window.partitionBy("department")
df.withColumn("dept_total", sum("price").over(w4)) \
  .withColumn("pct", round(col("price") / col("dept_total") * 100, 1))

# --- ntile ---
w5 = Window.orderBy(col("price").desc())
df.withColumn("quartile", ntile(4).over(w5))
# Scala: df.withColumn("quartile", ntile(4).over(w5))


# ============================================================
# 6. PARTITIONING
# ============================================================

# --- repartition vs coalesce ---
df.repartition(10)             # full shuffle, evenly distributes
df.repartition(10, col("dept")) # shuffle, all same dept go same partition
df.coalesce(3)                 # no shuffle, only reduces partition count
# Scala: df.repartition(10) / df.coalesce(3)

# --- Write partitioned ---
df.write.mode("overwrite").partitionBy("department").parquet("/output")
# Scala: df.write.mode("overwrite").partitionBy("department").parquet("/output")

# --- Tune shuffle partitions ---
spark.conf.set("spark.sql.shuffle.partitions", "50")
# Scala: spark.conf.set("spark.sql.shuffle.partitions", "50")


# ============================================================
# KEY INTERVIEW TALKING POINTS
# ============================================================
# 1. union() = UNION ALL (keeps duplicates). Chain .distinct() for UNION behavior
# 2. === in Scala because == is reserved for object equality
# 3. Broadcast join eliminates shuffle — use when one table < 10MB
# 4. Partition pruning — partitionBy() on write lets Spark skip folders on read
# 5. Window functions keep all rows — groupBy reduces rows
# 6. rank() has gaps after ties, dense_rank() does not, row_number() always unique
# 7. lag/lead for comparing rows to previous/next within a partition
# 8. HAVING = .filter() after .agg() | WHERE = .filter() before .groupBy()
# 9. collect_set = unique values | collect_list = all values with duplicates
# 10. coalesce = reduce partitions without shuffle | repartition = full shuffle
# ============================================================
