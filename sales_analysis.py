"""
Sales Data Processing and Business Intelligence Using Spark DataFrames
Run:  python sales_analysis.py            (or: spark-submit sales_analysis.py)
Set KEEP_UI=1 to keep the Spark UI (http://localhost:4040) alive for screenshots.
"""
import os, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType, DateType)

spark = (SparkSession.builder.appName("SalesBI")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def banner(t): print("\n" + "=" * 8 + f" {t} " + "=" * 8)

# ---------------------------------------------------------------- 2. LOAD
schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("product_name",   StringType()),
    StructField("category",       StringType()),
    StructField("store_location", StringType()),
    StructField("quantity_sold",  IntegerType()),
    StructField("unit_price",     DoubleType()),
    StructField("transaction_date", DateType()),
])
df = (spark.read.option("header", True).schema(schema)
      .option("dateFormat", "yyyy-MM-dd").csv("sales_data.csv"))
df.cache()

# ---------------------------------------------------------------- 3a. SCHEMA
banner("3a. Schema and structure")
df.printSchema()
print("Row count:", df.count(), "| Columns:", len(df.columns))
df.show(5, truncate=False)
df.describe("quantity_sold", "unit_price").show()

# ---------------------------------------------------------------- 3b. MISSING
banner("3b. Missing / invalid values")
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).show()
invalid = df.filter((F.col("quantity_sold") <= 0) | (F.col("unit_price") <= 0))
print("Invalid (<=0 qty/price) rows:", invalid.count())
print("Rows with at least one null:")
df.filter(" OR ".join(f"{c} IS NULL" for c in df.columns)).show(truncate=False)

clean = df.dropna()
print("Rows after dropping nulls:", clean.count())

# ---------------------------------------------------------------- 3c. TOTAL SALE
banner("3c. Total sales amount per transaction")
sales = clean.withColumn("total_amount",
                         F.round(F.col("quantity_sold") * F.col("unit_price"), 2))
sales.select("transaction_id", "product_name", "quantity_sold",
             "unit_price", "total_amount").show(10)

# ---------------------------------------------------------------- 3d. CATEGORY
banner("3d. Total revenue by category")
(sales.groupBy("category")
      .agg(F.sum("total_amount").alias("rev"))
      .orderBy(F.desc("rev"))
      .select("category", F.format_number("rev", 2).alias("total_revenue"))
      .show(truncate=False))

# ---------------------------------------------------------------- 3e. TOP 5
banner("3e. Top 5 best-selling products (by quantity sold)")
top5 = (sales.groupBy("product_name")
             .agg(F.sum("quantity_sold").alias("units_sold"),
                  F.round(F.sum("total_amount"), 2).alias("revenue"))
             .orderBy(F.desc("units_sold")).limit(5))
top5.show(truncate=False)

# ---------------------------------------------------------------- 3f. LOCATION
banner("3f. Location-wise revenue")
(sales.groupBy("store_location")
      .agg(F.sum("total_amount").alias("rev"))
      .orderBy(F.desc("rev"))
      .select("store_location", F.format_number("rev", 2).alias("total_revenue"))
      .show(truncate=False))

# ---------------------------------------------------------------- 3g. FILTER
banner("3g. Transactions with total amount > Rs 10,000")
high = sales.filter(F.col("total_amount") > 10000)
print("Count:", high.count())
high.select("transaction_id", "product_name", "store_location", "total_amount") \
    .orderBy(F.desc("total_amount")).show(10)

# ---------------------------------------------------------------- 4. GROUP/AGG/SORT/FILTER
banner("4. Grouping, aggregation, sorting and filtering")
print("Category x Store revenue (top 10):")
(sales.groupBy("category", "store_location")
      .agg(F.round(F.sum("total_amount"), 2).alias("revenue"),
           F.count("*").alias("transactions"),
           F.round(F.avg("total_amount"), 2).alias("avg_ticket"))
      .orderBy(F.desc("revenue")).show(10, truncate=False))

print("Monthly revenue trend:")
(sales.withColumn("month", F.date_format("transaction_date", "yyyy-MM"))
      .groupBy("month").agg(F.round(F.sum("total_amount"), 2).alias("revenue"))
      .orderBy("month").show(12))

print("Categories with revenue > 5 million (HAVING-style filter):")
(sales.groupBy("category").agg(F.round(F.sum("total_amount"), 2).alias("rev"))
      .filter(F.col("rev") > 5_000_000).orderBy(F.desc("rev")).show(truncate=False))

print("Min / Max / Avg transaction value:")
sales.agg(F.min("total_amount").alias("min"), F.max("total_amount").alias("max"),
          F.round(F.avg("total_amount"), 2).alias("avg")).show()

# ---------------------------------------------------------------- 5. RDD vs DF
banner("5. RDD vs DataFrame: category revenue")
sc = spark.sparkContext
raw = sc.textFile("sales_data.csv")
hdr = raw.first()

def parse(line):
    p = line.split(",")
    if len(p) != 7 or any(x.strip() == "" for x in p):
        return None                                  # same null-dropping rule as DataFrame
    try:
        return (p[2], int(p[4]) * float(p[5]))     # (category, amount)
    except (ValueError, IndexError):
        return None                                  # skip null/invalid rows

t0 = time.time()
rdd_result = (raw.filter(lambda l: l != hdr).map(parse).filter(lambda x: x is not None)
                 .reduceByKey(lambda a, b: a + b).collect())
t_rdd = time.time() - t0
print("RDD result:")
for k, v in sorted(rdd_result, key=lambda x: -x[1]): print(f"  {k:15s} {v:15,.2f}")
print(f"RDD time: {t_rdd:.3f}s")

t0 = time.time()
df_result = sales.groupBy("category").agg(F.sum("total_amount")).collect()
t_df = time.time() - t0
print(f"DataFrame time: {t_df:.3f}s")
print("(Timings on a 2,000-row file are dominated by JVM/Python start-up; the "
      "optimizer advantage appears on large data.)")

# ---------------------------------------------------------------- 6. EXPLAIN / DAG
banner("6. Execution plans (also visible in Spark UI -> SQL tab)")
query = (sales.filter(F.col("category") == "Electronics")
              .groupBy("store_location")
              .agg(F.sum("total_amount").alias("rev")))
query.explain(mode="extended")

# ---------------------------------------------------------------- 7. LAZY EVAL
banner("7. Lazy evaluation demo")
t0 = time.time()
lazy = (spark.read.option("header", True).schema(schema).csv("sales_data.csv")
        .filter(F.col("quantity_sold") > 5)                 # transformation
        .withColumn("amt", F.col("quantity_sold") * F.col("unit_price"))  # transformation
        .groupBy("category").sum("amt"))                    # transformation
print(f"Transformations defined in {time.time()-t0:.3f}s -> no job has run yet")
print("Type:", type(lazy))
t0 = time.time()
n = lazy.count()                                            # ACTION triggers execution
print(f"Action count() = {n} executed in {time.time()-t0:.3f}s -> job ran now")

print("\nOptimizer effect (predicate pushdown / column pruning):")
lazy.explain(True)

if os.environ.get("KEEP_UI") == "1":
    print("\nSpark UI: http://localhost:4040  (press Enter to exit)")
    input()
spark.stop()
