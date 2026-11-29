# Sales Data Processing and Business Intelligence Using Spark DataFrames

## Files
| File | Purpose |
|---|---|
| `generate_dataset.py` | Creates `sales_data.csv` (2,000 rows, seed 42, 12 injected nulls) |
| `sales_data.csv` | Dataset (~113 KB, well under the 10 MB limit) |
| `sales_analysis.py` | Complete PySpark implementation (all tasks 2-7) |
| `output.txt` | Captured console output of every operation |

## How to run
```bash
pip install pyspark            # Java 8/11/17/21 required
python generate_dataset.py     # optional, CSV is already included
python sales_analysis.py       # runs everything, writes output to console
KEEP_UI=1 python sales_analysis.py   # pauses at the end so Spark UI stays open
```
(Windows PowerShell: `$env:KEEP_UI=1; python sales_analysis.py`)

## Key results (from `output.txt`)
* 2,000 rows, 7 columns; 12 null cells in 12 rows -> 1,988 clean rows.
* Revenue by category: Electronics 17,469,565.56 > Home & Kitchen 7,851,427.12 > Clothing 6,740,941.53 > Sports 4,476,626.47 > Grocery 2,157,328.27.
* Top 5 by units: Olive Oil 1L (1,215), Football (1,136), Cricket Bat (1,130), Tea Pack (1,098), Basmati Rice 5kg (1,044).
* Revenue by location: Kolkata is highest (6.18M), Pune lowest (4.76M).
* 1,121 transactions exceed Rs 10,000 (largest: a Laptop sale of 172,968.78 in Kolkata).

## 5. RDD vs DataFrame

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Distributed collection of opaque objects (here: Python strings/tuples). No schema. | Distributed table with named, typed columns (schema). |
| Processing | You write lambdas (`map`, `filter`, `reduceByKey`); Spark cannot see inside them. | Declarative operations (`groupBy`, `agg`) expressed as a logical plan. |
| Optimization | None; executed as written. | Catalyst optimizer (predicate pushdown, column pruning, constant folding) + Tungsten off-heap binary format and whole-stage code generation. |
| Serialization | Java/Python object serialization, heavy. | Compact binary columnar format. |
| Python speed | Lambdas run in Python worker processes (serialization overhead per row). | Built-in functions run inside the JVM. |
| Type safety | Compile-time (Scala/Java). | Runtime (columns checked at analysis). |
| Code size | Manual parsing, manual null handling (see `parse()`). | One-liner `groupBy("category").agg(sum(...))`. |
| Best for | Unstructured data, low-level control. | Structured/semi-structured data, SQL-like analytics. |

Both produced identical category revenue (verified in section 5 of the output). In the run on this machine the RDD took about 0.7 s and the DataFrame about 0.3-0.4 s. With only 2,000 rows timings are dominated by overhead, so the point is the *mechanism*: the DataFrame version gets an optimized plan and the RDD version does not.

## 6. Spark UI and DAG (taking the screenshots)
1. Run `KEEP_UI=1 python sales_analysis.py` and leave it paused at the end.
2. Open **http://localhost:4040** in the browser.
3. Take screenshots of:
   * **Jobs tab** - list of jobs, one per action (`count`, `show`, `collect`).
   * Click a job -> **DAG Visualization** (stages as boxes; `Exchange` / shuffle marks the stage boundary).
   * **Stages tab** -> click a stage -> its DAG, task metrics, shuffle read/write.
   * **SQL / DataFrame tab** -> click the `groupBy` query -> the **physical plan graph** (Scan csv -> Filter -> Project -> HashAggregate -> Exchange -> HashAggregate).
   * **Storage tab** - shows the cached DataFrame (`df.cache()`).
4. Reading the DAG for the category-revenue query: Stage 1 reads the CSV, filters nulls, computes `total_amount`, does a partial (map-side) `HashAggregate`. The **Exchange (shuffle)** moves rows with the same key to the same partition. Stage 2 does the final `HashAggregate` and returns results. `groupBy` is a *wide transformation*, hence two stages; `filter`/`withColumn` are *narrow* and are pipelined inside one stage.

## 7. Lazy evaluation and optimization
* **Transformations** (`filter`, `withColumn`, `groupBy`, `select`, `join`) only extend the logical plan; nothing executes. In the demo, defining three transformations takes ~0.08 s (just plan building) and no job appears in the UI.
* **Actions** (`count`, `show`, `collect`, `write`) trigger execution: `count()` took ~0.6 s and a job appeared in the UI.
* **Why it matters:** Spark sees the whole query before running it, so Catalyst can optimize it. From the printed plans in `output.txt`:
  * **Predicate pushdown:** `PushedFilters: [IsNotNull(quantity_sold), GreaterThan(quantity_sold,5)]` - filter applied at the scan.
  * **Column pruning:** `ReadSchema: struct<category, quantity_sold, unit_price>` - only 3 of 7 columns are read.
  * **Projection collapsing/reordering:** the Optimized Logical Plan is shorter than the Parsed Plan.
  * **Partial aggregation:** `HashAggregate(partial_sum)` before the shuffle reduces data moved.
  * **Adaptive Query Execution** (`AdaptiveSparkPlan`) re-optimizes at runtime using real statistics.
* Lazy evaluation also gives **fault tolerance** (lineage can recompute lost partitions) and avoids computing unused intermediate results.

## GitHub submission steps
```bash
git init && git add . && git commit -m "Spark sales BI project"
git branch -M main
git remote add origin https://github.com/<your-username>/spark-sales-bi.git
git push -u origin main
```
Make sure the repository is **Public** (the form requires an accessible link).
