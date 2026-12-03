import marimo

__generated_with = "0.24.2"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Big Data Modeling & Analytics: Comprehensive Capstone Review (90-Minute Lecture)
    **From the MapReduce Paradigm to PySpark RDDs & Distributed DataFrames**

    ---

    ### Lecture Roadmap & Pacing Guide (90 Minutes)

    | Block | Duration | Module | Core Concepts Covered |
    | :--- | :--- | :--- | :--- |
    | **01** | **15 min** | **The MapReduce Paradigm** | Data locality, Split $\rightarrow$ Map $\rightarrow$ Shuffle/Sort $\rightarrow$ Reduce, Combiners, pure Python simulation |
    | **02** | **10 min** | **Spark Architecture & Setup** | Driver vs. Executors, DAG Scheduler, Lazy Evaluation, `SparkSession` & `SparkContext` |
    | **03** | **25 min** | **PySpark RDDs (Low-Level API)** | Creation, Narrow vs. Wide Transformations, `map`, `flatMap`, `filter`, `reduceByKey` vs. `groupByKey`, `aggregateByKey`, Joins, Actions |
    | **04** | **25 min** | **PySpark DataFrames & SQL** | Schema inference vs. explicit `StructType`, Ingestion, `select`, `withColumn`, `filter`, Aggregations, Window Functions, Joins, Spark SQL |
    | **05** | **10 min** | **Internals & Optimization** | Catalyst Optimizer, Tungsten Execution Engine, Partitioning (`repartition` vs. `coalesce`), Caching/Persistence, Broadcast Joins |
    | **06** | **5 min** | **Interactive Capstone Lab & Wrap-Up** | End-to-end interactive analytics simulator & exam/project checklist |

    > **Instructor Note:** Every cell in this marimo notebook is reactive and self-contained. Synthetic datasets are generated in-memory so you can run the entire lecture live without external file dependencies.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Module 1 (00:00 – 00:15): The MapReduce Paradigm

    Before Spark, **Google's MapReduce (2004)** and **Apache Hadoop** established the foundational mental model for distributed computation over clusters of commodity hardware:

    1. **Move Computation to Data (Data Locality):** Instead of streaming terabytes over the network to a central server, ship lightweight code to the nodes holding the data blocks.
    2. **Immutable Data Flow:** Input records are transformed through functional, side-effect-free stages.
    3. **Core Execution Pipeline:**
       - **Input Splits:** Partition raw files into chunks (e.g., 128 MB HDFS blocks).
       - **Map Phase:** Transform each input record into zero or more intermediate key-value pairs:
         $$\text{map}: (k_1, v_1) \longrightarrow \text{list}(k_2, v_2)$$
       - **Combiner (Optional Local Reduce):** Pre-aggregate values on the mapper node *before* network transfer to reduce Shuffle I/O (valid only for associative & commutative operations).
       - **Shuffle & Sort:** Hash-partition intermediate keys across the network so all identical keys land on the same reducer, sorted by key.
       - **Reduce Phase:** Aggregate all values belonging to a single key:
         $$\text{reduce}: (k_2, \text{list}(v_2)) \longrightarrow \text{list}(k_3, v_3)$$

    ### Pure-Python MapReduce Simulation (No Cluster Overhead)
    Let's trace every intermediate stage explicitly on a small e-commerce clickstream/order log before moving to PySpark.
    """)
    return


@app.cell
def _():
    from collections import defaultdict

    # Raw distributed input partitions 
    # (simulating 3 HDFS blocks / data splits)
    # input record: <date><,><region><,><category><,><amount>
    raw_splits = [
        [
            "2026-11-01,US,Electronics,1200.00",
            "2026-11-01,EU,Books,45.50",
            "2026-11-01,US,Books,30.00",
        ],
        [
            "2026-11-01,US,Electronics,800.00",
            "2026-11-01,APAC,Clothing,150.00",
            "2026-11-01,EU,Electronics,950.00",
        ],
        [
            "2026-11-01,APAC,Electronics,1100.00",
            "2026-11-01,US,Clothing,85.00",
            "2026-11-01,EU,Books,60.00",
        ],
    ]

    # 1. MAPPER: Parse CSV line -> 
    #    emit ((Region, Category), Revenue)
    def mr_mapper(line: str):
        date_str, region, category, amount_str = line.strip().split(",")
        yield ((region, category), float(amount_str))

    # 2. COMBINER: Local pre-aggregation per split 
    #    (associative + commutative sum)
    def mr_combiner(mapped_pairs):
        local_acc = defaultdict(float)
        for key, val in mapped_pairs:
            local_acc[key] += val
        return list(local_acc.items())

    # 3. SHUFFLE & SORT: Group all values by key across partitions, sorted by key
    def mr_shuffle_and_sort(combined_partitions):
        grouped = defaultdict(list)
        for partition in combined_partitions:
            for key, val in partition:
                grouped[key].append(val)
        return sorted(grouped.items(), key=lambda kv: kv[0])

    # 4. REDUCER: Final aggregation per key
    def mr_reducer(key, values):
        return (key, round(sum(values), 2))

    # Execute end-to-end MapReduce pipeline
    mapped_splits = [[pair for line in split for pair in mr_mapper(line)] for split in raw_splits]
    combined_splits = [mr_combiner(m) for m in mapped_splits]
    shuffled = mr_shuffle_and_sort(combined_splits)
    mr_final_output = [mr_reducer(k, vals) for k, vals in shuffled]

    print("=== Stage 1: Mapped Split 0 ===")
    print(mapped_splits[0])
    print("\n=== Stage 2: Combined Split 0 (Local Pre-Aggregation) ===")
    print(combined_splits[0])
    print("\n=== Stage 3: Shuffled & Sorted (Input to Reducers) ===")
    for _mr_k, _mr_v in shuffled:
        print(f"  Key={_mr_k} -> Values={_mr_v}")
    print("\n=== Stage 4: Final Reducer Output ===")
    for _mr_row in mr_final_output:
        print(f"  {_mr_row[0][0]:<5} | {_mr_row[0][1]:<12} | ${_mr_row[1]:>8.2f}")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Why Did We Move from Disk-Based MapReduce to Apache Spark?

    | Dimension | Hadoop MapReduce | Apache Spark |
    | :--- | :--- | :--- |
    | **Storage Between Stages** | Writes intermediate outputs to **HDFS disk** after every Map and Reduce | Keeps intermediate datasets **in-memory** across DAG stages |
    | **Execution Model** | Rigid 2-stage (`Map -> Reduce`) per job | Arbitrary **Directed Acyclic Graph (DAG)** of transformations |
    | **Iterative Algorithms (ML / Graph)** | Slow (repeated disk serialization & replication) | **10x–100x faster** (caches working sets in RAM) |
    | **APIs & Optimization** | Low-level Java/Streaming key-value code | Unified RDDs, **DataFrames (Catalyst + Tungsten)**, SQL, Streaming, MLlib |

    ---
    ## Module 2 (00:15 – 00:25): Spark Architecture & Session Initialization

    ### Cluster Execution Hierarchy
    - **Driver Program:** Runs `main()`, creates
        - `SparkSession` (for DataFrames) /
        - `SparkContext` (for RDDs),
    - builds the logical & physical **DAG**, schedules tasks, and collects results.
    - **Cluster Manager:** Allocates resources across applications (Standalone, YARN, Kubernetes).
    - **Executors:** JVM worker processes that execute tasks on partitions in parallel and hold cached data in memory/disk.

    ### Lazy Evaluation: Transformations vs. Actions
    - **Transformations** (e.g., `map`, `filter`, `select`, `groupBy`) are **lazy**: they record lineage in the DAG without computing anything immediately.
    - **Actions** (e.g., `count`, `collect`, `take`, `show`, `write`) **trigger execution** of the entire DAG from source to sink.
    - **Fault Tolerance via Lineage:** Because every RDD/DataFrame knows the deterministic sequence of transformations that built it, lost partitions are recomputed automatically without expensive data replication.
    """)
    return


@app.cell
def _():
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from pyspark.sql.window import Window

    spark = (
    SparkSession.builder.appName("BigData_Capstone_Lecture_90Min")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext

    print(f"PySpark Version : {pyspark.__version__}")
    print(f"App Name        : {spark.sparkContext.appName}")
    print(f"Master          : {spark.sparkContext.master}")
    print(f"Default Parallelism (Cores): {sc.defaultParallelism}")


    def rows_differ(df_a, df_b):
        """Rows in one result but not the other (0 = same rows; columns are compared by position)."""
        return df_a.exceptAll(df_b).count() + df_b.exceptAll(df_a).count()

    return F, T, Window, rows_differ, sc, spark


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Module 3 (00:25 – 00:50): PySpark RDDs
    ## (Resilient Distributed Datasets)

    An **RDD** is Spark's fundamental low-level data abstraction:

    * an **immutable**,
    * **partitioned collection of records**
    * that can be operated on in **parallel**.


    ### 3.1 Creating RDDs
    1. **Parallelizing an in-memory Python collection:** <br>
       `sc.parallelize(data, numSlices=4)`
    2. **Reading from external storage:** <br>
       `sc.textFile("path/to/logs/*.csv")`
    3. **Transforming an existing RDD:** <br>
        - `rdd.map(...)`,
        - `rdd.filter(...)`

    ### 3.2 Narrow vs. Wide Transformations (Crucial Exam Concept!)
    - **Narrow Transformations (`map`, `flatMap`, `filter`, `union`):** Each partition of the parent RDD is used by **at most one partition** of the child RDD. **No network shuffle** occurs; Spark pipelines them into a single stage.
    - **Wide Transformations (`reduceByKey`, `groupByKey`, `join`, `repartition`, `distinct`):** Multiple child partitions depend on data across **multiple parent partitions**. Requires a **Shuffle** across the network, creating a **Stage Boundary** and writing shuffle files to disk.
    """)
    return


@app.cell
def _(sc):
    # Sample distributed event logs: 
    # (event_id, user_id, region, category, price, qty, tags)
    raw_events = [
        "E001|U101|US|Electronics|599.99|1|laptop,work,sale",
        "E002|U102|EU|Books|24.50|2|scifi,bestseller",
        "E003|U101|US|Books|19.99|1|programming,python",
        "E004|U103|APAC|Electronics|899.00|1|phone,flagship,sale",
        "E005|U104|EU|Clothing|79.00|3|winter,jacket",
        "E006|U102|EU|Electronics|149.99|1|audio,headphones,sale",
        "E007|U105|US|Clothing|45.00|2|casual,cotton",
        "E008|U103|APAC|Books|39.99|1|data,spark,python",
        "E009|U101|US|Electronics|129.99|2|monitor,work",
        "E010|U106|LATAM|Books|29.00|1|history",
        "E011|U104|EU|Electronics|499.00|1|tablet,sale",
        "E012|U105|US|Books|54.00|1|ai,ml,python",
        "CORRUPT_RECORD_MISSING_FIELDS",
        "E013|U102|EU|Clothing|110.00|1|shoes,running",
        "E014|U106|LATAM|Electronics|250.00|1|camera,travel",
    ]

    # Parallelize across 4 partitions
    lines_rdd = sc.parallelize(raw_events, numSlices=4)

    print(f"Total raw lines : {lines_rdd.count()}")
    print(f"Partition count : {lines_rdd.getNumPartitions()}")
    print(f"Partition layout: {lines_rdd.glom().map(len).collect()} records per partition")
    return (lines_rdd,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 3.3 Mappers (`map` vs. `flatMap` vs. `mapPartitions`) & Filters (`filter`)
    - **`filter(fn)`**: Keeps elements where `fn(x)` evaluates to `True` (narrow transformation).
    - **`map(fn)`**: 1-to-1 transformation (`N` inputs $\rightarrow$ `N` outputs).
    - **`flatMap(fn)`**: 1-to-many transformation (`N` inputs $\rightarrow$ `0..M` outputs), flattening iterables (ideal for tokenization, exploding tags, or safe parsing).
    - **`mapPartitions(fn)`**: Runs once per partition rather than once per element (amortizes expensive setup such as DB connections or ML model loading).
    """)
    return


@app.cell
def _(lines_rdd):
    # 1. FILTER: Remove malformed lines before parsing
    valid_lines_rdd = lines_rdd.filter(lambda line: len(line.split("|")) == 7)

    # 2. MAP (1-to-1): Parse pipe-delimited string into structured dict
    def parse_event(line: str) -> dict:
        eid, uid, region, cat, price, qty, tags = line.split("|")
        return {
            "event_id": eid,
            "user_id": uid,
            "region": region,
            "category": cat,
            "price": float(price),
            "qty": int(qty),
            "revenue": round(float(price) * int(qty), 2),
            "tags": tags.split(","),
        }
        # optionally, you can return a tuple (which can be very efficient)
        # return (eid, uid, region, cat, price, qty, tags)

    events_rdd = valid_lines_rdd.map(parse_event)

    # 3. FILTER on structured records: High-value transactions (>= $100)
    high_value_rdd = events_rdd.filter(lambda r: r["revenue"] >= 100.0)

    # 4. FLATMAP (1-to-Many): Extract every tag across all valid events
    tags_rdd = events_rdd.flatMap(lambda r: r["tags"])

    print(f"Valid records count      : {events_rdd.count()} (dropped {lines_rdd.count() - events_rdd.count()} corrupt)")
    print(f"High-value orders (>=$100): {high_value_rdd.count()}")
    print("Sample parsed record     :", events_rdd.first())
    print("Top 5 extracted tags     :", tags_rdd.take(5))
    return events_rdd, tags_rdd


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 3.4 Pair RDDs & Reducers by Key (`reduceByKey` vs. `groupByKey` vs. `aggregateByKey`)

    Spark unlocks distributed key-value operations whenever an RDD contains 2-tuples `(key, value)`:

    | Operation | How It Works | Shuffle Volume | Best Use Case |
    | :--- | :--- | :--- | :--- |
    | **`reduceByKey(func)`** | Combines values **locally on each partition first** (acting like a Hadoop Combiner), then shuffles reduced partial sums | **Low** (Minimal network I/O) | Associative + commutative reductions (`sum`, `min`, `max`, `count`) |
    | **`groupByKey()`** | Shuffles **every single `(K, V)` pair** across the network into `(K, Iterable<V>)` | **High** (Risk of OOM on skewed keys!) | Only when you truly need the full unreduced list per key |
    | **`aggregateByKey(zero, seqOp, combOp)`** | Like `reduceByKey`, but allows the **accumulator type `U` to differ from input value type `V`** | **Low** (Local pre-aggregation) | Computing `(sum, count)` for exact distributed averages |
    | **`combineByKey(createCombiner, mergeValue, mergeCombiners)`** | Most general per-key combiner API (`reduceByKey` & `aggregateByKey` are built on top of it) | **Low** | Custom data structures per key |
    """)
    return


@app.cell
def _(events_rdd, tags_rdd):
    # A. Classic Word/Tag Count using map -> reduceByKey -> sortBy
    tag_counts = (
        tags_rdd.map(lambda tag: (tag, 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda kv: kv[1], ascending=False)
        .collect()
    )

    # B. Revenue by Region using reduceByKey (Combiner-optimized)
    revenue_by_region = (
        events_rdd.map(lambda r: (r["region"], r["revenue"]))
        .reduceByKey(lambda a, b: round(a + b, 2))
        .sortBy(lambda kv: kv[1], ascending=False)
        .collect()
    )

    # C. Computing Mean Order Value per Category with aggregateByKey
    # Accumulator U = (running_sum, running_count); 
    # Input V = float revenue
    zero_val = (0.0, 0)
    seq_op = lambda acc, val: (acc[0] + val, acc[1] + 1)        # Within partition
    comb_op = lambda acc1, acc2: (acc1[0] + acc2[0], acc1[1] + acc2[1])  # Across partitions

    category_stats = (
        events_rdd.map(lambda r: (r["category"], r["revenue"]))
        .aggregateByKey(zero_val, seq_op, comb_op)
        .mapValues(lambda sc_pair: {
            "total_rev": round(sc_pair[0], 2),
            "order_count": sc_pair[1],
            "avg_order_val": round(sc_pair[0] / sc_pair[1], 2),
        })
        .collect()
    )

    # D. groupByKey example: Collecting distinct event IDs per user
    user_events = (
        events_rdd.map(lambda r: (r["user_id"], r["event_id"]))
        .groupByKey()
        .mapValues(list)
        .sortByKey()
        .collect()
    )

    print("=== Tag Frequencies (reduceByKey) ===")
    print(" ", tag_counts)
    print("\n=== Revenue by Region (reduceByKey) ===")
    for _reg, _rev in revenue_by_region:
        print(f"  {_reg:<6}: ${_rev:>8.2f}")
    print("\n=== Category Stats (aggregateByKey -> mapValues) ===")
    for _cat, _stats in category_stats:
        print(f"  {_cat:<12}: {_stats}")
    print("\n=== Events per User (groupByKey -> mapValues) ===")
    for _uid_events, _eids in user_events:
        print(f"  {_uid_events}: {_eids}")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 3.5 Pair RDD Joins & Common RDD Actions
    - **Joins (`join`, `leftOuterJoin`, `rightOuterJoin`, `fullOuterJoin`, `cogroup`):** Join two Pair RDDs `(K, V)` and `(K, W)` on matching keys `K` $\rightarrow$ `(K, (V, W))`.
    - **Common Actions (Trigger Execution):** `collect()`, `count()`, `first()`, `take(n)`, `top(n)`, `takeOrdered(n, key=...)`, `reduce(func)`, `countByKey()`, `saveAsTextFile(path)`.
    """)
    return


@app.cell
def _(events_rdd, sc):
    # Dimension lookup Pair RDD:
    # (user_id, (user_name, loyalty_tier))
    user_profiles_rdd = sc.parallelize([
        ("U101", ("Alice Chen", "Gold")),
        ("U102", ("Marcus Vance", "Silver")),
        ("U103", ("Priya Nair", "Platinum")),
        ("U104", ("Lucas Meyer", "Bronze")),
        ("U105", ("Elena Rostova", "Gold")),
        # Note: U106 is omitted intentionally to demonstrate leftOuterJoin
    ])

    # Total spend per user Pair RDD: (user_id, total_spend)
    user_spend_rdd = (
        events_rdd.map(lambda r: (r["user_id"], r["revenue"]))
        .reduceByKey(lambda a, b: round(a + b, 2))
    )

    # Left Outer Join: Retain all active spenders even if missing from profile table
    enriched_users_rdd = user_spend_rdd.leftOuterJoin(user_profiles_rdd)

    # Action: takeOrdered to retrieve top 3 spenders 
    # without sorting entire cluster onto driver
    top_3_spenders = enriched_users_rdd.takeOrdered(3, key=lambda kv: -kv[1][0])

    print("=== Enriched User Spend (leftOuterJoin) ===")
    for _uid_join, (_spend, _profile) in sorted(enriched_users_rdd.collect()):
        _name, _tier = _profile if _profile else ("Unknown User", "Guest")
        print(f"  {_uid_join} | {_name:<15} | Tier: {_tier:<8} | Spend: ${_spend:>8.2f}")

    print("\n=== Top 3 Spenders via takeOrdered Action ===")
    for _top_item in top_3_spenders:
        print(" ", _top_item)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Module 4 (00:50 – 01:15): PySpark DataFrames & Spark SQL

    - **RDDs** give fine-grained control over unstructured data,
    - **DataFrames** are Spark's primary high-level API:
    - Distributed collections of `Row` objects organized into **named, strongly-typed columns** (conceptually equivalent to a relational table or distributed pandas DataFrame).
    - Unlike RDDs (where Python lambdas are opaque black boxes to Spark), DataFrames express *what* you want declaratively, allowing the **Catalyst Optimizer** and **Tungsten** engine to generate bytecode and optimize execution plans automatically.

    ### 4.1 Four Ways to Create a DataFrame
    1. **From an existing RDD** (`rdd.toDF()` or `spark.createDataFrame(rdd, schema)`)
    2. **From Python lists/tuples/dicts** with an explicit `StructType` schema (production best practice—avoids extra pass for schema inference)
    3. **From external data sources** (`spark.read.parquet(...)`, `.csv(...)`, `.json(...)`, `.jdbc(...)`)
    4. **From a SQL query** (`spark.sql("SELECT ...")`)
    """)
    return


@app.cell
def _(T, events_rdd, spark):
    # Method 1: Convert our parsed RDD directly 
    # into a typed DataFrame using explicit StructType
    orders_schema = T.StructType([
        T.StructField("event_id", T.StringType(), nullable=False),
        T.StructField("user_id", T.StringType(), nullable=False),
        T.StructField("region", T.StringType(), nullable=True),
        T.StructField("category", T.StringType(), nullable=True),
        T.StructField("price", T.DoubleType(), nullable=True),
        T.StructField("qty", T.IntegerType(), nullable=True),
        T.StructField("revenue", T.DoubleType(), nullable=True),
        T.StructField("tags", T.ArrayType(T.StringType()), nullable=True),
    ])

    orders_df = spark.createDataFrame(events_rdd, schema=orders_schema)

    # Method 2: Create a Customer Dimension DataFrame 
    # from Python tuples
    customers_schema = T.StructType([
        T.StructField("user_id", T.StringType(), nullable=False),
        T.StructField("full_name", T.StringType(), nullable=False),
        T.StructField("tier", T.StringType(), nullable=True),
        T.StructField("signup_year", T.IntegerType(), nullable=True),
    ])

    customers_data = [
        ("U101", "Alice Chen", "Gold", 2022),
        ("U102", "Marcus Vance", "Silver", 2023),
        ("U103", "Priya Nair", "Platinum", 2021),
        ("U104", "Lucas Meyer", "Bronze", 2024),
        ("U105", "Elena Rostova", "Gold", 2022),
        ("U106", "Mateo Silva", "Silver", 2025),
    ]
    customers_df = spark.createDataFrame(customers_data, schema=customers_schema)

    print("=== Orders DataFrame Schema ===")
    orders_df.printSchema()
    print("=== Orders Sample Rows ===")
    orders_df.show(5, truncate=False)
    return customers_df, orders_df


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 4.2 Essential DataFrame Transformations
    - **Column Projection & Manipulation:** `select()`, `withColumn()`, `withColumnRenamed()`, `drop()`, `col()`, `lit()`, `when().otherwise()`
    - **Filtering Rows:** `filter()` / `where()` (aliases—use whichever reads cleaner)
    - **Handling Arrays & Nulls:** `explode()`, `array_contains()`, `na.fill()`, `na.drop()`, `coalesce()`
    - **Deduplication & Sorting:** `distinct()`, `dropDuplicates(["col"])`, `orderBy(F.desc("col"))`
    """)
    return


@app.cell
def _(F, orders_df):
    # Chain declarative transformations cleanly
    enriched_orders_df = (
        orders_df.filter(F.col("revenue") >= 25.0)
        .withColumn("tax_amount", F.round(F.col("revenue") * F.lit(0.08), 2))
        .withColumn("total_with_tax", F.round(F.col("revenue") + F.col("tax_amount"), 2))
        .withColumn(
            "order_size_tier",
            F.when(F.col("revenue") >= 500.0, "Enterprise / High")
            .when(F.col("revenue") >= 100.0, "Mid-Market")
            .otherwise("Standard"),
        )
        .withColumn("is_promo_sale", F.array_contains(F.col("tags"), "sale"))
        .orderBy(F.desc("total_with_tax"))
    )

    print("=== Transformed & Filtered Orders DataFrame ===")
    enriched_orders_df.select(
        "event_id", "user_id", "region", "category", "revenue", "total_with_tax", "order_size_tier", "is_promo_sale"
    ).show(8, truncate=False)

    # Exploding nested array columns (similar to RDD flatMap!)
    exploded_tags_df = (
        orders_df.select("event_id", "category", F.explode("tags").alias("tag"))
        .groupBy("tag")
        .agg(F.count("*").alias("tag_frequency"))
        .orderBy(F.desc("tag_frequency"), F.asc("tag"))
    )

    print("=== Exploded Tag Frequencies (DataFrame equivalent of flatMap + reduceByKey) ===")
    exploded_tags_df.show(6)
    return enriched_orders_df, exploded_tags_df


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    #### The same two queries in Spark SQL
    Register the DataFrame as a **temporary view**, then write SQL: `F.when(...).otherwise(...)` becomes `CASE WHEN ... ELSE ... END`,
    `F.explode` works the same inside `SELECT`, and `groupBy().agg()` becomes `GROUP BY`. `rows_differ` (an `exceptAll` in both directions) proves the results are identical.
    """)
    return


@app.cell
def _(enriched_orders_df, exploded_tags_df, orders_df, rows_differ, spark):
    orders_df.createOrReplaceTempView("raw_orders")

    enriched_orders_sql_df = spark.sql(
        """
        SELECT *,
               ROUND(revenue * 0.08, 2)                          AS tax_amount,
               ROUND(revenue + ROUND(revenue * 0.08, 2), 2)      AS total_with_tax,
               CASE WHEN revenue >= 500.0 THEN 'Enterprise / High'
                    WHEN revenue >= 100.0 THEN 'Mid-Market'
                    ELSE 'Standard'
               END                                               AS order_size_tier,
               array_contains(tags, 'sale')                      AS is_promo_sale
        FROM raw_orders
        WHERE revenue >= 25.0
        ORDER BY total_with_tax DESC
        """
    )

    exploded_tags_sql_df = spark.sql(
        """
        SELECT tag, COUNT(*) AS tag_frequency
        FROM (SELECT explode(tags) AS tag FROM raw_orders)
        GROUP BY tag
        ORDER BY tag_frequency DESC, tag
        """
    )

    print("=== Spark SQL: Transformed & Filtered Orders ===")
    enriched_orders_sql_df.select(
        "event_id", "user_id", "region", "category", "revenue", "total_with_tax", "order_size_tier", "is_promo_sale"
    ).show(8, truncate=False)
    print("=== Spark SQL: Exploded Tag Frequencies ===")
    exploded_tags_sql_df.show(6)
    print("Rows that differ from the DataFrame API results:",
          rows_differ(enriched_orders_sql_df, enriched_orders_df), "(orders),",
          rows_differ(exploded_tags_sql_df, exploded_tags_df), "(tags)")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 4.3 Grouping, Aggregations, Joins & Window Functions
    1. **Grouped Aggregations (`groupBy(...).agg(...)`):** Compute multiple summary metrics (`sum`, `avg`, `count`, `countDistinct`, `min`, `max`, `collect_set`) in a single pass.
    2. **Relational Joins:** `inner`, `left`, `right`, `full`, `left_semi` (filter rows that match right side without duplicating columns), `left_anti` (find rows with *no* match on right side).
    3. **Window Functions (`Window.partitionBy(...).orderBy(...)`):** Compute rankings (`row_number`, `rank`, `dense_rank`), running totals, and lag/lead comparisons **without collapsing rows** like `groupBy` does!
    """)
    return


@app.cell
def _(F, Window, customers_df, enriched_orders_df):
    # 1. Multi-metric Aggregation by Region and Category
    region_category_summary_df = (
        enriched_orders_df.groupBy("region", "category")
        .agg(
            F.count("event_id").alias("num_orders"),
            F.countDistinct("user_id").alias("unique_buyers"),
            F.round(F.sum("revenue"), 2).alias("total_revenue"),
            F.round(F.avg("revenue"), 2).alias("avg_revenue"),
            F.max("revenue").alias("max_order"),
        )
        .orderBy("region", F.desc("total_revenue"))
    )

    print("=== Grouped Aggregation: Region x Category ===")
    region_category_summary_df.show(truncate=False)

    # 2. Inner Join + Window Functions (Rank orders within each region & compute running spend per user)
    joined_df = enriched_orders_df.join(customers_df, on="user_id", how="inner")

    region_rank_window = Window.partitionBy("region").orderBy(F.desc("revenue"))
    user_running_window = (
        Window.partitionBy("user_id")
        .orderBy("event_id")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    windowed_analytics_df = (
        joined_df.withColumn("region_rank", F.dense_rank().over(region_rank_window))
        .withColumn("user_cumulative_spend", F.round(F.sum("revenue").over(user_running_window), 2))
        .select(
            "region",
            "region_rank",
            "event_id",
            "full_name",
            "tier",
            "category",
            "revenue",
            "user_cumulative_spend",
        )
        .orderBy("region", "region_rank")
    )

    print("=== Window Analytics: Regional Rank & Cumulative User Spend ===")
    windowed_analytics_df.show(10, truncate=False)
    return region_category_summary_df, windowed_analytics_df


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    #### The same aggregation and window query in Spark SQL
    `Window.partitionBy(...).orderBy(...)` becomes `OVER (PARTITION BY ... ORDER BY ...)`, and `rowsBetween(Window.unboundedPreceding, Window.currentRow)`
    becomes `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
    """)
    return


@app.cell
def _(
    customers_df,
    enriched_orders_df,
    region_category_summary_df,
    rows_differ,
    spark,
    windowed_analytics_df,
):
    enriched_orders_df.createOrReplaceTempView("orders")
    customers_df.createOrReplaceTempView("customers")

    region_category_sql_df = spark.sql(
        """
        SELECT region, category,
               COUNT(event_id)           AS num_orders,
               COUNT(DISTINCT user_id)   AS unique_buyers,
               ROUND(SUM(revenue), 2)    AS total_revenue,
               ROUND(AVG(revenue), 2)    AS avg_revenue,
               MAX(revenue)              AS max_order
        FROM orders
        GROUP BY region, category
        ORDER BY region, total_revenue DESC
        """
    )

    windowed_analytics_sql_df = spark.sql(
        """
        SELECT o.region,
               DENSE_RANK() OVER (PARTITION BY o.region ORDER BY o.revenue DESC) AS region_rank,
               o.event_id, c.full_name, c.tier, o.category, o.revenue,
               ROUND(SUM(o.revenue) OVER (PARTITION BY o.user_id ORDER BY o.event_id
                                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2)
                                                                                 AS user_cumulative_spend
        FROM orders o
        JOIN customers c ON o.user_id = c.user_id
        ORDER BY o.region, region_rank
        """
    )

    print("=== Spark SQL: Region x Category ===")
    region_category_sql_df.show(truncate=False)
    print("=== Spark SQL: Regional Rank & Cumulative User Spend ===")
    windowed_analytics_sql_df.show(10, truncate=False)
    print("Rows that differ from the DataFrame API results:",
          rows_differ(region_category_sql_df, region_category_summary_df), "(summary),",
          rows_differ(windowed_analytics_sql_df, windowed_analytics_df), "(window)")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 4.4 Spark SQL Interoperability
    DataFrames and Spark SQL share the **exact same Catalyst Optimizer and execution engine**—there is zero performance difference between DataFrame API calls and SQL queries!
    """)
    return


@app.cell
def _(customers_df, enriched_orders_df, spark):
    # Register DataFrames as temporary SQL views
    enriched_orders_df.createOrReplaceTempView("orders")
    customers_df.createOrReplaceTempView("customers")

    sql_result_df = spark.sql(
        """
        SELECT
            c.tier AS loyalty_tier,
            COUNT(DISTINCT c.user_id) AS active_customers,
            COUNT(o.event_id) AS total_orders,
            ROUND(SUM(o.revenue), 2) AS gross_revenue,
            ROUND(AVG(o.revenue), 2) AS avg_order_value
        FROM customers c
        LEFT JOIN orders o
            ON c.user_id = o.user_id
        GROUP BY c.tier
        ORDER BY gross_revenue DESC
        """
    )

    print("=== Spark SQL Output: Revenue Breakdown by Loyalty Tier ===")
    sql_result_df.show(truncate=False)
    return (sql_result_df,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    #### The same query with the DataFrame API
    `LEFT JOIN ... ON` becomes `join(..., on="user_id", how="left")`, `GROUP BY` becomes `groupBy()`, and each aggregate in the
    `SELECT` list becomes one function inside `agg()`. `COUNT(o.event_id)` counts only non-null values, and so does `F.count("event_id")`.
    """)
    return


@app.cell
def _(F, customers_df, enriched_orders_df, rows_differ, sql_result_df):
    tier_summary_df = (
        customers_df.join(enriched_orders_df, on="user_id", how="left")
        .groupBy(F.col("tier").alias("loyalty_tier"))
        .agg(
            F.countDistinct("user_id").alias("active_customers"),
            F.count("event_id").alias("total_orders"),
            F.round(F.sum("revenue"), 2).alias("gross_revenue"),
            F.round(F.avg("revenue"), 2).alias("avg_order_value"),
        )
        .orderBy(F.desc("gross_revenue"))
    )

    print("=== DataFrame API Output: Revenue Breakdown by Loyalty Tier ===")
    tier_summary_df.show(truncate=False)
    print("Rows that differ from the Spark SQL result:", rows_differ(tier_summary_df, sql_result_df))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Module 5 (01:15 – 01:25): Internals, Query Plans & Performance Tuning

    ### How Catalyst & Tungsten Optimize Your Queries
    1. **Unresolved Logical Plan** (SQL / DataFrame AST)
    2. **Analyzed Logical Plan** (Catalog resolves table & column names/types)
    3. **Optimized Logical Plan** (Rule-based optimizations: **Predicate Pushdown**, **Projection Pruning**, Constant Folding, Boolean Simplification)
    4. **Physical Plans $\rightarrow$ Cost-Based Selection** (Chooses Join strategy: `BroadcastHashJoin` vs. `SortMergeJoin`)
    5. **Tungsten Code Generation (Whole-Stage CodeGen):** Compiles query stages into compact JVM bytecode, manages off-heap binary memory directly (`UnsafeRow`), and avoids JVM garbage collection overhead.

    ### Top 5 Production Performance Rules
    1. **Filter & Project Early:** Push `filter()` and `select()` *before* `join()` or `groupBy()` to shrink shuffle data.
    2. **Avoid `groupByKey()` on RDDs:** Prefer `reduceByKey()` or `aggregateByKey()` (or DataFrame `groupBy().agg()`).
    3. **Broadcast Small Tables (`F.broadcast(small_df)`):** Eliminates expensive shuffles during joins when one table fits in executor memory.
    4. **Partition Tuning:** Use `repartition(n)` (full shuffle, increases or decreases partitions evenly) vs. `coalesce(n)` (avoids shuffle, only *reduces* partitions).
    5. **Cache Reused Datasets (`df.cache()` / `df.persist()`):** Persist DataFrames/RDDs used in multiple downstream actions, and `unpersist()` when finished.
    """)
    return


@app.cell
def _(F, customers_df, enriched_orders_df):
    # Demonstrate Broadcast Join Hint & Inspect the Physical Execution Plan via .explain()
    optimized_join_df = (
        enriched_orders_df.filter(F.col("region").isin("US", "EU"))
        .select("event_id", "user_id", "region", "revenue")
        .join(F.broadcast(customers_df.select("user_id", "tier")), on="user_id", how="inner")
    )

    print("=== Optimized Physical Plan (Notice Filter Pushdown & BroadcastHashJoin) ===")
    optimized_join_df.explain(mode="simple")
    return (optimized_join_df,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    #### The same broadcast join in Spark SQL
    In SQL the broadcast request is a **hint** comment: `/*+ BROADCAST(c) */`. Catalyst builds the same kind of physical plan.
    """)
    return


@app.cell
def _(customers_df, enriched_orders_df, optimized_join_df, rows_differ, spark):
    enriched_orders_df.createOrReplaceTempView("orders")
    customers_df.createOrReplaceTempView("customers")

    optimized_join_sql_df = spark.sql(
        """
        SELECT /*+ BROADCAST(c) */
               o.user_id, o.event_id, o.region, o.revenue, c.tier
        FROM orders o
        JOIN customers c ON o.user_id = c.user_id
        WHERE o.region IN ('US', 'EU')
        """
    )

    print("=== Spark SQL Physical Plan (same BroadcastHashJoin) ===")
    optimized_join_sql_df.explain(mode="simple")
    print("Rows that differ from the DataFrame API result:", rows_differ(optimized_join_sql_df, optimized_join_df))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Module 6 (01:25 – 01:30): Interactive Capstone Explorer & Exam Checklist

    Use the interactive controls below during the final Q&A to slice the distributed dataset live and verify how Spark filters and aggregates partitions on demand.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    region_selector = mo.ui.dropdown(
        options=["ALL", "US", "EU", "APAC", "LATAM"],
        value="ALL",
        label="Filter Region:",
    )
    min_rev_slider = mo.ui.slider(
        start=0,
        stop=600,
        step=50,
        value=0,
        label="Minimum Order Revenue ($):",
    )
    mo.hstack([region_selector, min_rev_slider], justify="start", gap=2)
    return min_rev_slider, region_selector


@app.cell(hide_code=True)
def _(
    F,
    customers_df,
    enriched_orders_df,
    min_rev_slider,
    mo,
    region_selector,
):
    filtered_live_df = enriched_orders_df.filter(F.col("revenue") >= float(min_rev_slider.value))
    if region_selector.value != "ALL":
        filtered_live_df = filtered_live_df.filter(F.col("region") == region_selector.value)

    summary_row = filtered_live_df.agg(
        F.count("*").alias("cnt"),
        F.coalesce(F.sum("revenue"), F.lit(0.0)).alias("rev"),
        F.coalesce(F.avg("revenue"), F.lit(0.0)).alias("avg_rev"),
    ).collect()[0]

    live_table_pd = (
        filtered_live_df.join(customers_df, on="user_id", how="left")
        .select("event_id", "full_name", "tier", "region", "category", "revenue", "order_size_tier")
        .orderBy(F.desc("revenue"))
        .toPandas()
    )

    mo.vstack([
        mo.hstack([
            mo.stat(value=f"{summary_row['cnt']}", label="Matching Orders", bordered=True),
            mo.stat(value=f"${summary_row['rev']:,.2f}", label="Filtered Revenue", bordered=True),
            mo.stat(value=f"${summary_row['avg_rev']:,.2f}", label="Mean Order Value", bordered=True),
        ], gap=1.5),
        mo.ui.table(live_table_pd, selection=None),
    ])
    return (summary_row,)


@app.cell(hide_code=True)
def _(
    customers_df,
    enriched_orders_df,
    min_rev_slider,
    mo,
    region_selector,
    spark,
    summary_row,
):
    # The same live summary in Spark SQL (the WHERE clause follows the controls above)
    enriched_orders_df.createOrReplaceTempView("orders")
    customers_df.createOrReplaceTempView("customers")

    _where = f"revenue >= {float(min_rev_slider.value)}"
    if region_selector.value != "ALL":
        _where += f" AND region = '{region_selector.value}'"   # value comes from the fixed dropdown list
    _live_sql = f"""SELECT COUNT(*)                        AS cnt,
           COALESCE(SUM(revenue), 0.0)     AS rev,
           COALESCE(AVG(revenue), 0.0)     AS avg_rev
    FROM orders
    WHERE {_where}"""
    _sql_row = spark.sql(_live_sql).collect()[0]
    _same = (
        _sql_row["cnt"] == summary_row["cnt"]
        and abs(_sql_row["rev"] - summary_row["rev"]) < 1e-9
        and abs(_sql_row["avg_rev"] - summary_row["avg_rev"]) < 1e-9
    )

    mo.md(
        f"**The same summary in Spark SQL:**\n\n```sql\n{_live_sql}\n```\n\n"
        f"SQL result: {_sql_row['cnt']} orders · ${_sql_row['rev']:,.2f} · ${_sql_row['avg_rev']:,.2f} "
        f"(same as the DataFrame API above: **{_same}**)"
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Final Exam & Architecture Review Checklist
    - **MapReduce:** Can you trace `Input Split -> Map -> Combiner -> Shuffle/Sort -> Reduce` and state when a Combiner is mathematically valid (associative & commutative)?
    - **Spark Execution:** Can you distinguish **Transformations** (lazy, build DAG) from **Actions** (eager, trigger jobs) and **Narrow** vs. **Wide** dependencies (shuffle boundaries)?
    - **RDDs:** Do you know when to choose `map` vs. `flatMap`, and why `reduceByKey` / `aggregateByKey` outperforms `groupByKey`?
    - **DataFrames & SQL:** Can you construct explicit `StructType` schemas, write `groupBy().agg()` pipelines, apply `Window` functions without losing row granularity, and read `.explain()` plans for **Predicate Pushdown** and **BroadcastHashJoin**?
    """)
    return


if __name__ == "__main__":
    app.run()
