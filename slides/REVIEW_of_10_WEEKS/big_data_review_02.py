import marimo

__generated_with = "0.23.10"
app = marimo.App(width="medium", app_title="Final Review: RDDs, DataFrames, GraphFrames")


@app.cell
def _():
    import atexit
    import contextlib
    import io
    import logging
    import os
    import shutil
    import tempfile

    import marimo as mo
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from pyspark.sql.window import Window
    from graphframes import GraphFrame


    def table(df):
        """Show a SMALL Spark DataFrame as a pandas table (toPandas brings every row to the driver)."""
        return df.toPandas()


    def answer(*items, title="👉 Show the answer"):
        """Fold an answer into a closed box, so the class can try the question first."""
        return mo.accordion({title: mo.vstack(list(items))})


    def sql_answer(*items):
        """Fold the other-API version (Spark SQL or DataFrame API) of a solution into its own box."""
        return answer(*items, title="🔁 Show the same solution in the other API")


    def rows_differ(df_a, df_b):
        """Rows in one result but not the other (0 = same rows; columns are compared by position)."""
        return df_a.exceptAll(df_b).count() + df_b.exceptAll(df_a).count()


    mo.md(r"""
    # Final Review (90 minutes): RDDs, DataFrames and GraphFrames

    **MSIS-2413 Big Data Modeling & Analytics — one story, three Spark APIs, 16 questions**

    We follow one small, made-up city transit system, **Riverton Metro**, through the
    Spark part of the course. Riders tap a fare card when they travel; every trip is one log
    line. We will clean and aggregate the log with **RDDs**, analyze it with **DataFrames**
    and **Spark SQL**, and study the rail network itself with **GraphFrames**.
    (MapReduce is not part of this review.)

    ### Roadmap (90 minutes)

    | Block | Minutes | Course weeks | Topic | Questions |
    | :--- | :---: | :---: | :--- | :---: |
    | 0 | 5 | 1, 4 | Big data, Spark architecture, `SparkSession`, lazy evaluation | — |
    | 1 | 25 | 4 – 6 | **RDDs**: creating, `filter` / `map` / `flatMap`, actions, pair RDDs, `reduceByKey` / `groupByKey` / `aggregateByKey` / `combineByKey`, joins, narrow vs. wide, caching | Q1 – Q6 |
    | 2 | 32 | 8, 10 | **DataFrames & Spark SQL**: schemas, reading CSV, ANSI casts, columns, `groupBy().agg()`, join types, window functions, SQL, Catalyst plans | Q7 – Q12 |
    | 3 | 23 | 9 | **GraphFrames**: vertices + edges, degrees, motif finding, BFS, shortest paths, connected components, PageRank | Q13 – Q16 |
    | 4 | 5 | all | Interactive route finder, review checklist, Q&A | — |

    ### How each part works

    1. **Concept** (a text cell): the idea in a few lines.
    2. **Code** (a code cell): a small, commented example on the Riverton data.
    3. **Question** (a text cell): what we want to know, why it matters, and a hint.
    4. **Solution** (a code cell): the code that answers it. Its output is folded in a
       **"Show the answer"** box: try the question first, then open the box. The answer text
       explains the result, and every number in it is computed by Spark, not typed by hand.
    5. **Same solution, other API** (a code cell): every DataFrame solution is also written in
       **Spark SQL**, and every SQL solution with the **DataFrame API**, in a folded
       **"Show the same solution in the other API"** box. `rows_differ` (an `exceptAll` in
       both directions) proves the two return the same rows. Graph *algorithms* (BFS,
       shortest paths, connected components) get a SQL version with a recursive query
       (`WITH RECURSIVE`, Spark 4.1+); PageRank has no plain SQL version.

    **Run it:** `marimo edit big_data_review_02.py`
    (needs `pyspark`, `graphframes-py==0.12.2`, `pandas`, `marimo`; Spark downloads the
    GraphFrames Java library the first time, see the next cell).
    """)
    return (
        F,
        GraphFrame,
        T,
        Window,
        answer,
        atexit,
        contextlib,
        io,
        logging,
        mo,
        os,
        rows_differ,
        shutil,
        sql_answer,
        table,
        tempfile,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Block 0 (00:00 – 00:05): Spark architecture in one picture

    * **Big data** = data too big (volume), too fast (velocity) or too varied (variety) for
      one machine. The answer is a **cluster**: many cheap machines working in parallel.
    * **Driver**: runs your Python program, holds the `SparkSession`, turns your code into a
      **DAG** (directed acyclic graph) of steps, splits it into **stages** and **tasks**, and
      collects results.
    * **Cluster manager** (Standalone, YARN, Kubernetes): hands out machines.
    * **Executors**: worker processes; each runs **one task per partition** and can keep
      (cache) partitions in memory.
    * **Lazy evaluation**: **transformations** (`map`, `filter`, `select`, `groupBy`, ...) only
      add a step to the plan; nothing runs until an **action** (`count`, `collect`, `take`,
      `show`, `write`, ...) asks for a result.
    * **Fault tolerance through lineage**: every RDD/DataFrame remembers how it was built,
      so a lost partition is simply recomputed.

    **The cell below** starts Spark on this laptop: `local[*]` means "one executor thread per
    CPU core". `spark.jars.packages` asks Spark to download the **GraphFrames** Java library
    (`spark4_2.13` = built for Spark 4 / Scala 2.13). We also make a temporary work folder
    (for a CSV file and for the checkpoints that `connectedComponents()` needs); it is deleted
    when Python exits.
    """)
    return


@app.cell
def _(atexit, mo, os, shutil, tempfile):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("final-review-90min")
        .master("local[*]")
        .config("spark.jars.packages", "io.graphframes:graphframes-spark4_2.13:0.12.2")
        .config("spark.sql.shuffle.partitions", "4")  # small data: few shuffle partitions
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext  # the RDD entry point lives inside the SparkSession

    work_dir = tempfile.mkdtemp(prefix="final_review_")
    atexit.register(shutil.rmtree, work_dir, True)
    sc.setCheckpointDir(os.path.join(work_dir, "checkpoints"))

    mo.md(
        f"Spark **{spark.version}** is running · master `{sc.master}` · "
        f"default parallelism **{sc.defaultParallelism}** (= CPU cores on this machine)"
    )
    return sc, spark, work_dir


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Block 1 (00:05 – 00:30): RDDs (Resilient Distributed Datasets)

    ### 1.1 What an RDD is

    An RDD is an **immutable**, **partitioned** collection of records that Spark processes
    **in parallel**. "Resilient" = rebuilt from its lineage if a partition is lost.

    * **Create** one with `sc.parallelize(python_list, numSlices)` or `sc.textFile(path)`,
      or by transforming another RDD.
    * **Transformations** return a new RDD and are lazy: `map`, `filter`, `flatMap`,
      `distinct`, `reduceByKey`, `join`, ...
    * **Actions** return a Python value to the driver and start a job: `count`, `collect`,
      `take`, `first`, `takeOrdered`, `reduce`, `countByKey`, `saveAsTextFile`, ...

    **The cell below** is the raw Riverton trip log: one string per trip,
    `trip_id|card_id|from_station|to_station|hour|fare`. Like every real log it has two bad
    lines (look for them!). We spread it over **3 partitions** and use `glom()` (turns each
    partition into a list) to see how Spark split it.
    """)
    return


@app.cell
def _(sc):
    raw_trip_lines = [
        "T01|C01|S1|S2|7|2.50",
        "T02|C02|S4|S1|8|2.50",
        "T03|C01|S2|S1|17|2.50",
        "T04|C03|S1|S5|9|6.00",
        "T05|C04|S3|S7|8|3.25",
        "T06|C02|S1|S4|18|2.50",
        "T07|C05|S6|S1|8|3.25",
        "T08|C03|S5|S7|12|3.25",
        "T09|C01|S1|S2|8|2.50",
        "T10|C06|S8|S9|10|1.75",
        "T11|C04|S7|S3|18|3.25",
        "T12|C05|S1|S6|19|3.25",
        "T13|C02|S4|S2|12|2.50",
        "BAD|C09|S1",               # broken line: only 3 fields
        "T14|C08|S2|S3|8|2.50",
        "T15|C01|S2|S1|18|2.50",
        "T16|C03|S7|S5|17|N/A",     # broken fare: not a number
        "T17|C06|S9|S8|16|1.75",
        "T18|C04|S3|S1|9|2.50",
    ]

    # sc.parallelize = create an RDD from a Python list, split into 3 partitions
    lines_rdd = sc.parallelize(raw_trip_lines, numSlices=3)

    # count() and glom().collect() are ACTIONS: they run a job and return Python values
    _sizes = lines_rdd.glom().map(len).collect()
    print("lines            :", lines_rdd.count())
    print("partitions       :", lines_rdd.getNumPartitions())
    print("lines / partition:", _sizes)
    return lines_rdd, raw_trip_lines


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 1 — `filter` + `map`: clean and parse the log

    **Task:** keep only the lines that have **6 fields and a numeric fare**, and turn each one
    into a tuple `(trip_id, card_id, from_station, to_station, hour:int, fare:float)`.
    How many valid trips are there, and which lines are dropped?

    **Why it matters:** real data is dirty. If you call `float("N/A")` inside a `map`, the
    whole Spark job fails, and only when an action runs (lazy evaluation!).

    **Hint:** `filter(is_valid)` first (narrow transformation, removes rows), then
    `map(parse)` (narrow, exactly one output per input). Then use the actions `count()` and `first()`.
    """)
    return


@app.cell
def _(answer, lines_rdd, mo):
    def is_valid(line):
        parts = line.split("|")
        if len(parts) != 6:
            return False
        try:
            float(parts[5])
            return True
        except ValueError:
            return False


    def parse_trip(line):
        trip_id, card_id, src, dst, hour, fare = line.split("|")
        return (trip_id, card_id, src, dst, int(hour), float(fare))


    trips_rdd = lines_rdd.filter(is_valid).map(parse_trip)  # 2 lazy transformations
    trips_rdd.cache()                                        # reused by many later cells

    _n_valid = trips_rdd.count()                             # action: the job runs now
    _dropped = lines_rdd.filter(lambda line: not is_valid(line)).collect()

    answer(
        mo.md(f"""
    **Answer:** **{_n_valid}** valid trips; **{len(_dropped)}** lines dropped: `{_dropped}`.

    First parsed record (`first()` is an action): `{trips_rdd.first()}`

    **Why it works:** `filter` keeps a line only when `is_valid` returns `True`, so `map` never
    sees a broken line and `int()` / `float()` cannot fail. Both steps are *narrow*: each
    partition is processed on its own, no data moves between machines. We also `cache()`
    `trips_rdd`, because the next questions use it again and again; without the cache, every
    action would re-read and re-parse the log.

    *Another way:* one `flatMap` that returns `[record]` for a good line and `[]` for a bad
    one does the filter and the parse in a single step.
    """)
    )
    return (trips_rdd,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 2 — `map` vs. `flatMap`: which stations were used?

    **Task:** list every station that appears in a trip, as a start **or** an end, without
    repeats.

    **Why it matters:** `map` gives exactly **one** output per input; `flatMap` gives **zero or
    more** outputs per input and *flattens* them. Exams love this difference.

    **Hint:** for each trip return the list `[from_station, to_station]`, flatten it,
    then `distinct()` (a *wide* transformation: equal values must meet on one partition).
    """)
    return


@app.cell
def _(answer, mo, trips_rdd):
    _pairs_map = trips_rdd.map(lambda t: [t[2], t[3]])        # one LIST per trip
    _stations_flat = trips_rdd.flatMap(lambda t: [t[2], t[3]])  # one STATION per element
    _used_stations = _stations_flat.distinct().sortBy(lambda s: s).collect()

    answer(
        mo.md(f"""
    **Answer:** **{len(_used_stations)}** stations were used: `{_used_stations}`.

    | | `map(lambda t: [src, dst])` | `flatMap(lambda t: [src, dst])` |
    | :--- | :---: | :---: |
    | number of elements | {_pairs_map.count()} | {_stations_flat.count()} |
    | first element | `{_pairs_map.first()}` | `'{_stations_flat.first()}'` |

    **Why it works:** `map` keeps one element per trip (each element is a list), while
    `flatMap` unpacks the list, so every trip gives two station elements. `distinct()` then removes
    repeats; it needs a **shuffle**, so it starts a new stage. `sortBy` is only there to give
    a stable order for the answer.
    """)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 1.2 Pair RDDs and the reducers by key

    An RDD of 2-tuples `(key, value)` is a **pair RDD**, and it gets the "by key" operations:

    | Operation | What it does | Shuffle | Use it for |
    | :--- | :--- | :--- | :--- |
    | `reduceByKey(f)` | combines values **inside each partition first**, then shuffles the partial results | small | sums, counts, min, max (`f` associative + commutative) |
    | `groupByKey()` | shuffles **every** `(key, value)` and gives `(key, iterable)` | large (memory risk on big keys) | when you really need all values of a key |
    | `aggregateByKey(zero, seqOp, combOp)` | like `reduceByKey`, but the result type can differ from the value type | small | `(sum, count)` → average |
    | `combineByKey(create, mergeValue, mergeCombiners)` | the general version; the others are built on it | small | custom per-key structures |
    | `mapValues(f)` | changes the value, keeps the key (and the partitioning) | none | finishing touches |
    | `sortBy`, `sortByKey`, `takeOrdered(n, key)`, `top(n)` | ordering / top-N | sort = shuffle | rankings |

    The next three questions use these on `trips_rdd`.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 3 — `reduceByKey`: the top 3 riders by money spent

    **Task:** for every card, compute **total fare** and **number of trips** in one pass,
    then show the **top 3** cards by total fare (ties broken by `card_id`).

    **Why it matters:** "per key totals + top-N" is the most common big-data question.

    **Hint:** map each trip to `(card_id, (fare, 1))`, then add the tuples position by position
    with `reduceByKey`. For the top 3, `takeOrdered(3, key=...)` sorts by the key function
    and returns only 3 rows to the driver (no need to `collect()` everything).
    """)
    return


@app.cell
def _(answer, mo, trips_rdd):
    card_totals_rdd = (
        trips_rdd
        .map(lambda t: (t[1], (t[5], 1)))                         # (card, (fare, 1))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))     # add fares, add counts
        .mapValues(lambda v: (round(v[0], 2), v[1]))              # tidy the money
    )

    # negative total = highest first; card_id breaks ties
    _top3 = card_totals_rdd.takeOrdered(3, key=lambda kv: (-kv[1][0], kv[0]))
    _rows = "\n".join(f"| {c} | ${tot:.2f} | {n} |" for c, (tot, n) in _top3)

    answer(
        mo.md(f"""
    **Answer:**

    | card | total fare | trips |
    | :--- | ---: | ---: |
    {_rows}

    All cards: `{sorted(card_totals_rdd.collect())}`

    **Why it works:** the value `(fare, 1)` carries both things we want to add. The function
    `lambda a, b: (a[0]+b[0], a[1]+b[1])` is associative and commutative, so Spark can add
    inside each partition **before** the shuffle (like a combiner) and again after it.
    `takeOrdered` with the key `(-total, card_id)` gives highest totals first and a stable
    order for ties.
    """)
    )
    return (card_totals_rdd,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 4 — `aggregateByKey` and `combineByKey`: average fare per start station

    **Task:** compute the **average fare of trips starting at each station**, correctly.

    **Why it matters:** an average is **not** associative: the average of partition averages
    is wrong when partitions have different sizes. The fix is to carry `(sum, count)` and
    divide at the very end.

    **Hint:** `aggregateByKey((0.0, 0), seqOp, combOp)`: `seqOp` adds **one fare** to an
    accumulator (inside a partition); `combOp` adds **two accumulators** (across
    partitions). Then use `mapValues` to compute `sum / count`. Do it again with `combineByKey` to
    see the same result.
    """)
    return


@app.cell
def _(answer, mo, trips_rdd):
    _by_start = trips_rdd.map(lambda t: (t[2], t[5]))         # (from_station, fare)

    # aggregateByKey: zero value, seqOp (acc + value), combOp (acc + acc)
    _avg_agg = (
        _by_start
        .aggregateByKey(
            (0.0, 0),
            lambda acc, fare: (acc[0] + fare, acc[1] + 1),
            lambda a, b: (a[0] + b[0], a[1] + b[1]),
        )
        .mapValues(lambda s: round(s[0] / s[1], 2))
        .sortByKey()
        .collect()
    )

    # combineByKey: createCombiner (first value), mergeValue, mergeCombiners
    _avg_comb = (
        _by_start
        .combineByKey(
            lambda fare: (fare, 1),
            lambda acc, fare: (acc[0] + fare, acc[1] + 1),
            lambda a, b: (a[0] + b[0], a[1] + b[1]),
        )
        .mapValues(lambda s: round(s[0] / s[1], 2))
        .sortByKey()
        .collect()
    )

    _rows = "\n".join(f"| {s} | ${a:.2f} |" for s, a in _avg_agg)
    answer(
        mo.md(f"""
    **Answer:**

    | start station | average fare |
    | :--- | ---: |
    {_rows}

    Same result with `combineByKey`? **{_avg_agg == _avg_comb}**

    **Why it works:** the accumulator `(sum, count)` *can* be added in any order, so it is
    safe to combine inside partitions and then across partitions. Only after all the adding do we
    divide (`mapValues`). The two APIs differ only in how the first value is handled:
    `aggregateByKey` starts from a **zero value** `(0.0, 0)`; `combineByKey` builds the
    accumulator from the **first value** it sees (`createCombiner`).
    """)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 5 — `groupByKey`: who is a commuter?

    **Task:** a **commuter** is a card with at least one trip in the morning peak
    (hours 7–9) **and** at least one in the evening peak (hours 17–19). Which cards are
    commuters? Show each card's sorted list of trip hours.

    **Why it matters:** this needs to see **all** the hours of a card together, which is
    the one honest use of `groupByKey`. For a plain count or sum, `reduceByKey` is better.

    **Hint:** `map` to `(card_id, hour)`, `groupByKey()`, `mapValues(sorted)`, then `filter`
    on the list.
    """)
    return


@app.cell
def _(answer, mo, trips_rdd):
    _hours_by_card = (
        trips_rdd
        .map(lambda t: (t[1], t[4]))      # (card, hour)
        .groupByKey()                     # (card, iterable of hours): wide, shuffles every pair
        .mapValues(sorted)                # iterable -> sorted Python list
        .sortByKey()
    )


    def is_commuter(hours):
        return any(7 <= h <= 9 for h in hours) and any(17 <= h <= 19 for h in hours)


    _commuters = _hours_by_card.filter(lambda kv: is_commuter(kv[1])).keys().collect()
    _rows = "\n".join(
        f"| {c} | {h} | {'✅' if is_commuter(h) else ''} |" for c, h in _hours_by_card.collect()
    )

    answer(
        mo.md(f"""
    **Answer:** commuters = **{_commuters}**

    | card | trip hours | commuter |
    | :--- | :--- | :---: |
    {_rows}

    **Why it works:** after `groupByKey` each card has *all* its hours in one place, so a
    rule that looks at the whole list ("an AM hour **and** a PM hour") is easy to write.
    The cost: `groupByKey` sends **every** `(card, hour)` pair across the network and keeps a
    whole list in memory per key. If the question were just "how many trips per card?",
    `map(lambda t: (t[1], 1)).reduceByKey(add)` sends only one partial count per card
    per partition.
    """)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 1.3 Narrow vs. wide, stages, and caching

    * **Narrow** (`map`, `filter`, `flatMap`, `mapValues`, `union`): each output partition
      needs **one** input partition. Spark chains them into one **stage** (pipelining).
    * **Wide** (`reduceByKey`, `groupByKey`, `distinct`, `join`, `sortBy`, `repartition`):
      an output partition needs data from **many** input partitions, so there is a
      **shuffle**, which starts a **new stage**.
    * `cache()` / `persist(level)` keep a computed RDD in executor memory for reuse;
      `unpersist()` frees it.
    * `repartition(n)` = full shuffle, can grow or shrink; `coalesce(n)` = shrink only,
      no shuffle.

    **The cell below** prints the lineage of `card_totals_rdd` from Question 3 with
    `toDebugString()`. Each change of indentation (`+-`) is a **shuffle boundary**. The
    `CachedPartitions` line shows `trips_rdd` is cached.
    """)
    return


@app.cell
def _(card_totals_rdd, trips_rdd):
    print(card_totals_rdd.toDebugString().decode("utf-8"))
    print()
    print("trips_rdd is cached:", trips_rdd.is_cached)
    print("partitions of card_totals_rdd:", card_totals_rdd.getNumPartitions())
    print("after coalesce(1)            :", card_totals_rdd.coalesce(1).getNumPartitions())
    print("after repartition(6)         :", card_totals_rdd.repartition(6).getNumPartitions())
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 6 — RDD joins: trips by rider type, and unknown cards

    The card office keeps a small table of registered cards: `(card_id, rider_type)`.

    **Task:** (a) count trips per **rider type** with `join`; (b) find trips whose card is
    **not registered**, with `leftOuterJoin`.

    **Why it matters:** joining two pair RDDs `(K, V)` and `(K, W)` gives `(K, (V, W))`.
    An inner `join` silently **drops** keys that are missing on one side; `leftOuterJoin`
    keeps them with `None`, which is how you find data-quality problems.

    **Hint:** key both RDDs by `card_id`. After the join, map `(card, (trip_id, rider_type))`
    to `(rider_type, 1)` and `reduceByKey`.
    """)
    return


@app.cell
def _(answer, mo, sc, trips_rdd):
    registered_cards = [
        ("C01", "Adult"),
        ("C02", "Student"),
        ("C03", "Adult"),
        ("C04", "Senior"),
        ("C05", "Student"),
        ("C06", "Senior"),
        ("C07", "Adult"),   # registered, but never rode
    ]
    _cards_rdd = sc.parallelize(registered_cards)
    _trip_by_card = trips_rdd.map(lambda t: (t[1], t[0]))     # (card, trip_id)

    # (a) inner join -> (card, (trip_id, rider_type))
    _per_type = (
        _trip_by_card.join(_cards_rdd)
        .map(lambda kv: (kv[1][1], 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda kv: (-kv[1], kv[0]))
        .collect()
    )

    # (b) left outer join -> rider_type is None when the card is unknown
    _unknown = (
        _trip_by_card.leftOuterJoin(_cards_rdd)
        .filter(lambda kv: kv[1][1] is None)
        .map(lambda kv: (kv[1][0], kv[0]))
        .collect()
    )
    _joined_total = sum(n for _, n in _per_type)

    answer(
        mo.md(f"""
    **Answer (a):** trips per rider type: `{_per_type}` (total **{_joined_total}** trips).

    **Answer (b):** trips with an unregistered card (trip, card): `{_unknown}`.

    **Why it works:** the inner join kept only {_joined_total} of the
    {trips_rdd.count()} trips: the trip by the unknown card disappeared **without any
    error**. `leftOuterJoin` keeps every left row and puts `None` where the right side is
    missing, so `filter(... is None)` finds exactly the rows the inner join lost. Card C07
    is registered but has no trips, so it appears in neither answer (a `rightOuterJoin` or
    `fullOuterJoin` would show it). A join is a **wide** transformation: both sides are
    shuffled so equal keys meet.
    """)
    )
    return (registered_cards,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Block 2 (00:30 – 01:02): DataFrames and Spark SQL

    ### 2.1 From RDDs to DataFrames

    A **DataFrame** is a distributed table: rows with **named, typed columns** (a
    **schema**). You describe **what** you want with column expressions; the **Catalyst**
    optimizer decides **how** to run it, and **Tungsten** runs it efficiently. With RDDs your
    Python lambdas are black boxes Spark cannot optimize.

    Ways to create a DataFrame: (1) from an RDD (`toDF`, `createDataFrame(rdd, schema)`);
    (2) from Python rows plus an explicit `StructType`; (3) from files with `spark.read`
    (`csv`, `json`, `parquet`, ...); (4) from SQL with `spark.sql(...)`.

    **The cell below** uses all three file-free ways and one file-based way:

    * `trips_from_rdd_df`: our clean `trips_rdd` turned into a DataFrame with `toDF`.
    * `stations_df` and `cards_df`: two small dimension tables with explicit schemas.
    * `raw_trips_df`: the **raw** log written to a CSV file and read back with
      `spark.read.csv`. We read every column as a **string** on purpose: cleaning is the next
      question.
    """)
    return


@app.cell
def _(T, os, raw_trip_lines, registered_cards, spark, trips_rdd, work_dir):
    # (1) RDD -> DataFrame: give the column names, Spark infers the types
    trips_from_rdd_df = trips_rdd.toDF(["trip_id", "card_id", "from_station", "to_station", "hour", "fare"])

    # (2) Python rows + explicit StructType (no inference pass, exact types)
    _stations_schema = T.StructType([
        T.StructField("station_id", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("zone", T.IntegerType(), False),
    ])
    stations_df = spark.createDataFrame(
        [
            ("S1", "Central", 1), ("S2", "Market", 1), ("S3", "Harbor", 2),
            ("S4", "University", 2), ("S5", "Airport", 3), ("S6", "Stadium", 2),
            ("S7", "Riverside", 3), ("S8", "Old Mill", 3), ("S9", "Hilltop", 3),
        ],
        schema=_stations_schema,
    )
    cards_df = spark.createDataFrame(registered_cards, schema="card_id STRING, rider_type STRING")

    # (3) a real file: write the raw log as CSV, read it back with all columns as strings
    _csv_path = os.path.join(work_dir, "trips.csv")
    with open(_csv_path, "w") as _f:
        _f.write("trip_id,card_id,from_station,to_station,hour,fare\n")
        for _line in raw_trip_lines:
            _f.write(_line.replace("|", ",") + "\n")
    raw_trips_df = spark.read.option("header", True).csv(_csv_path)   # no inferSchema -> strings

    print("trips_from_rdd_df schema (types inferred from the Python tuples):")
    trips_from_rdd_df.printSchema()
    print("raw_trips_df schema (read from CSV, every column is a string):")
    raw_trips_df.printSchema()
    raw_trips_df.orderBy("trip_id").show(5)
    return cards_df, raw_trips_df, stations_df


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 7 — Spark 4 ANSI mode: cast safely and clean

    **Task:** turn `raw_trips_df` into a clean `trips_df` with `hour` as `int` and `fare` as
    `double`, dropping rows that are incomplete or have no valid fare. How many rows are
    dropped, and why?

    **Why it matters:** Spark 4 runs in **ANSI mode**: `F.col("fare").cast("double")` on
    the text `"N/A"` **fails the whole query** (`CAST_INVALID_INPUT`) instead of quietly
    returning `null`. `F.try_cast` (or `try_to_number`, `try_to_date`) returns `null` instead, and then you
    decide what to do with the nulls.

    **Hint:** show the failing `cast` inside `try/except`, then use `try_cast` and
    `na.drop(subset=[...])`.
    """)
    return


@app.cell
def _(F, answer, logging, mo, raw_trips_df, sc, table):
    # 1) the trap: a plain cast fails at the ACTION (show/collect), not when it is written.
    #    (We silence Spark's logs for this one call, so the expected error is not printed twice.)
    sc.setLogLevel("OFF")
    logging.getLogger("DataFrameQueryContextLogger").disabled = True
    try:
        raw_trips_df.select(F.col("fare").cast("double")).collect()
        _cast_result = "no error (ANSI mode is off)"
    except Exception as _err:
        _cast_result = f"`{type(_err).__name__}`: " + str(_err).splitlines()[0][:110]
    finally:
        sc.setLogLevel("ERROR")
        logging.getLogger("DataFrameQueryContextLogger").disabled = False

    # 2) the fix: try_cast gives NULL for text that is not a number
    _typed_df = (
        raw_trips_df
        .withColumn("hour", F.col("hour").try_cast("int"))
        .withColumn("fare", F.col("fare").try_cast("double"))
    )
    _bad_df = _typed_df.filter(F.col("to_station").isNull() | F.col("fare").isNull())
    trips_df = _typed_df.na.drop(subset=["to_station", "hour", "fare"])

    answer(
        mo.md(f"""
    **Plain `cast("double")` on the raw column:** {_cast_result}

    **Answer:** the CSV has **{raw_trips_df.count()}** rows; **{_bad_df.count()}** are dropped,
    leaving **{trips_df.count()}** clean trips (the same number as `trips_rdd`). The dropped
    rows:
    """),
        table(_bad_df.orderBy("trip_id")),
        mo.md("""
    **Why it works:** the CSV reader does not reject the short line `BAD,C09,S1`; it fills
    the missing columns with `null` (PERMISSIVE mode). `try_cast` turns `"N/A"` into `null`
    instead of failing. Then `na.drop(subset=...)` removes every row with a `null` in the
    columns we need. Same data, same result as the RDD `filter` in Question 1, but written
    as column expressions Spark can optimize.
    """),
    )
    return (trips_df,)


@app.cell
def _(logging, mo, raw_trips_df, rows_differ, sc, spark, sql_answer, table, trips_df):
    raw_trips_df.createOrReplaceTempView("raw_trips")

    # the same trap in SQL: CAST fails under ANSI mode (logs silenced for this one call)
    sc.setLogLevel("OFF")
    logging.getLogger("DataFrameQueryContextLogger").disabled = True
    try:
        spark.sql("SELECT CAST(fare AS DOUBLE) FROM raw_trips").collect()
        _sql_cast_result = "no error (ANSI mode is off)"
    except Exception as _err:
        _sql_cast_result = f"`{type(_err).__name__}`: " + str(_err).splitlines()[0][:110]
    finally:
        sc.setLogLevel("ERROR")
        logging.getLogger("DataFrameQueryContextLogger").disabled = False

    # the fix: TRY_CAST, then keep only complete rows
    _clean_sql = """
    SELECT trip_id, card_id, from_station, to_station, hour, fare
    FROM (SELECT trip_id, card_id, from_station, to_station,
                 TRY_CAST(hour AS INT)    AS hour,
                 TRY_CAST(fare AS DOUBLE) AS fare
          FROM raw_trips)
    WHERE to_station IS NOT NULL AND hour IS NOT NULL AND fare IS NOT NULL
    """
    _trips_sql_df = spark.sql(_clean_sql)

    sql_answer(
        mo.md(f"""
    **Spark SQL** (`raw_trips` is a temp view of `raw_trips_df`):

    ```sql{_clean_sql}```

    Plain `CAST(fare AS DOUBLE)` in SQL: {_sql_cast_result}

    **{_trips_sql_df.count()}** clean rows; rows that differ from the DataFrame `trips_df`:
    **{rows_differ(_trips_sql_df, trips_df)}**. The first rows:
    """),
        table(_trips_sql_df.orderBy("trip_id").limit(5)),
        mo.md("""
    `F.col(c).try_cast(t)` ↔ `TRY_CAST(c AS t)`; `na.drop(subset=[...])` ↔ `WHERE c IS NOT NULL AND ...`.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 2.2 Working with columns

    * `select`, `withColumn(name, expr)`, `withColumnRenamed`, `drop`
    * `F.col`, `F.lit`, arithmetic, `F.round`, `F.when(...).when(...).otherwise(...)`
    * `filter` / `where` (same thing), `isin`, `between`, `isNull`
    * `orderBy(F.desc(...), tie_breaker)`: always add a tie-breaker, so `show()` prints the same
      rows every time.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 8 — `withColumn` + `when`: peak vs. off-peak revenue

    **Task:** label each trip `"AM peak"` (hours 7–9), `"PM peak"` (17–19) or `"off-peak"`,
    then compute trips and revenue per period.

    **Why it matters:** this is the DataFrame version of an `if / elif / else` in a `map`,
    followed by a `reduceByKey`, in two readable lines.

    **Hint:** `F.when(F.col("hour").between(7, 9), "AM peak").when(...).otherwise(...)`,
    then `groupBy("period").agg(F.count("*"), F.round(F.sum("fare"), 2))`.
    """)
    return


@app.cell
def _(F, answer, mo, table, trips_df):
    trips_period_df = trips_df.withColumn(
        "period",
        F.when(F.col("hour").between(7, 9), "AM peak")
        .when(F.col("hour").between(17, 19), "PM peak")
        .otherwise("off-peak"),
    )
    by_period_df = (
        trips_period_df.groupBy("period")
        .agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"))
        .orderBy(F.desc("revenue"), "period")
    )
    _top = by_period_df.collect()
    _top = _top[0] if _top else None

    answer(
        table(by_period_df),
        mo.md(f"""
    **Answer:** the **{_top['period']}** brings the most money: **{_top['trips']}** trips,
    **${_top['revenue']:.2f}**.

    **Why it works:** `withColumn` adds a column computed from each row (narrow, like `map`).
    `when` conditions are checked in order, and the first true one wins; `otherwise` is the
    `else`. `groupBy().agg()` is the DataFrame `reduceByKey`: Spark does a partial
    aggregation before the shuffle and a final one after it. `between(7, 9)` includes both ends.
    """),
    )
    return by_period_df, trips_period_df


@app.cell
def _(by_period_df, mo, rows_differ, spark, sql_answer, table, trips_df):
    trips_df.createOrReplaceTempView("trips")

    _period_sql = """
    SELECT period,
           COUNT(*)            AS trips,
           ROUND(SUM(fare), 2) AS revenue
    FROM (SELECT *,
                 CASE WHEN hour BETWEEN 7 AND 9   THEN 'AM peak'
                      WHEN hour BETWEEN 17 AND 19 THEN 'PM peak'
                      ELSE 'off-peak'
                 END AS period
          FROM trips)
    GROUP BY period
    ORDER BY revenue DESC, period
    """
    _period_sql_df = spark.sql(_period_sql)

    sql_answer(
        mo.md(f"**Spark SQL** (`trips` is a temp view of `trips_df`):\n\n```sql{_period_sql}```"),
        table(_period_sql_df),
        mo.md(f"""
    Rows that differ from the DataFrame result: **{rows_differ(_period_sql_df, by_period_df)}**.
    `F.when(...).when(...).otherwise(...)` ↔ `CASE WHEN ... WHEN ... ELSE ... END`;
    `withColumn` ↔ an extra expression in an inner `SELECT *, ...`; `groupBy().agg()` ↔ `GROUP BY`.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 2.3 Aggregations and join types

    `groupBy(cols).agg(F.count, F.countDistinct, F.sum, F.avg, F.min, F.max, F.collect_set, ...)`
    computes many summaries in **one** pass.

    | `how=` | keeps |
    | :--- | :--- |
    | `"inner"` | rows with a match on both sides |
    | `"left"` / `"right"` / `"full"` | all rows of one / the other / both sides, `null` where no match |
    | `"left_semi"` | left rows that **have** a match (left columns only, no duplicates) |
    | `"left_anti"` | left rows that have **no** match: the "who is missing?" join |

    `F.broadcast(small_df)` sends a small table to every executor, so the big table is not
    shuffled (a **broadcast hash join**).
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 9 — join + `groupBy().agg()`: revenue by start zone

    **Task:** for each **zone** of the start station, report the number of trips, the number
    of different riders (cards), total revenue and average fare. Highest revenue first.

    **Why it matters:** "join a fact table to a dimension, then aggregate" is the
    standard analytics query. You will write it again in SQL in Question 12.

    **Hint:** join `trips_df.from_station` to `stations_df.station_id`, then one `agg` with
    four functions.
    """)
    return


@app.cell
def _(F, answer, mo, stations_df, table, trips_df):
    zone_summary_df = (
        trips_df
        .join(stations_df, trips_df.from_station == stations_df.station_id, "inner")
        .groupBy("zone")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("card_id").alias("riders"),
            F.round(F.sum("fare"), 2).alias("revenue"),
            F.round(F.avg("fare"), 2).alias("avg_fare"),
        )
        .orderBy(F.desc("revenue"), "zone")
    )
    _best = zone_summary_df.collect()
    _best = _best[0] if _best else None

    answer(
        table(zone_summary_df),
        mo.md(f"""
    **Answer:** zone **{_best['zone']}** earns the most: **{_best['trips']}** trips by
    **{_best['riders']}** riders, **${_best['revenue']:.2f}** in total.

    **Why it works:** the join gives each trip its start station's `zone`; `groupBy("zone")`
    then works like `reduceByKey` with four aggregations computed together. `countDistinct`
    counts each card once per zone (one card can make many trips). `orderBy` uses `zone`
    as the tie-breaker.
    """),
    )
    return (zone_summary_df,)


@app.cell
def _(mo, sql_answer):
    sql_answer(
        mo.md("""
    The Spark SQL version of this query **is Question 12**: try writing it yourself first, then
    compare. Question 12 also proves that both versions return exactly the same rows.
    """)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 10 — `left_anti` and `left_semi`: who is missing?

    **Task:** (a) which **registered cards never rode**? (b) which **trips use a card that is
    not registered**? (c) how many registered cards rode at least once?

    **Why it matters:** anti-joins are the cleanest way to find gaps between two tables
    (the RDD way in Question 6 needed `leftOuterJoin` + a `None` filter).

    **Hint:** (a) `cards_df.join(trips_df, "card_id", "left_anti")`;
    (b) the same with the sides swapped; (c) `left_semi`.
    """)
    return


@app.cell
def _(answer, cards_df, mo, table, trips_df):
    never_rode_df = cards_df.join(trips_df, "card_id", "left_anti").orderBy("card_id")
    unregistered_df = trips_df.join(cards_df, "card_id", "left_anti").orderBy("trip_id")
    active_cards_df = cards_df.join(trips_df, "card_id", "left_semi")

    answer(
        mo.md("**(a) Registered cards that never rode:**"),
        table(never_rode_df),
        mo.md("**(b) Trips by cards that are not registered:**"),
        table(unregistered_df.select("trip_id", "card_id", "from_station", "to_station")),
        mo.md(f"""
    **(c)** **{active_cards_df.count()}** of the {cards_df.count()} registered cards rode at least once.

    **Why it works:** `left_anti` keeps a left row only when **no** right row matches, and
    returns only the left columns. `left_semi` is its opposite: it keeps a left row when
    **at least one** right row matches, and, unlike an inner join, it never repeats the left row,
    even when a card has many trips. That is why (c) counts cards, not trips.
    """),
    )
    return active_cards_df, never_rode_df, unregistered_df


@app.cell
def _(
    active_cards_df,
    cards_df,
    mo,
    never_rode_df,
    rows_differ,
    spark,
    sql_answer,
    table,
    trips_df,
    unregistered_df,
):
    trips_df.createOrReplaceTempView("trips")
    cards_df.createOrReplaceTempView("cards")

    _sql_a = """
    SELECT c.*
    FROM cards c LEFT ANTI JOIN trips t ON c.card_id = t.card_id
    ORDER BY c.card_id
    """
    _sql_b = """
    SELECT t.*
    FROM trips t
    WHERE NOT EXISTS (SELECT 1 FROM cards c WHERE c.card_id = t.card_id)
    ORDER BY t.trip_id
    """
    _sql_c = """
    SELECT COUNT(*) AS active_cards
    FROM cards c LEFT SEMI JOIN trips t ON c.card_id = t.card_id
    """
    _a_df = spark.sql(_sql_a)
    _b_df = spark.sql(_sql_b)
    _c_rows = spark.sql(_sql_c).collect()
    _c = _c_rows[0]["active_cards"] if _c_rows else None

    # compare by column NAME order of the SQL result (a USING-style join may put card_id first)
    _diff = (rows_differ(_a_df, never_rode_df.select(*_a_df.columns))
             + rows_differ(_b_df, unregistered_df.select(*_b_df.columns)))

    sql_answer(
        mo.md(f"**(a) Spark SQL** (Spark's `LEFT ANTI JOIN`):\n\n```sql{_sql_a}```"),
        table(_a_df),
        mo.md(f"**(b) Spark SQL** (standard SQL `NOT EXISTS`, works in every database):\n\n```sql{_sql_b}```"),
        table(_b_df.select("trip_id", "card_id", "from_station", "to_station")),
        mo.md(f"""
    **(c) Spark SQL** (`LEFT SEMI JOIN`; standard SQL would use `WHERE EXISTS (...)`):

    ```sql{_sql_c}```

    → **{_c}** active cards (DataFrame API: {active_cards_df.count()}).
    Rows that differ from the DataFrame results in (a) + (b): **{_diff}**.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 2.4 Window functions

    A window function computes a value **for every row** from a group of related rows,
    **without collapsing** them (unlike `groupBy`).

    `Window.partitionBy(group_cols).orderBy(order_cols)` defines the window; then:

    * ranking: `F.row_number()`, `F.rank()`, `F.dense_rank()`
    * neighbors: `F.lag(col, 1)`, `F.lead(col, 1)`
    * running totals: `F.sum(col).over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))`
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 11 — windows: each rider's day, trip by trip

    **Task:** for every card, number its trips in time order, show the **running total** of
    fares, and the **hours since the previous trip**. Then keep only each card's **first
    trip of the day**.

    **Why it matters:** "first / last per group", "running total" and "change since last
    time" are window questions. `groupBy` cannot answer them because it keeps only one row
    per group.

    **Hint:** one window `partitionBy("card_id").orderBy("hour", "trip_id")` (with
    `trip_id` as the tie-breaker), used by `row_number`, `sum` (with `rowsBetween`) and `lag`.
    """)
    return


@app.cell
def _(F, Window, answer, mo, table, trips_df):
    _w = Window.partitionBy("card_id").orderBy("hour", "trip_id")
    _w_running = _w.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    rider_day_df = (
        trips_df
        .withColumn("trip_no", F.row_number().over(_w))
        .withColumn("running_fare", F.round(F.sum("fare").over(_w_running), 2))
        .withColumn("hours_since_prev", F.col("hour") - F.lag("hour", 1).over(_w))
        .select("card_id", "trip_no", "trip_id", "from_station", "to_station", "hour", "fare",
                "running_fare", "hours_since_prev")
        .orderBy("card_id", "trip_no")
    )
    first_trips_df = rider_day_df.filter("trip_no = 1").select("card_id", "trip_id", "hour")
    _c01 = rider_day_df.filter("card_id = 'C01'").collect()
    _c01_last = _c01[-1] if _c01 else None

    answer(
        table(rider_day_df),
        mo.md("**First trip of the day for each card** (`filter(trip_no = 1)`):"),
        table(first_trips_df),
        mo.md(f"""
    **Reading it:** card C01 made **{len(_c01)}** trips and spent
    **${_c01_last['running_fare']:.2f}** by its last one (the last `running_fare` = the
    card's total, the same number as Question 3).

    **Why it works:** every row stays; each one only gets extra columns computed
    from its own card's rows. `lag` returns `null` on a card's first trip (there is no previous one),
    so `hours_since_prev` is `null` there. Without `rowsBetween(unboundedPreceding,
    currentRow)` an ordered `sum` would use a RANGE frame, which treats trips with the same
    hour as one step; spelling out the frame makes it a true row-by-row running total.
    """),
    )
    return first_trips_df, rider_day_df


@app.cell
def _(first_trips_df, mo, rider_day_df, rows_differ, spark, sql_answer, table, trips_df):
    trips_df.createOrReplaceTempView("trips")

    _rider_day_sql = """
    SELECT card_id,
           ROW_NUMBER() OVER w                    AS trip_no,
           trip_id, from_station, to_station, hour, fare,
           ROUND(SUM(fare) OVER (PARTITION BY card_id ORDER BY hour, trip_id
                                 ROWS BETWEEN UNBOUNDED PRECEDING
                                      AND CURRENT ROW), 2) AS running_fare,
           hour - LAG(hour, 1) OVER w            AS hours_since_prev
    FROM trips
    WINDOW w AS (PARTITION BY card_id ORDER BY hour, trip_id)
    ORDER BY card_id, trip_no
    """
    _first_sql = f"""
    SELECT card_id, trip_id, hour
    FROM ({_rider_day_sql.strip()}) AS rider_day
    WHERE trip_no = 1
    """
    _rider_day_sql_df = spark.sql(_rider_day_sql)
    _first_sql_df = spark.sql(_first_sql)
    _diff = rows_differ(_rider_day_sql_df, rider_day_df) + rows_differ(_first_sql_df, first_trips_df)

    sql_answer(
        mo.md(f"""
    **Spark SQL:** the named window `w` (the `WINDOW` clause) serves `ROW_NUMBER` and `LAG`; the
    running sum needs its own frame, so its window is written out in full (Spark does not
    accept `OVER (w ROWS BETWEEN ...)`):

    ```sql{_rider_day_sql}```

    **First trip of the day:** a window value cannot be used in `WHERE` of the same `SELECT`,
    so wrap the query and filter outside:

    ```sql
    SELECT card_id, trip_id, hour
    FROM ( ...the query above... ) AS rider_day
    WHERE trip_no = 1
    ```
    """),
        table(_first_sql_df),
        mo.md(f"""
    Rows that differ from the DataFrame results (both tables): **{_diff}**.
    `Window.partitionBy(...).orderBy(...)` ↔ `OVER (PARTITION BY ... ORDER BY ...)`;
    `.rowsBetween(Window.unboundedPreceding, Window.currentRow)` ↔
    `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 12 — Spark SQL: the same query, in SQL

    **Task:** register `trips_df` and `stations_df` as **temporary views**, rewrite
    Question 9 (revenue by start zone) in SQL, and **prove** both versions return the same rows.

    **Why it matters:** DataFrame code and SQL go through the **same** Catalyst optimizer
    and produce the same plan, so there is no speed difference. Use whichever is clearer.
    (Week 10's serverless SQL tools, like Amazon Athena, run the same kind of SQL directly on files.)

    **Hint:** `createOrReplaceTempView`, `spark.sql("SELECT ...")`; two DataFrames are equal
    as row sets when `a.exceptAll(b)` and `b.exceptAll(a)` are both empty.
    """)
    return


@app.cell
def _(answer, mo, spark, stations_df, table, trips_df, zone_summary_df):
    trips_df.createOrReplaceTempView("trips")
    stations_df.createOrReplaceTempView("stations")

    _zone_sql_df = spark.sql("""
        SELECT s.zone,
               COUNT(*)                  AS trips,
               COUNT(DISTINCT t.card_id) AS riders,
               ROUND(SUM(t.fare), 2)     AS revenue,
               ROUND(AVG(t.fare), 2)     AS avg_fare
        FROM trips t
        JOIN stations s ON t.from_station = s.station_id
        GROUP BY s.zone
        ORDER BY revenue DESC, s.zone
    """)
    _diff = _zone_sql_df.exceptAll(zone_summary_df).count() + zone_summary_df.exceptAll(_zone_sql_df).count()

    answer(
        table(_zone_sql_df),
        mo.md(f"""
    **Answer:** rows that differ between the SQL result and Question 9's DataFrame result:
    **{_diff}**, so the two queries are identical.

    **Why it works:** a temp view is just a name for a DataFrame inside this `SparkSession`
    (no data is copied). `spark.sql` returns a DataFrame, so you can mix freely:
    SQL for the query, DataFrame methods for what follows. `exceptAll` is the multiset
    "minus" (`EXCEPT ALL` in SQL).
    """),
    )
    return


@app.cell
def _(mo, sql_answer):
    sql_answer(
        mo.md("""
    The DataFrame API version of this SQL query **is Question 9** (`zone_summary_df`), and the
    `rows_differ` check above compares the two. Line by line:

    | Spark SQL | DataFrame API |
    | :--- | :--- |
    | `FROM trips t JOIN stations s ON t.from_station = s.station_id` | `trips_df.join(stations_df, trips_df.from_station == stations_df.station_id, "inner")` |
    | `GROUP BY s.zone` | `.groupBy("zone")` |
    | `COUNT(*) AS trips`, `COUNT(DISTINCT t.card_id) AS riders` | `.agg(F.count("*").alias("trips"), F.countDistinct("card_id").alias("riders"), ...)` |
    | `ROUND(SUM(t.fare), 2) AS revenue`, `ROUND(AVG(t.fare), 2) AS avg_fare` | `F.round(F.sum("fare"), 2).alias("revenue")`, `F.round(F.avg("fare"), 2).alias("avg_fare")` |
    | `ORDER BY revenue DESC, s.zone` | `.orderBy(F.desc("revenue"), "zone")` |
    """)
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 2.5 Under the hood: Catalyst plans and broadcast joins

    Catalyst turns your query into: **parsed** plan → **analyzed** plan (names and types
    checked) → **optimized logical** plan (rules like **predicate pushdown**: filter as
    early as possible; **column pruning**: read only the needed columns) → **physical**
    plan (for example, which join strategy to use) → generated code (Tungsten).

    **The cell below** filters trips to the AM peak, joins the small `stations_df` with a
    **broadcast hint**, and prints the physical plan with `explain()`. Look for
    `BroadcastHashJoin` (no shuffle of the big side) and for the `Filter` that runs
    **before** the join. Here we wrote the filter first ourselves, but Catalyst would move it
    there anyway (predicate pushdown).
    """)
    return


@app.cell
def _(F, contextlib, io, mo, stations_df, trips_period_df):
    am_peak_df = (
        trips_period_df
        .filter(F.col("period") == "AM peak")
        .join(F.broadcast(stations_df), trips_period_df.from_station == stations_df.station_id)
        .groupBy("name")
        .agg(F.count("*").alias("am_trips"))
    )
    _buf = io.StringIO()
    with contextlib.redirect_stdout(_buf):  # explain() prints; we capture it to show it here
        am_peak_df.explain()
    _plan = _buf.getvalue()

    mo.md(
        f"Plan uses `BroadcastHashJoin`: **{'BroadcastHashJoin' in _plan}** · "
        f"has an `Exchange` (shuffle) for the `groupBy`: **{'Exchange' in _plan}**\n\n"
        f"```text\n{_plan}\n```"
    )
    return (am_peak_df,)


@app.cell
def _(am_peak_df, contextlib, io, mo, rows_differ, spark, sql_answer, stations_df, trips_period_df):
    trips_period_df.createOrReplaceTempView("trips_period")
    stations_df.createOrReplaceTempView("stations")

    _am_sql = """
    SELECT /*+ BROADCAST(s) */
           s.name, COUNT(*) AS am_trips
    FROM trips_period t
    JOIN stations s ON t.from_station = s.station_id
    WHERE t.period = 'AM peak'
    GROUP BY s.name
    """
    _am_sql_df = spark.sql(_am_sql)
    _buf = io.StringIO()
    with contextlib.redirect_stdout(_buf):
        _am_sql_df.explain()
    _plan = _buf.getvalue()

    sql_answer(
        mo.md(
            f"**Spark SQL:** the broadcast request is a **hint** comment, `/*+ BROADCAST(s) */`.\n\n"
            f"```sql{_am_sql}```\n\n"
            f"Plan uses `BroadcastHashJoin`: **{'BroadcastHashJoin' in _plan}** · "
            f"has an `Exchange` for the `GROUP BY`: **{'Exchange' in _plan}** · "
            f"rows that differ from the DataFrame result: **{rows_differ(_am_sql_df, am_peak_df)}**\n\n"
            f"```text\n{_plan}\n```"
        )
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Block 3 (01:02 – 01:25): Graphs with GraphFrames

    ### 3.1 A graph is two DataFrames

    * **Vertices**: a DataFrame with a column named **`id`** (plus any attributes).
    * **Edges**: a DataFrame with **`src`** and **`dst`** (plus any attributes).
    * `GraphFrame(vertices, edges)` puts them together. Edges are **directed**: `a → b` is
      not `b → a`.

    Main operations: `inDegrees` / `outDegrees` / `degrees`; `find("(a)-[e]->(b)")` (**motif
    finding**); `bfs(from, to)`; `shortestPaths(landmarks)`; `connectedComponents()`;
    `pageRank(...)`. Their results are ordinary DataFrames, so everything from Block 2 still applies.

    **The cell below** builds the **Riverton rail network**. The vertices are the stations from
    `stations_df` (renamed `station_id` → `id`). The edges are track segments with a `line` and
    a travel time; most lines run both ways, but the **Airport Express** runs
    **one way only**, Central → Airport. The little **Mill Shuttle** (Old Mill ↔ Hilltop)
    is not connected to anything else.
    """)
    return


@app.cell
def _(F, GraphFrame, mo, spark, stations_df, table):
    _segments = [
        # (a, b, line, minutes): added in BOTH directions below
        ("S1", "S2", "Red", 4), ("S2", "S3", "Red", 6),
        ("S1", "S4", "Blue", 5), ("S4", "S6", "Blue", 7),
        ("S2", "S4", "Green", 3), ("S3", "S7", "Harbor", 8),
        ("S7", "S5", "Harbor", 9), ("S8", "S9", "Mill Shuttle", 6),
    ]
    _two_way = [(a, b, ln, m) for a, b, ln, m in _segments] + [(b, a, ln, m) for a, b, ln, m in _segments]
    _one_way = [("S1", "S5", "Airport Express", 12)]  # Central -> Airport only

    vertices_df = stations_df.withColumnRenamed("station_id", "id")
    edges_df = spark.createDataFrame(_two_way + _one_way, "src STRING, dst STRING, line STRING, minutes INT")
    g = GraphFrame(vertices_df, edges_df)

    mo.vstack([
        mo.md(f"**{g.vertices.count()}** vertices (stations) and **{g.edges.count()}** directed edges. "
              "The edges of the Airport Express and of the Red line:"),
        table(g.edges.filter(F.col("line").isin("Airport Express", "Red")).orderBy("line", "src", "dst")),
    ])
    return (g,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 13 — degrees: which station is the hub?

    **Task:** compute each station's **in-degree** (edges arriving), **out-degree** (edges
    leaving) and total **degree**. Which station is the busiest hub? Then show that
    `inDegrees` is nothing more than a `groupBy` on the edges.

    **Why it matters:** many graph questions are plain DataFrame questions on the edges table.
    Degrees are the simplest measure of "how connected" a vertex is.

    **Hint:** `g.inDegrees`, `g.outDegrees`, `g.degrees` are properties (no parentheses).
    Join them on `id`. A vertex with no edge in one direction does **not** appear in that
    table, so use a left join plus `fillna(0)`.
    """)
    return


@app.cell
def _(F, answer, g, mo, table):
    degrees_df = (
        g.vertices.select("id", "name")
        .join(g.inDegrees, "id", "left")
        .join(g.outDegrees, "id", "left")
        .join(g.degrees, "id", "left")
        .fillna(0, subset=["inDegree", "outDegree", "degree"])
        .orderBy(F.desc("degree"), "id")
    )
    _deg_rows = degrees_df.collect()
    _top_degree = _deg_rows[0]["degree"] if _deg_rows else 0
    _hubs = [r["name"] for r in _deg_rows if r["degree"] == _top_degree]
    _unbalanced = [r for r in _deg_rows if r["inDegree"] != r["outDegree"]]
    _unbalanced_txt = "; ".join(
        f"**{r['name']}**: {r['inDegree']} in, {r['outDegree']} out" for r in _unbalanced
    )

    # inDegrees "by hand": count edges per destination
    _by_hand = g.edges.groupBy(F.col("dst").alias("id")).agg(F.count("*").alias("inDegree"))
    _same = _by_hand.exceptAll(g.inDegrees).count() + g.inDegrees.exceptAll(_by_hand).count() == 0

    answer(
        table(degrees_df),
        mo.md(f"""
    **Answer:** the busiest hub(s), with degree **{_top_degree}**: **{", ".join(_hubs)}**.

    Stations where in-degree ≠ out-degree: {_unbalanced_txt}. On a two-way line every edge
    has a partner in the other direction, so in = out; the difference comes from the
    one-way Airport Express (Central → Airport).

    `g.inDegrees` equals `edges.groupBy("dst").count()`: **{_same}**.

    **Why it works:** in-degree = number of edges whose `dst` is the vertex; out-degree = number
    with that `src`; degree = in + out. GraphFrames computes them with exactly the `groupBy`
    shown in the code. A vertex with no edges at all would be missing from all three tables,
    which is why we start from `g.vertices` and left-join.
    """),
    )
    return (degrees_df,)


@app.cell
def _(degrees_df, g, mo, rows_differ, spark, sql_answer, table):
    g.vertices.createOrReplaceTempView("vertices")
    g.edges.createOrReplaceTempView("edges")

    _deg_sql = """
    WITH ins  AS (SELECT dst AS id, COUNT(*) AS inDegree  FROM edges GROUP BY dst),
         outs AS (SELECT src AS id, COUNT(*) AS outDegree FROM edges GROUP BY src)
    SELECT v.id, v.name,
           COALESCE(i.inDegree, 0)                           AS inDegree,
           COALESCE(o.outDegree, 0)                          AS outDegree,
           COALESCE(i.inDegree, 0) + COALESCE(o.outDegree, 0) AS degree
    FROM vertices v
    LEFT JOIN ins  i ON v.id = i.id
    LEFT JOIN outs o ON v.id = o.id
    ORDER BY degree DESC, v.id
    """
    _deg_sql_df = spark.sql(_deg_sql)

    sql_answer(
        mo.md(f"""
    **Spark SQL:** a graph is two tables, so register `g.vertices` and `g.edges` as views;
    degrees are then two `GROUP BY`s and two `LEFT JOIN`s:

    ```sql{_deg_sql}```
    """),
        table(_deg_sql_df),
        mo.md(f"""
    Rows that differ from the GraphFrames result: **{rows_differ(_deg_sql_df, degrees_df)}**.
    `fillna(0)` ↔ `COALESCE(x, 0)`.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 14 — motif finding: one-way segments and two-stop rides

    **Task:** (a) find every **one-way** segment: an edge `a → b` with **no** edge `b → a`.
    (b) How many **two-stop rides** `a → b → c` (with `c ≠ a`) can be made on the network?

    **Why it matters:** `find()` lets you search for a *pattern* of edges, like a regular
    expression for graphs. The result is a DataFrame with one struct column per name in the
    pattern (`a`, `e`, `b`, ...).

    **Hint:** (a) `g.find("(a)-[e]->(b); !(b)-[]->(a)")`, where `!` means "no such edge";
    (b) `g.find("(a)-[e1]->(b); (b)-[e2]->(c)")`, then `filter("a.id != c.id")`.
    """)
    return


@app.cell
def _(answer, g, mo, table):
    one_way_df = (
        g.find("(a)-[e]->(b); !(b)-[]->(a)")
        .selectExpr("a.name AS from_station", "b.name AS to_station", "e.line AS line", "e.minutes AS minutes")
        .orderBy("from_station", "to_station")
    )
    two_stop_df = (
        g.find("(a)-[e1]->(b); (b)-[e2]->(c)")
        .filter("a.id != c.id")
        .selectExpr("a.name AS start", "b.name AS via", "c.name AS finish",
                    "e1.minutes + e2.minutes AS minutes")
    )
    _n_two_stop = two_stop_df.count()

    answer(
        mo.md("**(a) One-way segments:**"),
        table(one_way_df),
        mo.md(f"**(b)** There are **{_n_two_stop}** two-stop rides. The 5 fastest:"),
        table(two_stop_df.orderBy("minutes", "start", "via", "finish").limit(5)),
        mo.md("""
    **Why it works:** a motif is a list of edge patterns separated by `;`. Names that appear
    in several patterns (like `b`) must be the **same vertex**, which is how `a → b → c`
    chains. `!(b)-[]->(a)` is a **negated** pattern: keep the match only if that edge does not
    exist. The result columns `a`, `b`, `e` are structs, so you reach the fields with
    `a.name`, `e.minutes`, and `filter` / `orderBy` work as on any DataFrame.
    """),
    )
    return one_way_df, two_stop_df


@app.cell
def _(g, mo, one_way_df, rows_differ, spark, sql_answer, table, two_stop_df):
    g.vertices.createOrReplaceTempView("vertices")
    g.edges.createOrReplaceTempView("edges")

    _sql_one_way = """
    SELECT a.name AS from_station, b.name AS to_station, e.line, e.minutes
    FROM edges e
    JOIN vertices a ON a.id = e.src
    JOIN vertices b ON b.id = e.dst
    WHERE NOT EXISTS (SELECT 1 FROM edges r WHERE r.src = e.dst AND r.dst = e.src)
    ORDER BY from_station, to_station
    """
    _sql_two_stop = """
    SELECT a.name AS start, b.name AS via, c.name AS finish,
           e1.minutes + e2.minutes AS minutes
    FROM edges e1
    JOIN edges e2   ON e2.src = e1.dst    -- (a)-[e1]->(b); (b)-[e2]->(c)
    JOIN vertices a ON a.id = e1.src
    JOIN vertices b ON b.id = e1.dst
    JOIN vertices c ON c.id = e2.dst
    WHERE e1.src <> e2.dst                -- a.id != c.id
    """
    _one_way_sql_df = spark.sql(_sql_one_way)
    _two_stop_sql_df = spark.sql(_sql_two_stop)
    _diff = rows_differ(_one_way_sql_df, one_way_df) + rows_differ(_two_stop_sql_df, two_stop_df)

    sql_answer(
        mo.md(f"""
    **Spark SQL:** a motif is a **self-join** of the edges table, and a negated pattern
    `!(b)-[]->(a)` is a `NOT EXISTS`.

    **(a)**

    ```sql{_sql_one_way}```
    """),
        table(_one_way_sql_df),
        mo.md(f"""
    **(b)**

    ```sql{_sql_two_stop}```

    → **{_two_stop_sql_df.count()}** two-stop rides (GraphFrames: {two_stop_df.count()}).
    Rows that differ from the GraphFrames results in (a) + (b): **{_diff}**.

    Each `(x)-[e]->(y)` in the pattern is one copy of `edges`; a name used twice, like `b`, is a
    join condition (`e2.src = e1.dst`); reading `a.name` is a join to `vertices`.
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 15 — BFS and shortest paths: direction matters

    **Task:** (a) with **BFS**, find the route with the fewest stops from **Central** to
    **Airport**, and from **Airport** back to **Central**. Why are they different?
    (b) With `shortestPaths`, how many hops does every station need to reach **Central** and **Airport**?

    **Why it matters:** breadth-first search finds paths with the **fewest edges** (not the
    fewest minutes). On a **directed** graph, the trip there and the trip back can differ.

    **Hint:** `g.bfs(fromExpr="name = 'Central'", toExpr="name = 'Airport'")` returns columns
    `from, e0, v1, e1, ..., to`. `g.shortestPaths(landmarks=["S1", "S5"])` adds a `distances`
    map column (landmark id → hops); `F.col("distances").getItem("S1")` reads one entry.
    """)
    return


@app.cell
def _(F, answer, g, mo, table):
    def bfs_route(graph, start_name, end_name):
        """Return 'A → B → C' for the first BFS path, or a message if none exists."""
        _paths = graph.bfs(fromExpr=f"name = '{start_name}'", toExpr=f"name = '{end_name}'")
        _rows = _paths.collect()
        if not _rows:
            return f"no route from {start_name} to {end_name}", 0
        _first = _rows[0]
        # columns come in path order: from, e0, v1, e1, ..., to (keep only the vertices)
        _stops = [_first[c]["name"] for c in _paths.columns if c in ("from", "to") or c.startswith("v")]
        return " → ".join(_stops), len(_stops) - 1


    _there, _there_hops = bfs_route(g, "Central", "Airport")
    _back, _back_hops = bfs_route(g, "Airport", "Central")

    hops_df = (
        g.shortestPaths(landmarks=["S1", "S5"])
        .select("id", "name",
                F.col("distances").getItem("S1").alias("hops_to_Central"),
                F.col("distances").getItem("S5").alias("hops_to_Airport"))
        .orderBy("id")
    )

    answer(
        mo.md(f"""
    **(a)** Central → Airport: **{_there}** ({_there_hops} hop).
    Airport → Central: **{_back}** ({_back_hops} hops).
    """),
        mo.md("**(b)** `shortestPaths` (hops **to** each landmark; `NaN`/empty = cannot get there):"),
        table(hops_df),
        mo.md("""
    **Why it works:** BFS explores the graph level by level (all stations 1 edge away, then
    2, ...) and stops at the first level that reaches the target, so it finds a path with the
    fewest edges. The Airport Express only runs Central → Airport, so the way back must go around
    by Riverside and Harbor. `shortestPaths` reports, for every vertex, the number of hops
    **to** each landmark following edge direction. Old Mill and Hilltop have no value: they
    cannot reach either landmark. Both algorithms count **edges, not minutes**; for travel
    time you would need a weighted algorithm.
    """),
    )
    return bfs_route, hops_df


@app.cell
def _(bfs_route, g, hops_df, mo, rows_differ, spark, sql_answer, table):
    g.vertices.createOrReplaceTempView("vertices")
    g.edges.createOrReplaceTempView("edges")
    spark.sql("""
        SELECT a.name AS from_name, b.name AS to_name
        FROM edges e JOIN vertices a ON a.id = e.src JOIN vertices b ON b.id = e.dst
    """).createOrReplaceTempView("named_edges")


    def sql_route(start_name, end_name):
        """Fewest-hop route with a recursive SQL query: walk every path that never repeats a station."""
        _rows = spark.sql(f"""
            WITH RECURSIVE paths(station, hops, path) AS (
                SELECT '{start_name}', 0, array('{start_name}')                -- anchor: the start
                UNION ALL
                SELECT e.to_name, p.hops + 1, concat(p.path, array(e.to_name)) -- one more edge
                FROM paths p JOIN named_edges e ON e.from_name = p.station
                WHERE NOT array_contains(p.path, e.to_name)                    -- no loops
            )
            SELECT hops, array_join(path, ' → ') AS route
            FROM paths
            WHERE station = '{end_name}'
            ORDER BY hops, route
            LIMIT 1
        """).collect()
        if not _rows:
            return f"no route from {start_name} to {end_name}", 0
        return _rows[0]["route"], _rows[0]["hops"]


    _there_sql = sql_route("Central", "Airport")
    _back_sql = sql_route("Airport", "Central")
    _same_routes = _there_sql == bfs_route(g, "Central", "Airport") and _back_sql == bfs_route(g, "Airport", "Central")

    _hops_sql = """
    WITH RECURSIVE back(station, landmark, hops, path) AS (
        SELECT id, id, 0, array(id)                         -- anchor: each landmark, 0 hops
        FROM vertices WHERE id IN ('S1', 'S5')
        UNION ALL
        SELECT e.src, b.landmark, b.hops + 1, concat(b.path, array(e.src))
        FROM back b JOIN edges e ON e.dst = b.station       -- walk edges BACKWARD
        WHERE NOT array_contains(b.path, e.src)
    )
    SELECT v.id, v.name,
           MIN(CASE WHEN b.landmark = 'S1' THEN b.hops END) AS hops_to_Central,
           MIN(CASE WHEN b.landmark = 'S5' THEN b.hops END) AS hops_to_Airport
    FROM vertices v
    LEFT JOIN back b ON b.station = v.id
    GROUP BY v.id, v.name
    ORDER BY v.id
    """
    _hops_sql_df = spark.sql(_hops_sql)

    sql_answer(
        mo.md(f"""
    **Spark SQL (recursive queries, Spark 4.1+):** BFS and shortest paths are *iterative*
    algorithms, and SQL's iteration tool is `WITH RECURSIVE`: an **anchor** query (where we
    start) `UNION ALL` a **recursive** query (one more edge), repeated until no new rows appear.

    **(a)** `sql_route(start, end)` (code in this cell) keeps the path as an array, never
    revisits a station, and returns the path with the fewest hops:
    Central → Airport: **{_there_sql[0]}** ({_there_sql[1]} hop) ·
    Airport → Central: **{_back_sql[0]}** ({_back_sql[1]} hops).
    Same routes as GraphFrames `bfs`: **{_same_routes}**.

    **(b)** Hops **to** each landmark = walk the edges **backward** from the landmark:

    ```sql{_hops_sql}```
    """),
        table(_hops_sql_df),
        mo.md(f"""
    Rows that differ from `shortestPaths`: **{rows_differ(_hops_sql_df, hops_df)}**.

    **Trade-off:** this SQL lists **every** loop-free path and keeps the shortest, so its work
    grows very fast with graph size; GraphFrames' BFS and `shortestPaths` stop expanding a
    station once it is reached. Fine for 9 stations, not for a real network.
    """),
    )
    return (sql_route,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### ❓ Question 16 — connected components and PageRank

    **Task:** (a) how many separate pieces does the network have, and which stations are in
    each? (b) Rank the stations by **PageRank**. Is the PageRank leader the same as the degree
    hub from Question 13?

    **Why it matters:** **connected components** find parts of a graph that cannot reach
    each other (here: a rail line nobody can transfer to). **PageRank** scores a vertex as
    important when important vertices point to it, the idea behind Google's original search
    ranking.

    **Hint:** `g.connectedComponents()` adds a `component` column (needs the checkpoint
    directory we set at the start). `g.pageRank(resetProbability=0.15, maxIter=10)` returns
    a new graph whose `vertices` have a `pagerank` column.
    """)
    return


@app.cell
def _(F, answer, g, mo, table):
    _cc = g.connectedComponents()
    components_df = (
        _cc.groupBy("component")
        .agg(F.sort_array(F.collect_list("name")).alias("stations"), F.count("*").alias("size"))
        .orderBy(F.desc("size"))
        .select("size", "stations")
    )
    _n_pieces = components_df.count()

    pagerank_vertices_df = g.pageRank(resetProbability=0.15, maxIter=10).vertices
    pagerank_df = (
        pagerank_vertices_df
        .select("id", "name", F.round("pagerank", 3).alias("pagerank"))
        .orderBy(F.desc("pagerank"), "id")
    )
    _leader = pagerank_df.collect()
    _leader = _leader[0] if _leader else None

    # where does each station send its score? (its outgoing edges)
    _out_of = {
        r["src"]: r["targets"]
        for r in g.edges.groupBy("src").agg(F.sort_array(F.collect_list("dst")).alias("targets")).collect()
    }
    _names = {r["id"]: r["name"] for r in g.vertices.collect()}
    pagerank_feeders = [_names[s] for s, t in _out_of.items() if t == [_leader["id"]]]

    answer(
        mo.md(f"**(a)** The network has **{_n_pieces}** connected components:"),
        table(components_df),
        mo.md("**(b)** PageRank (10 iterations, reset probability 0.15):"),
        table(pagerank_df),
        mo.md(f"""
    **Answer:** the PageRank leader is **{_leader['name']}** (score {_leader['pagerank']}).
    Stations whose **only** outgoing edge goes to {_leader['name']}: **{pagerank_feeders}**, so they
    pass their **whole** score to it at every iteration. The degree hub(s) from Question 13
    split their score over several edges instead.

    **Why it works:** `connectedComponents` ignores edge direction and gives every vertex
    the id of its piece; the Mill Shuttle forms its own piece, so riders at Old Mill and
    Hilltop cannot transfer anywhere (a planning problem the graph shows at once). PageRank
    repeatedly passes each station's score along its outgoing edges (plus a 15% "random jump"),
    so a station scores high when many well-connected stations lead into it. Degree only counts
    edges; PageRank also weighs **who** the edges come from. Compare the two lists to see
    where they agree and where they differ.
    """),
    )
    return components_df, pagerank_df, pagerank_feeders, pagerank_vertices_df


@app.cell
def _(
    components_df,
    g,
    mo,
    pagerank_df,
    pagerank_feeders,
    pagerank_vertices_df,
    rows_differ,
    spark,
    sql_answer,
    table,
):
    g.vertices.createOrReplaceTempView("vertices")
    g.edges.createOrReplaceTempView("edges")
    pagerank_vertices_df.createOrReplaceTempView("pagerank_vertices")

    # (a) connected components: who can reach whom, IGNORING edge direction;
    #     a component is labeled by the smallest station id it contains
    _cc_sql = """
    WITH RECURSIVE reach(start, station, path) AS (
        SELECT id, id, array(id) FROM vertices                -- anchor: every station reaches itself
        UNION ALL
        SELECT r.start, u.b, concat(r.path, array(u.b))
        FROM reach r
        JOIN (SELECT src AS a, dst AS b FROM edges
              UNION SELECT dst, src FROM edges) u              -- both directions
          ON u.a = r.station
        WHERE NOT array_contains(r.path, u.b)
    ),
    labels AS (SELECT start AS id, MIN(station) AS component FROM reach GROUP BY start)
    SELECT COUNT(*) AS size, sort_array(collect_list(v.name)) AS stations
    FROM labels l JOIN vertices v ON v.id = l.id
    GROUP BY l.component
    ORDER BY size DESC
    """
    _cc_sql_df = spark.sql(_cc_sql)

    # (b) PageRank itself stays in GraphFrames; the ranking and the "feeders" are plain SQL
    _rank_sql = """
    SELECT id, name, ROUND(pagerank, 3) AS pagerank
    FROM pagerank_vertices
    ORDER BY pagerank DESC, id
    """
    _rank_sql_df = spark.sql(_rank_sql)
    _leader_rows = _rank_sql_df.limit(1).collect()
    _leader_id = _leader_rows[0]["id"] if _leader_rows else None
    _feeders_sql = f"""
    SELECT v.name
    FROM edges e JOIN vertices v ON v.id = e.src
    GROUP BY e.src, v.name
    HAVING COUNT(*) = 1 AND MAX(e.dst) = '{_leader_id}'   -- one outgoing edge, to the leader
    ORDER BY v.name
    """
    _feeders_sql_list = [r["name"] for r in spark.sql(_feeders_sql).collect()]

    sql_answer(
        mo.md(f"""
    **(a) Spark SQL (recursive):** connected components ignore direction, so we add every edge
    in both directions, find everything each station can reach, and label each station
    with the smallest id it reaches (GraphFrames uses other label numbers, so we compare the
    pieces, not the labels):

    ```sql{_cc_sql}```
    """),
        table(_cc_sql_df),
        mo.md(f"""
    Rows that differ from `connectedComponents()`: **{rows_differ(_cc_sql_df, components_df)}**.

    **(b)** PageRank has **no plain SQL version**: each iteration sums the scores arriving at
    every station (a `GROUP BY`), and Spark does not allow aggregates in the recursive part of
    `WITH RECURSIVE` (error `INVALID_RECURSIVE_REFERENCE`). So we use the GraphFrames result as
    a view and do the rest in SQL:

    ```sql{_rank_sql}```

    Rows that differ from the DataFrame ranking: **{rows_differ(_rank_sql_df, pagerank_df)}**.

    ```sql{_feeders_sql}```

    → feeders **{_feeders_sql_list}** (DataFrame/Python version: {sorted(pagerank_feeders)}).
    """),
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ---
    ## Block 4 (01:25 – 01:30): Interactive route finder and checklist

    Pick two stations: the cell below runs **BFS on the Spark graph** live (with the
    `bfs_route` function from Question 15) and the recursive **Spark SQL** version
    (`sql_route`). Try Airport → Central, Central → Hilltop, and Hilltop → Old Mill.
    When two routes have the same number of hops, the two may pick different ones.
    """)
    return


@app.cell
def _(mo):
    _names = ["Central", "Market", "Harbor", "University", "Airport", "Stadium", "Riverside", "Old Mill", "Hilltop"]
    start_pick = mo.ui.dropdown(options=_names, value="Airport", label="From")
    end_pick = mo.ui.dropdown(options=_names, value="Central", label="To")
    mo.hstack([start_pick, end_pick], justify="start", gap=2)
    return end_pick, start_pick


@app.cell
def _(bfs_route, end_pick, g, mo, sql_route, start_pick):
    if start_pick.value == end_pick.value:
        _msg = "Pick two different stations."
    else:
        _route, _hops = bfs_route(g, start_pick.value, end_pick.value)
        _sql_r, _sql_hops = sql_route(start_pick.value, end_pick.value)
        _msg = (
            f"GraphFrames `bfs`: **{_route}**" + (f" · {_hops} hop(s)" if _hops else "")
            + f"\n\nSpark SQL `WITH RECURSIVE`: **{_sql_r}**" + (f" · {_sql_hops} hop(s)" if _sql_hops else "")
            + ("" if _hops == _sql_hops else "\n\n⚠️ different hop counts")
        )
    mo.callout(mo.md(_msg), kind="info")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### One question, three APIs

    | Question | RDD | DataFrame / SQL | GraphFrames |
    | :--- | :--- | :--- | :--- |
    | totals per key | `map` → `reduceByKey` | `groupBy().agg(F.sum)` / `GROUP BY` | `groupBy` on `edges` |
    | average per key | `aggregateByKey((0,0), ...)` → `mapValues` | `F.avg` | — |
    | one row → many | `flatMap` | `F.explode` | — |
    | who is missing? | `leftOuterJoin` + `None` filter | `left_anti` join | left join of `degrees` + `fillna` |
    | rank inside a group | `groupByKey` + sort in Python | `Window` + `row_number` | — |
    | "how connected?" | — | `groupBy("dst").count()` | `inDegrees`, `degrees`, `pageRank` |
    | "can I get there?" | — | — | `bfs`, `shortestPaths`, `connectedComponents` |

    ### Final exam checklist

    - [ ] **Lazy evaluation:** which calls are transformations, which are actions, and when the job really runs.
    - [ ] **Narrow vs. wide:** which operations shuffle and start a new stage; `repartition` vs. `coalesce`; when to `cache()`.
    - [ ] **RDDs:** `map` vs. `flatMap`; `filter`; `reduceByKey` vs. `groupByKey`; `aggregateByKey` / `combineByKey` for averages; `join` vs. `leftOuterJoin`; `takeOrdered`.
    - [ ] **DataFrames:** schemas (`StructType`, DDL strings); `spark.read`; `try_cast` in ANSI mode; `withColumn` + `when`; `groupBy().agg()`; every join type incl. `left_semi` / `left_anti`; windows (`row_number`, `lag`, running sums); always `orderBy` with a tie-breaker.
    - [ ] **Spark SQL:** temp views, `spark.sql`, same Catalyst plan as the DataFrame API; reading `explain()` (`Filter`, `Exchange`, `BroadcastHashJoin`).
    - [ ] **GraphFrames:** vertices need `id`, edges need `src`/`dst`; graphs are directed; `inDegrees`/`outDegrees`/`degrees`; motifs with `find` (incl. `!` negation); `bfs`, `shortestPaths`, `connectedComponents`, `pageRank`; results are DataFrames.

    **Good luck on the final!**
    """)
    return


if __name__ == "__main__":
    app.run()
