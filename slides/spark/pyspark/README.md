# PySpark Tutorials 

**PySpark** is the Python application programming 
interface (API) for **Apache Spark**, a powerful 
open-source engine designed for large-scale,
distributed data processing.

The following are list of examples, slides, 
and notes for learning PySpark.

## 1. Getting Started

* [Checking Your PySpark Installation](../installation/README.md)
* [`jupyter/`](jupyter) — running PySpark from Jupyter notebooks
* [`marimo/`](marimo) — running PySpark from marimo reactive notebooks
* [`introduction_to_pyspark/`](./introduction_to_pyspark) — intro slides: Spark basics, PySpark shell, data abstractions

## 2. Flagship Worked Example

* [`people_you_may_know/`](people_you_may_know) — **People You May Know**: a fully worked mutual-friend recommendation algorithm, with a dependency-free pure-Python version and a standalone PySpark RDD version side by side, both runnable, both cross-checked against each other and against the companion [MapReduce derivation](../../mapreduce/mapreduce_examples/MapReduce_People_You_May_Know.md)

## 3. Core Concepts: RDDs

* [`rdd_slides/`](rdd_slides) — creating RDDs, `map`, `filter`, `flatMap`
* [`rdd_reducers_by_key/`](rdd_reducers_by_key) — `groupByKey`, `reduceByKey`, `aggregateByKey`, `combineByKey` (plus DataFrame versions of the sum/count/average and max/average-salary examples, and [`real_life_examples/`](rdd_reducers_by_key/real_life_examples): one real-life case per reducer, plus `sortByKey`)
* [`rdd_class_demos/`](rdd_class_demos) — RDD example scripts and notebooks
* [`rdd_join_operation/`](rdd_join_operation) — join examples in RDD and MapReduce
* [`rdd_practice_questions/`](rdd_practice_questions) — numbered sets of practice questions with answers, solved interactively in `bin/pyspark` (Set 01: `map`, `mapValues`, `filter`, `distinct`, `reduceByKey`; Set 02: `flatMap`, `groupByKey`, `sortByKey`; Set 03: `mapPartitions`; Set 04: reducers incl. `combineByKey`; Set 05: joins and `cogroup`; Set 06: `aggregateByKey`; Set 07: `union`, `intersection`, `subtract`; Set 08: `partitionBy`, `repartition`, `coalesce`, `cache`; Set 09: broadcast variables and accumulators; Set 10: mixed review)
* [`rdd_transformations_review/`](rdd_transformations_review) — **exam review**: the most important RDD transformations (mappers, filters, reducers, joins), each with a small scenario and a worked example, plus a cheat sheet, exam traps, and self-test questions
* [`mapreduce-pyspark-tutorial/`](mapreduce-pyspark-tutorial) — Tutorial 1: MapReduce thinking with PySpark RDDs, slides + companion notebook
* [`rdd_examples/`](rdd_examples) — growing collection of self-contained, runnable RDD examples:
  [`word_count_classic/`](rdd_examples/word_count_classic) (classic word count),
  [`word_count_demo/`](rdd_examples/word_count_demo) (word count demo with a sample run log), and
  [`distinct_visitor_per_day/`](rdd_examples/distinct_visitor_per_day) (exact distinct visitors per day, with a companion DataFrame solution below)

## 4. DataFrames

* [`dataframes_notebooks/`](dataframes_notebooks) — **start here if you know RDDs**: eight notebooks, (0–2) warm-ups: create a DataFrame, query it with Spark SQL and with the DataFrame API, (3) basics: creating, inspecting, querying, and cleaning DataFrames, (4) aggregations, (5) joins, each compared with the RDD way, with every query in 1–5 shown both with the DataFrame API and in Spark SQL, (6) Spark + Claude: labeling text with an LLM, Claude-written Spark SQL, AI summaries (API key read from a `.env` file), and (7) advanced: arrays and `explode`, nested JSON, window functions, set operations, dates and strings, writing Parquet, `cache`
* [`dataframes_transformations_review/`](dataframes_transformations_review) — **exam review**: the most important DataFrame transformations (column operations, filters, aggregations, joins), each with a scenario, a worked example and its RDD counterpart, plus a cheat sheet, exam traps, and self-test questions; same data as the RDD review
* [`dataframes_tutorial/`](dataframes_tutorial) — step-by-step DataFrame modules
* [`dataframes_slides/`](dataframes_slides) — intro slides and articles
* [`dataframes_class_demos/`](dataframes_class_demos) — DataFrame example sessions
* [`dataframes_udf/`](dataframes_udf) — user-defined functions
* [`dataframes_practice_questions/`](dataframes_practice_questions) — numbered sets of DataFrame practice questions with answers, solved interactively in `bin/pyspark`, using the same ride-sharing data as the RDD sets (Set 01: creating and inspecting DataFrames; Set 02: working with columns; Set 03: filtering, sorting, nulls, and duplicates; Set 04: grouping and aggregation; Set 05: joins; Set 06: window functions; Set 07: Spark SQL; Set 08: UDFs; Set 09: reading, writing, and performance; Set 10: mixed review)
* [`dataframes_examples/`](dataframes_examples) — growing collection of self-contained, runnable DataFrame examples:
  [`distinct_visitor_per_day/`](dataframes_examples/distinct_visitor_per_day) (exact distinct visitors per day, with a companion RDD solution above)

## 5. Other Topics
* [`graphframes/`](graphframes) — GraphFrames: graph basics, intro decks, a verified Spark 4 tour (`graphframes_tour.py`), and demo sessions
* [`pyspark_and_LLM/`](pyspark_and_LLM) — PySpark & LLM integration
* [`spark-submit-example/`](spark-submit-example) — running jobs with `spark-submit`


## 6. External Resources

* [PySpark Tutorial with Examples](https://github.com/mahmoudparsian/pyspark-tutorial)
* [Spark with Python (PySpark) Tutorial For Beginners](https://sparkbyexamples.com/pyspark-tutorial/)
* [Apache Spark Core Concepts Part 1: Architecture, RDDs, Shuffles, Partitions and Caching](https://medium.com/@cskumara2000/apache-spark-core-concepts-part-1-architecture-rdds-shuffles-partitions-and-caching-da9cccd79b93?sk=e9af3e0b33c3db423d755b9a0df77ba4)
* [Apache Spark Core Concepts Part 1.1: Pair RDDs, reduceByKey and Every RDD Function You’ll Need](https://medium.com/@cskumara2000/apache-spark-core-concepts-part-1-1-pair-rdds-reducebykey-and-every-rdd-function-youll-need-870f70c66790?sk=947cdb1aa8b0ee744f623f94285e410d)
* [Apache Spark Core Concepts Part 2: Reading, Writing, Schemas, Views and Tables](https://medium.com/@cskumara2000/apache-spark-core-concepts-part-2-reading-writing-schemas-views-and-tables-819a73754f98?sk=27c6299369066dffb134d3512e88dea2)
* [Delta Lake, Databricks and PySpark Functions Part 3: The Complete Beginner’s Guide](https://medium.com/@cskumara2000/delta-lake-databricks-and-pyspark-functions-part-3-the-complete-beginners-guide-140b140961cb?sk=4df5c6b30922e0dc2c68f09243d28f37)
* [PySpark Basics Part 4: Load, Select, Filter, Sort and Transform Data](https://medium.com/@cskumara2000/pyspark-basics-part-4-load-select-filter-sort-and-transform-data-700e0b573deb?sk=750acfd4e4ca3a56c6ae4cf0664ba121)
* [PySpark Basics Part 4.1: Getting Data Out, Sampling, Quick Stats, and More String and Math Functions](https://medium.com/@cskumara2000/pyspark-basics-part-4-1-getting-data-out-sampling-quick-stats-and-more-string-and-math-functions-45a769e56e9d?sk=e7a7bcc079698a1c8f692ba65f19819b)
* [PySpark Transformations Part 5: when, cast, Nulls, Duplicates, groupBy, Union, Joins, Pivot and More](https://medium.com/@cskumara2000/pyspark-transformations-part-5-when-cast-nulls-duplicates-groupby-union-joins-pivot-and-47485a37c308?sk=36d45cffc29bb627e45b576963c1d4fb)
* [PySpark Transformations Part 5.1: NULL Helpers, More Aggregations, Subtotals, Set Operations and Unpivot](https://medium.com/@cskumara2000/pyspark-transformations-part-5-1-null-helpers-more-aggregations-set-operations-and-unpivot-ec462c3447c6?sk=b7499e3d90fe78f769f92724e1bd9a01)
