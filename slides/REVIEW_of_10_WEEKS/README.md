# Review of the 10 Weeks

Marimo notebooks for the end-of-term review lecture (90 minutes each).

| File | Description | Open online |
| :--- | :--- | :--- |
| [`big_data_review_02.py`](./big_data_review_02.py) | **Final review: RDDs, DataFrames and GraphFrames.** One story (a city transit system) through the Spark part of the course, with 16 questions; each question has an explanation, a hint, and a folded "Show the answer" box with the solution and why it works. Covers RDD transformations and actions, reducers by key, joins, narrow vs. wide; DataFrames, ANSI casts, aggregations, join types, window functions, Spark SQL, Catalyst plans; GraphFrames degrees, motifs, BFS, shortest paths, connected components, PageRank. Every solution is shown in both the DataFrame API and Spark SQL (graph algorithms with `WITH RECURSIVE`; PageRank stays in GraphFrames), and the two are checked to return the same rows. No MapReduce. | [![Open in molab](https://marimo.io/molab-shield.svg)](https://molab.marimo.io/github/mahmoudparsian/big-data-modeling/blob/master/slides/REVIEW_of_10_WEEKS/big_data_review_02.py) |
| [`big_data_review_01.py`](./big_data_review_01.py) | Capstone review: from the MapReduce paradigm to PySpark RDDs and DataFrames (architecture, Catalyst, tuning, an interactive explorer). Every DataFrame query has a Spark SQL version and the SQL query a DataFrame version, checked to return the same rows. | [![Open in molab](https://marimo.io/molab-shield.svg)](https://molab.marimo.io/github/mahmoudparsian/big-data-modeling/blob/master/slides/REVIEW_of_10_WEEKS/big_data_review_01.py) |

**Run locally:** 

```sh
marimo edit big_data_review_01.py

marimo edit big_data_review_02.py
```

* These notebooks needs `pyspark`, `graphframes-py==0.12.2`, `pandas`, and `marimo`
* Spark downloads the GraphFrames Java library the first time. 
* Checked with Spark 4.3.0 and GraphFrames 0.12.2.
