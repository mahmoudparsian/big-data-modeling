# GraphFrames

## Contents of this Folder

| Name | Description |
|---|---|
| [`introduction_to_graphs/`](./introduction_to_graphs/) | Start here: what a graph is (vertices, edges, directed vs. undirected, paths, cycles, DAGs) |
| [`introduction_to_graphframes/`](./introduction_to_graphframes/) | Mahmoud Parsian's GraphFrames decks (`01` intro, `02` API, tutorials and videos) plus third-party reference slides and articles |
| [`graphframes_demo_sessions/`](./graphframes_demo_sessions/) | Runnable tour for Spark 4 (`graphframes_tour.py` + its output) and transcripts of live in-class demo sessions (Spark 2.3 to Spark 4.2) |

## How to Run GraphFrames (Spark 4)

GraphFrames is not part of the Spark download: you need its Python
package **and** its JVM package (checked with Spark 4.3.0 and
GraphFrames 0.12.2):

```bash
pip install graphframes-py==0.12.2 numpy pandas pyarrow typing_extensions
$SPARK_HOME/bin/pyspark --packages io.graphframes:graphframes-spark4_2.13:0.12.2
```

Use `spark-submit` with the same `--packages` option to run a script, for example
[`graphframes_tour.py`](./graphframes_demo_sessions/graphframes_tour.py).
A complete shell session: [`create_a_graph_using_graphframes.txt`](./graphframes_demo_sessions/create_a_graph_using_graphframes.txt).


## High-Level Introduction

* [GraphFrames](https://graphframes.io) is
a distributed graph processing library on top of
Apache Spark.

* GraphFrames is an external package (not part of the Apache Spark download).

* GraphFrames is a package for Apache Spark
which provides DataFrame-based Graphs.

* GraphFrames provides high-level APIs in Scala,
Java, and Python. It aims to provide both the
functionality of GraphX and extended functionality
taking advantage of Spark DataFrames. This extended
functionality includes **motif finding**,
DataFrame-based serialization, and highly expressive
graph queries.


## Introduction to GraphFrames

GraphFrames is an Apache Spark package that
provides DataFrame-based distributed graph
processing with APIs in Python, Scala, and Java.
It represents a graph using two DataFrames—one
for vertices (`id` column plus attributes) and
one for edges (`src` and `dst` columns plus
attributes)—so graph queries and algorithms
benefit from Spark SQL and Catalyst optimizations.


### Key Features & Algorithms:

• **DataFrame Integration**: <br>
Easily load and save graph data with formats
like Parquet, JSON, and CSV, and combine graph
operations with standard DataFrame queries and
MLlib.

• **Pattern Matching**: <br>
Use motif finding to search for structural
patterns and relationships across vertices
and edges.

• **Graph Algorithms**: <br>
Run built-in algorithms including PageRank,
connected components, strongly connected
components, shortest paths, breadth-first
search, triangle counting, and Label Propagation.

• **Custom Vertex-Centric Computation**: <br>
Build custom iterative algorithms using the Pregel
API and message-passing primitives.

• **Successor to GraphX**: <br>
While early versions interfaced with GraphX,
GraphX is deprecated in upstream Apache Spark
(Spark 4.0.x), making GraphFrames the primary
DataFrame-native graph library.


### Quick Example (PySpark)

```python
# Create a Vertex DataFrame with unique ID column "id"
v = spark.createDataFrame([
    ("a", "Alice", 34),
    ("b", "Bob", 36),
    ("c", "Charlie", 30),
], ["id", "name", "age"])

# Create an Edge DataFrame with "src" and "dst" columns
e = spark.createDataFrame([
    ("a", "b", "friend"),
    ("b", "c", "follow"),
    ("c", "b", "follow"),
], ["src", "dst", "relationship"])

# Create a GraphFrame
from graphframes import GraphFrame
g = GraphFrame(v, e)

# Query: Get in-degree of each vertex.
g.inDegrees.orderBy("id").show()
# +---+--------+
# | id|inDegree|
# +---+--------+
# |  b|       2|
# |  c|       1|
# +---+--------+

# Query: Count the number of "follow" connections in the graph.
g.edges.filter("relationship = 'follow'").count()
# 2

# Run PageRank algorithm, and show results.
results = g.pageRank(resetProbability=0.01, maxIter=20)
results.vertices.select("id", "pagerank").orderBy("id").show()
# +---+------------------+
# | id|          pagerank|
# +---+------------------+
# |  a|              0.01|
# |  b|1.0905890109440908|
# |  c|1.8994109890559092|
# +---+------------------+
```

The outputs above come from a run on Spark 4.3.0 + GraphFrames 0.12.2.
Alice (`a`) has no incoming edge, so `inDegrees` leaves her out.

## Resources & Setup

[1. Tutorials & Guides: Follow step-by-step examples on GraphFrames Tutorials for motif finding, Pregel, and external graph integrations.](https://graphframes.io/03-tutorials/01-tutorials.html)

[2. Databricks: See Databricks GraphFrames Documentation for runtime recommendations and sample notebooks.](https://docs.databricks.com/aws/en/integrations/graphframes/)

[3. Source & Releases: Check the GraphFrames GitHub Repository for package coordinates matching your Spark and Scala versions.](https://github.com/graphframes/graphframes)
