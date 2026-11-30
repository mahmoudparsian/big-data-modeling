# GraphFrames

## Contents of this Folder

| Name | Description |
|---|---|
| [`introduction_to_graphframes/`](./introduction_to_graphframes/) | Mahmoud Parsian's own intro decks (graphs, GraphFrames, API/tutorials pointers) plus a large set of third-party reference slides/articles |
| [`graphframes_demo_sessions/`](./graphframes_demo_sessions/) | Transcripts from live in-class GraphFrames demo sessions (2018–2021) |
| [`external_resources`](./external_resources) | Third-party and External Resources on GraphFrames |


## High-Level Introduction

* [GraphFrames](https://graphframes.io) is 
a distributed graph processing on top of 
Apache Spark.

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
from graphframes import GraphFrame

vertices = spark.createDataFrame(
    [("a", "Alice", 34), 
     ("b", "Bob", 36), 
     ("c", "Charlie", 30)],
    ["id", "name", "age"],
)

edges = spark.createDataFrame(
    [("a", "b", "friend"), 
     ("b", "c", "follow")],
    ["src", "dst", "relationship"],
)

# Build a graph from two DataFrames
g = GraphFrame(vertices, edges)

# Find in-degrees
g.inDegrees.show()

# Find page-rank for all nodes in 10 iterations
g.pageRank(resetProbability=0.15, maxIter=10).vertices.show()
```

## Resources & Setup

[1. Tutorials & Guides: Follow step-by-step examples on GraphFrames Tutorials for motif finding, Pregel, and external graph integrations.](https://graphframes.io/03-tutorials/01-tutorials.html)

[2. Databricks: See Databricks GraphFrames Documentation for runtime recommendations and sample notebooks.](https://docs.databricks.com/aws/en/integrations/graphframes/)

[3. Source & Releases: Check the GraphFrames GitHub Repository for package coordinates matching your Spark and Scala versions.](https://github.com/graphframes/graphframes)
