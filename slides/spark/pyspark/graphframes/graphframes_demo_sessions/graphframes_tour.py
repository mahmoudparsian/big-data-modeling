#!/usr/bin/env python3
"""
A Tour of GraphFrames (Spark 4)
===============================

One small social graph, and the GraphFrames operations from the demo
sessions, run on today's versions. The graph is the classic Alice ... Gabby
graph from the 2018 session and the GraphFrames docs:

    vertices: (id, name, age)          edges: (src, dst, relationship)

        a Alice    34                      a -> b  friend
        b Bob      36                      b -> c  follow
        c Charlie  30                      c -> b  follow
        d David    29                      f -> c  follow
        e Esther   32                      e -> f  follow
        f Fanny    36                      e -> d  friend
        g Gabby    60  (no edges)          d -> a  friend
                                           a -> e  friend

GraphFrames graphs are DIRECTED: (a)-[e]->(b) goes from a to b only.

What this program shows
-----------------------
   1. the vertices and the edges
   2. degrees, inDegrees, outDegrees
   3. graph queries with plain DataFrame code
   4. motif finding: mutual pairs (a <-> b), one row per pair
   5. motif finding with negation: one-way edges (a -> b, but not b -> a)
   6. triangles: triangleCount() and a triangle motif, one row per triangle
   7. breadth-first search (bfs): shortest path from Esther to someone under 32
   8. shortestPaths: hops from every vertex to the landmarks a and d
   9. connected components and strongly connected components
  10. label propagation (community detection)
  11. PageRank

How to run
----------
    pip install graphframes-py==0.12.2 numpy pandas pyarrow typing_extensions
    $SPARK_HOME/bin/spark-submit \\
        --packages io.graphframes:graphframes-spark4_2.13:0.12.2 \\
        graphframes_tour.py

Checked with Spark 4.3.0 and GraphFrames 0.12.2; the output is in
graphframes_tour.log.
"""

import shutil
import tempfile

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from graphframes import GraphFrame


def title(text):
    print()
    print("=" * 72)
    print(text)
    print("=" * 72)


spark = SparkSession.builder.appName("graphframes_tour").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark version:", spark.version)

# connectedComponents() needs a checkpoint directory; use a temporary one
checkpoint_dir = tempfile.mkdtemp(prefix="graphframes_cps_")
spark.sparkContext.setCheckpointDir(checkpoint_dir)

# ----------------------------------------------------------------------
title("1. The graph: vertices (id, name, age) and edges (src, dst, relationship)")
vertices = spark.createDataFrame(
    [("a", "Alice", 34), ("b", "Bob", 36), ("c", "Charlie", 30),
     ("d", "David", 29), ("e", "Esther", 32), ("f", "Fanny", 36),
     ("g", "Gabby", 60)],
    ["id", "name", "age"])

edges = spark.createDataFrame(
    [("a", "b", "friend"), ("b", "c", "follow"), ("c", "b", "follow"),
     ("f", "c", "follow"), ("e", "f", "follow"), ("e", "d", "friend"),
     ("d", "a", "friend"), ("a", "e", "friend")],
    ["src", "dst", "relationship"])

g = GraphFrame(vertices, edges)
print(g)
g.vertices.orderBy("id").show()
g.edges.orderBy("src", "dst").show()

# ----------------------------------------------------------------------
title("2. degrees, inDegrees, outDegrees (properties, not methods)")
# Gabby (g) has no edges, so she is missing from all three results
g.degrees.orderBy("id").show()
g.inDegrees.orderBy("id").show()
g.outDegrees.orderBy("id").show()

# ----------------------------------------------------------------------
title("3. Graph queries are DataFrame queries")
print("youngest age:")
g.vertices.agg(F.min("age").alias("youngest_age")).show()
print("number of 'follow' edges:",
      g.edges.filter("relationship = 'follow'").count())
print()
print("who is followed by more than one person?")
(g.edges.filter("relationship = 'follow'")
        .groupBy("dst").count()
        .filter("count > 1")
        .orderBy("dst")
        .show())

# ----------------------------------------------------------------------
title("4. Motif: mutual pairs (a)-[e1]->(b); (b)-[e2]->(a)")
mutual = g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
print("rows from find():", mutual.count(), "(each pair is found twice, once from each side)")
print("one row per pair (keep a.id < b.id):")
(mutual.filter("a.id < b.id")
       .select(F.col("a.name").alias("person_1"),
               F.col("b.name").alias("person_2"),
               F.col("e1.relationship").alias("relationship"))
       .show())

# ----------------------------------------------------------------------
title("5. Motif with negation: one-way edges (a)-[e]->(b); !(b)-[]->(a)")
(g.find("(a)-[e]->(b); !(b)-[]->(a)")
  .select(F.col("a.name").alias("from"),
          F.col("b.name").alias("to"),
          F.col("e.relationship").alias("relationship"))
  .orderBy("from", "to")
  .show())

# ----------------------------------------------------------------------
title("6. Triangles")
# GraphFrames 0.12 requires a storage level here: triangleCount() alone fails
print("triangleCount(): number of triangles through each vertex (edge direction ignored)")
(g.triangleCount(StorageLevel.MEMORY_AND_DISK)
  .select("id", "name", "count")
  .orderBy("id")
  .show())

print("the same triangle as a directed motif a -> b -> c -> a:")
triangles = g.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
print("rows from find():", triangles.count(), "(each triangle 3 times, once per starting vertex)")
print("one row per triangle (keep a.id < b.id and a.id < c.id):")
(triangles.filter("a.id < b.id and a.id < c.id")
          .select(F.col("a.name").alias("a"),
                  F.col("b.name").alias("b"),
                  F.col("c.name").alias("c"))
          .show())

# ----------------------------------------------------------------------
title("7. Breadth-first search: from Esther to anyone younger than 32")
# bfs returns the SHORTEST paths: from (vertex), e0 (edge), v1, e1, ..., to
paths = g.bfs(fromExpr="name = 'Esther'", toExpr="age < 32")
# bfs stops at the first level with a match: David (29) is 1 hop away, so
# Charlie (30), 2 hops away via Fanny, is not returned
print("columns:", paths.columns)
(paths.select(F.col("from.name").alias("from"),
              F.col("to.name").alias("to"))
      .orderBy("to")
      .show())

# ----------------------------------------------------------------------
title("8. shortestPaths: number of hops from each vertex to landmarks a and d")
(g.shortestPaths(landmarks=["a", "d"])
  .select("id", "name", "distances")
  .orderBy("id")
  .show(truncate=False))

# ----------------------------------------------------------------------
title("9. Connected components (edge direction ignored) and strongly connected components")
print("connectedComponents(): who can reach whom, edge direction ignored")
components = g.connectedComponents()
(components.groupBy("component")
           .agg(F.sort_array(F.collect_list("id")).alias("members"))
           .orderBy(F.size("members").desc())
           .select("members")
           .show(truncate=False))

print("stronglyConnectedComponents(): every member can reach every other along the arrows")
strong = g.stronglyConnectedComponents(maxIter=10)
(strong.groupBy("component")
       .agg(F.sort_array(F.collect_list("id")).alias("members"))
       .orderBy(F.size("members").desc(), F.col("members")[0])
       .select("members")
       .show(truncate=False))

# ----------------------------------------------------------------------
title("10. Label propagation (communities), 5 iterations")
communities = g.labelPropagation(maxIter=5)
(communities.groupBy("label")
            .agg(F.sort_array(F.collect_list("id")).alias("members"))
            .orderBy(F.size("members").desc(), F.col("members")[0])
            .select("members")
            .show(truncate=False))

# ----------------------------------------------------------------------
title("11. PageRank (resetProbability=0.15, tol=0.01)")
ranks = g.pageRank(resetProbability=0.15, tol=0.01)
(ranks.vertices.select("id", "name", F.round("pagerank", 4).alias("pagerank"))
               .orderBy(F.desc("pagerank"), "id")
               .show())
print("edge weights = 1 / outDegree of the source vertex:")
(ranks.edges.select("src", "dst", F.round("weight", 4).alias("weight"))
            .orderBy("src", "dst")
            .show())

spark.stop()
shutil.rmtree(checkpoint_dir, ignore_errors=True)
