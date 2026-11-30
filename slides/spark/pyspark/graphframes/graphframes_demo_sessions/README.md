# GraphFrames Demo Sessions

Runnable GraphFrames code for Spark 4, and transcripts from live in-class
demo sessions. Start with `create_a_graph_using_graphframes.txt` (how to
start PySpark with GraphFrames) and `graphframes_tour.py` (every operation,
checked on Spark 4.3.0 + GraphFrames 0.12.2). The 2018–2021 sessions are
kept as recorded; each starts with a note on what changed since.

How to run the tour:

```bash
pip install graphframes-py==0.12.2 numpy pandas pyarrow typing_extensions
$SPARK_HOME/bin/spark-submit --packages io.graphframes:graphframes-spark4_2.13:0.12.2 graphframes_tour.py
```

## Contents

| Name | Type | Description |
|---|---|---|
| [`create_a_graph_using_graphframes.txt`](create_a_graph_using_graphframes.txt) | txt | PySpark shell session: installing GraphFrames, launching PySpark with the GraphFrames package, and building a graph (Spark 4.2.0 / GraphFrames 0.12.2) |
| [`graphframes_tour.py`](graphframes_tour.py) | py | One social graph (Alice … Gabby), all main operations: degrees, DataFrame queries, motifs (with negation), triangles, BFS, shortest paths, connected and strongly connected components, label propagation, PageRank |
| [`graphframes_tour.log`](graphframes_tour.log) | log | Output of `graphframes_tour.py` (Spark 4.3.0 / GraphFrames 0.12.2) |
| [`graphframes-session-2018-11-06.txt`](graphframes-session-2018-11-06.txt) | txt | Nov 6 2018 (Spark 2.3 / GraphFrames 0.6.0): degrees, motifs, triangle count |
| [`graphframes_session_2019_11_13.txt`](graphframes_session_2019_11_13.txt) | txt | Nov 13 2019 (Spark 2.4.4 / GraphFrames 0.7.0): notes + session: filters, connected components, mutual friends, PageRank |
| [`graphframes-session-2021-11-17.txt`](graphframes-session-2021-11-17.txt) | txt | Nov 17 2021 (Spark 3.2 / GraphFrames 0.8.2): finding triangles with a motif |
