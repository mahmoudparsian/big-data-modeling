import marimo

__generated_with = "0.23.10"
app = marimo.App(width="medium", app_title="GraphFrames Tour")


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # A Tour of GraphFrames (Spark 4)

    This notebook builds **one small social graph** and runs the main **GraphFrames**
    operations on it, one cell at a time. It is the notebook version of
    `graphframes_tour.py`, with two longer parts added: **motif finding** (searching for
    patterns of edges) and **PageRank** (ranking vertices by importance).

    **What you will learn**

    1. How a graph is stored in GraphFrames: two DataFrames, **vertices** and **edges**
    2. Degrees, and why graph questions are often just DataFrame queries
    3. **Motif finding** with `find()`: mutual pairs, one-way edges, friend-of-a-friend
       suggestions, shared followers, and a *stateful* motif over a chain of edges
    4. Triangles, breadth-first search, shortest paths
    5. Connected components, strongly connected components, label propagation
    6. **PageRank**: the standard version, what the iterations do, a hand-written
       version that gives the same numbers, and **personalized** PageRank

    **Setup (once):** `pip install pyspark graphframes-py==0.12.2 numpy pandas pyarrow typing_extensions matplotlib marimo`.
    The Java part of GraphFrames is downloaded by Spark the first time you run the
    notebook (the `spark.jars.packages` setting in the next cell).

    **Run it:** `marimo edit graphframes_tour_notebook.py` (or `python graphframes_tour_notebook.py`).
    Checked with Spark 4.3.0 and GraphFrames 0.12.2.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Start Spark with the GraphFrames package

    GraphFrames has two parts: a **Python** package (`graphframes-py`, gives you
    `from graphframes import GraphFrame`) and a **Java/Scala** library that does the
    real work inside Spark. The setting `spark.jars.packages` tells Spark to fetch the
    Java library from Maven (the version must match your Spark: `spark4_2.13` = Spark 4,
    Scala 2.13).

    Two more details:

    * `connectedComponents()` saves intermediate results to disk, so Spark needs a
      **checkpoint directory**. We use a temporary folder that is deleted when Python exits.
    * `table(df)` is a small helper: it turns a (small!) Spark DataFrame into a pandas
      DataFrame, which Marimo shows as a nice table. Never do this with big data:
      `toPandas()` brings every row to your laptop.
    """)
    return


@app.cell
def _():
    import atexit
    import shutil
    import tempfile
    from functools import reduce

    import marimo as mo
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyArrowPatch
    from pyspark import StorageLevel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from graphframes import GraphFrame

    spark = (
        SparkSession.builder
        .appName("graphframes-tour-notebook")
        .master("local[*]")
        .config("spark.jars.packages", "io.graphframes:graphframes-spark4_2.13:0.12.2")
        .config("spark.sql.shuffle.partitions", "4")  # small data: few partitions
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    _checkpoint_dir = tempfile.mkdtemp(prefix="graphframes_cps_")
    spark.sparkContext.setCheckpointDir(_checkpoint_dir)
    atexit.register(shutil.rmtree, _checkpoint_dir, True)


    def table(df):
        """Show a small Spark DataFrame as a pandas table."""
        return df.toPandas()


    print("Spark version:", spark.version)
    return (
        F,
        FancyArrowPatch,
        GraphFrame,
        StorageLevel,
        mo,
        plt,
        reduce,
        spark,
        table,
        vector_to_array,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. The graph: vertices and edges

    A **GraphFrame** is just two DataFrames:

    * **vertices**: one row per vertex; it **must** have a column named `id`.
      Any other columns (`name`, `age`) are *attributes*.
    * **edges**: one row per edge; it **must** have `src` (source id) and `dst`
      (destination id). Other columns (`relationship`) are edge attributes.

    Our graph is the classic one from the GraphFrames user guide: seven people,
    eight edges, each edge is a `friend` or `follow` link. **GraphFrames graphs are
    directed:** the edge `a → b` goes from Alice to Bob only. Gabby has no edges at all.
    """)
    return


@app.cell
def _(GraphFrame, mo, spark, table):
    vertices = spark.createDataFrame(
        [("a", "Alice", 34), ("b", "Bob", 36), ("c", "Charlie", 30),
         ("d", "David", 29), ("e", "Esther", 32), ("f", "Fanny", 36),
         ("g", "Gabby", 60)],
        ["id", "name", "age"],
    )

    edges = spark.createDataFrame(
        [("a", "b", "friend"), ("b", "c", "follow"), ("c", "b", "follow"),
         ("f", "c", "follow"), ("e", "f", "follow"), ("e", "d", "friend"),
         ("d", "a", "friend"), ("a", "e", "friend")],
        ["src", "dst", "relationship"],
    )

    g = GraphFrame(vertices, edges)
    print(g)

    mo.hstack(
        [
            mo.vstack([mo.md("**vertices**"), table(g.vertices.orderBy("id"))]),
            mo.vstack([mo.md("**edges**"), table(g.edges.orderBy("src", "dst"))]),
        ],
        justify="start",
        gap=2,
    )
    return edges, g, vertices


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### A picture of the graph

    Spark has no plotting, so we collect the (tiny) edge list and draw it with
    matplotlib. **Green** arrows are `friend` edges, **orange** arrows are `follow`
    edges. Keep this picture open: every result below can be checked against it.
    """)
    return


@app.cell
def _(FancyArrowPatch, edges, plt, vertices):
    # fixed positions, so the picture is the same on every run
    _pos = {"a": (0.0, 1.0), "b": (2.0, 1.6), "c": (4.0, 1.0), "d": (0.0, -0.6),
            "e": (1.6, -0.2), "f": (3.4, -0.6), "g": (4.4, -1.4)}
    _names = {r["id"]: r["name"] for r in vertices.collect()}
    _colors = {"friend": "#2e7d32", "follow": "#ef6c00"}
    _edge_rows = edges.collect()
    _pairs = {(r["src"], r["dst"]) for r in _edge_rows}

    _fig, _ax = plt.subplots(figsize=(8, 4.2))
    for _r in _edge_rows:
        # bend the two arrows of a mutual pair so both are visible
        _bend = 0.25 if (_r["dst"], _r["src"]) in _pairs else 0.0
        _ax.add_patch(FancyArrowPatch(
            _pos[_r["src"]], _pos[_r["dst"]],
            connectionstyle=f"arc3,rad={_bend}",
            arrowstyle="-|>", mutation_scale=18, lw=2,
            color=_colors[_r["relationship"]], shrinkA=22, shrinkB=22,
        ))
    for _vid, (_x, _y) in _pos.items():
        _ax.scatter(_x, _y, s=1400, color="#e3f2fd", edgecolor="#1565c0", zorder=3)
        _ax.text(_x, _y, f"{_vid}\n{_names[_vid]}", ha="center", va="center",
                 fontsize=9, zorder=4)
    _ax.plot([], [], color=_colors["friend"], lw=2, label="friend")
    _ax.plot([], [], color=_colors["follow"], lw=2, label="follow")
    _ax.legend(loc="upper right")
    _ax.set_xlim(-0.6, 5.0)
    _ax.set_ylim(-1.9, 2.1)
    _ax.set_aspect("equal")
    _ax.axis("off")
    _ax.set_title("The social graph (directed)")
    _fig.tight_layout()
    _fig
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Degrees

    * **inDegree** = number of edges coming **in** to a vertex
    * **outDegree** = number of edges going **out**
    * **degree** = in + out

    In GraphFrames these are **properties**, not methods: write `g.inDegrees`, not
    `g.inDegrees()`. Each one is a DataFrame. A vertex with no edges does not appear
    at all, so we left-join them onto the vertices and fill the gaps with 0.
    """)
    return


@app.cell
def _(F, g, mo, table):
    degree_table = (
        g.vertices.select("id", "name")
        .join(g.inDegrees, "id", "left")
        .join(g.outDegrees, "id", "left")
        .join(g.degrees, "id", "left")
        .fillna(0, ["inDegree", "outDegree", "degree"])
        .orderBy("id")
    )
    _missing = sorted(
        set(r["id"] for r in g.vertices.collect())
        - set(r["id"] for r in g.degrees.collect())
    )
    _top = degree_table.orderBy(F.desc("inDegree"), "id").collect()
    mo.vstack([
        table(degree_table),
        mo.md(
            f"`g.degrees` has **{g.degrees.count()}** rows, but the graph has "
            f"**{g.vertices.count()}** vertices: missing = `{_missing}` (no edges). "
            f"Most edges coming in: **{_top[0]['name']}** and **{_top[1]['name']}** "
            f"(inDegree {_top[0]['inDegree']})."
        ),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Graph questions are DataFrame questions

    `g.vertices` and `g.edges` are ordinary Spark DataFrames, so `filter`, `groupBy`,
    `agg`, `join` all work. Many "graph" questions need nothing more.
    """)
    return


@app.cell
def _(F, g, mo, table):
    _youngest = g.vertices.agg(F.min("age").alias("youngest_age")).collect()[0][0]
    _n_follow = g.edges.filter("relationship = 'follow'").count()
    popular_followed = (
        g.edges.filter("relationship = 'follow'")
        .groupBy("dst").count()
        .filter("count > 1")
        .orderBy("dst")
    )
    mo.vstack([
        mo.md(f"* youngest age: **{_youngest}**\n"
              f"* number of `follow` edges: **{_n_follow}**\n"
              f"* who is followed by more than one person?"),
        table(popular_followed),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Motif finding: searching for patterns

    A **motif** is a small pattern of edges. `g.find(pattern)` returns **every place**
    in the graph where the pattern matches, as a DataFrame. The pattern language:

    | Pattern | Meaning |
    |---|---|
    | `(a)-[e]->(b)` | an edge `e` from vertex `a` to vertex `b` |
    | `;` | **and**: join several edges into one pattern |
    | `(a)-[]->(b)` | an edge we do not need in the result (anonymous, no column) |
    | `!(a)-[]->(b)` | **negation**: there is **no** edge from `a` to `b` |

    Every named vertex (`a`, `b`, ...) becomes a **struct column** with all vertex
    attributes (`a.id`, `a.name`, `a.age`), and every named edge becomes a struct with
    `src`, `dst`, `relationship`. The same name used twice means the **same vertex**.

    After `find()` you use normal DataFrame code (`filter`, `select`) on the result.
    That is how you add conditions the pattern itself cannot say (ages, relationship
    types, "a is not c").

    ### 5a. Mutual pairs: `(a)-[e1]->(b); (b)-[e2]->(a)`
    """)
    return


@app.cell
def _(F, g, mo, table):
    mutual = g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
    mutual_one_row = (
        mutual.filter("a.id < b.id")
        .select(F.col("a.name").alias("person_1"),
                F.col("b.name").alias("person_2"),
                F.col("e1.relationship").alias("relationship"))
    )
    mo.vstack([
        mo.md("**Raw result of `find()`** (look at the struct columns):"),
        table(mutual),
        mo.md(f"`find()` returns **{mutual.count()}** rows, but there are only "
              f"**{mutual_one_row.count()}** mutual pair(s): each pair matches twice, once "
              f"with each person as `a`. The filter `a.id < b.id` keeps one row per pair:"),
        table(mutual_one_row),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 5b. Negation: one-way edges `(a)-[e]->(b); !(b)-[]->(a)`

    "`a` points to `b`, **and** `b` does **not** point back." These are the
    relationships that are not returned: Alice follows Bob, Bob ignores her.
    """)
    return


@app.cell
def _(F, g, mo, table):
    one_way = (
        g.find("(a)-[e]->(b); !(b)-[]->(a)")
        .select(F.col("a.name").alias("from"),
                F.col("b.name").alias("to"),
                F.col("e.relationship").alias("relationship"))
        .orderBy("from", "to")
    )
    mo.vstack([
        table(one_way),
        mo.md(f"**{one_way.count()}** of the **{g.edges.count()}** edges are one-way; "
              f"the other {g.edges.count() - one_way.count()} form the mutual pair of 5a."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 5c. Friend-of-a-friend suggestions: `(a)-[]->(b); (b)-[]->(c); !(a)-[]->(c)`

    This is the classic **"people you may know"** query. Read it as:
    *`a` links to `b`, `b` links to `c`, but `a` does not link to `c` yet*, so we
    may suggest `c` to `a`, "because of `b`".

    The pattern alone also matches `a → b → a` (going out and straight back), so we
    add `a.id != c.id` with a normal filter. Several paths can give the same
    suggestion; `groupBy` collects all the people "in the middle".
    """)
    return


@app.cell
def _(F, g, mo, table):
    suggestions = (
        g.find("(a)-[]->(b); (b)-[]->(c); !(a)-[]->(c)")
        .filter("a.id != c.id")
        .groupBy(F.col("a.name").alias("person"),
                 F.col("c.name").alias("suggest"))
        .agg(F.sort_array(F.collect_list("b.name")).alias("because_of"))
        .orderBy("person", "suggest")
    )
    mo.vstack([
        table(suggestions),
        mo.md(f"**{suggestions.count()}** suggestions. Note that some suggestions point "
              f"*back* along an existing edge in the other direction (e.g. someone who "
              f"already follows you): in a real app you would also add "
              f"`!(c)-[]->(a)` if you only want brand-new contacts."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 5d. Shared targets: `(x)-[]->(z); (y)-[]->(z)`

    Two different people `x` and `y` both point to the same `z`. This finds
    "who has several followers, and who are they?" in one pattern. Again, every pair
    `(x, y)` appears twice (and `x = y` also matches), so we keep `x.id < y.id`.
    """)
    return


@app.cell
def _(F, g, table):
    shared_targets = (
        g.find("(x)-[ex]->(z); (y)-[ey]->(z)")
        .filter("x.id < y.id")
        .select(F.col("z.name").alias("target"),
                F.col("x.name").alias("person_1"),
                F.col("ex.relationship").alias("rel_1"),
                F.col("y.name").alias("person_2"),
                F.col("ey.relationship").alias("rel_2"))
        .orderBy("target", "person_1", "person_2")
    )
    table(shared_targets)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 5e. Motifs with conditions on attributes

    The pattern only describes the *shape*. Conditions on the data go in a filter on the
    struct columns. Example: **friend edges from an older to a younger person**.
    """)
    return


@app.cell
def _(F, g, table):
    older_to_younger = (
        g.find("(a)-[e]->(b)")
        .filter("e.relationship = 'friend' AND a.age > b.age")
        .select(F.col("a.name").alias("older"), F.col("a.age").alias("age_1"),
                F.col("b.name").alias("younger"), F.col("b.age").alias("age_2"))
        .orderBy("older", "younger")
    )
    table(older_to_younger)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 5f. A stateful motif: chains of 3 edges with at least 2 `friend` edges

    This example is from the GraphFrames user guide. The pattern is a chain of
    **three edges**, `a → b → c → d`:

    `(a)-[ab]->(b); (b)-[bc]->(c); (c)-[cd]->(d)`

    Now we want only chains with **at least two `friend` edges**. We walk along the
    chain and keep a **counter** (the "state"): start at 0, and for each edge add 1 if it
    is a `friend` edge. Python's `functools.reduce` builds that as **one column
    expression**, so Spark still does all the work:

    ```python
    def add_friend(count, rel):          # one step along the chain
        return F.when(rel == "friend", count + 1).otherwise(count)

    reduce(add_friend, [ab.relationship, bc.relationship, cd.relationship], F.lit(0))
    # = add_friend(add_friend(add_friend(0, ab), bc), cd)
    ```

    The same trick works for any rule along a path: total weight, "all edges of the same
    type", "every vertex older than the one before", and so on.
    """)
    return


@app.cell
def _(F, g, mo, reduce, table):
    chains = g.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[cd]->(d)")


    def add_friend(count, rel):
        return F.when(rel == "friend", count + 1).otherwise(count)


    _n_friends = reduce(
        add_friend,
        [F.col(_e + ".relationship") for _e in ["ab", "bc", "cd"]],
        F.lit(0),
    )
    friendly_chains = (
        chains.withColumn("friend_edges", _n_friends)
        .filter("friend_edges >= 2")
        .select(F.concat_ws(" → ", "a.name", "b.name", "c.name", "d.name").alias("chain"),
                "friend_edges")
        .orderBy(F.desc("friend_edges"), "chain")
    )
    mo.vstack([
        mo.md(f"The graph has **{chains.count()}** chains of three edges; "
              f"**{friendly_chains.count()}** of them have at least two `friend` edges. "
              f"Some chains come back to where they started: that is the triangle "
              f"of section 6."),
        table(friendly_chains),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Triangles

    Two ways to look for triangles:

    * `triangleCount()` counts, for each vertex, the triangles it belongs to,
      **ignoring edge direction**. In GraphFrames 0.12 it needs a storage level
      argument (`StorageLevel.MEMORY_AND_DISK`); calling it with no argument fails.
    * A **directed** motif `a → b → c → a` finds cycles of length 3. Each triangle
      matches 3 times (once for each starting vertex), so we keep the rotation that
      starts at the smallest id.
    """)
    return


@app.cell
def _(F, StorageLevel, g, mo, table):
    triangle_counts = (
        g.triangleCount(StorageLevel.MEMORY_AND_DISK)
        .select("id", "name", "count")
        .orderBy("id")
    )
    triangles = g.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
    one_triangle = (
        triangles.filter("a.id < b.id AND a.id < c.id")
        .select(F.col("a.name").alias("a"), F.col("b.name").alias("b"),
                F.col("c.name").alias("c"))
    )
    mo.vstack([
        mo.md("**`triangleCount()`**: triangles through each vertex"),
        table(triangle_counts),
        mo.md(f"**Directed motif:** `find()` returns **{triangles.count()}** rows, "
              f"which is **{one_triangle.count()}** triangle(s):"),
        table(one_triangle),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 7. Breadth-first search (BFS): shortest paths between two groups

    `g.bfs(fromExpr, toExpr)` starts at every vertex that matches `fromExpr`, explores
    the graph one hop at a time (following the arrows), and stops at the **first level**
    where it reaches a vertex matching `toExpr`. So it returns the **shortest** paths only.
    The result has columns `from`, `e0`, `v1`, `e1`, ..., `to` (vertices and edges
    along the path).

    Question: *what is the shortest path from Esther to anyone younger than 32?*
    """)
    return


@app.cell
def _(F, g, mo, table):
    bfs_paths = g.bfs(fromExpr="name = 'Esther'", toExpr="age < 32")
    mo.vstack([
        mo.md(f"columns: `{bfs_paths.columns}`"),
        table(bfs_paths.select(F.col("from.name").alias("from"),
                               F.col("e0.relationship").alias("via"),
                               F.col("to.name").alias("to"),
                               F.col("to.age").alias("age")).orderBy("to")),
        mo.md("BFS stopped at the first level with a match, so anyone younger than 32 who "
              "is **further** away (more hops) is not returned, even though a path exists."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 8. `shortestPaths`: hops to a few landmarks

    `g.shortestPaths(landmarks=[...])` computes, for **every** vertex, the number of hops
    to each landmark, following the arrows. The result column `distances` is a map
    `{landmark → hops}`. A landmark that cannot be reached is simply missing from the map.
    """)
    return


@app.cell
def _(g, table):
    _sp = g.shortestPaths(landmarks=["a", "d"]).select("id", "name", "distances")
    table(_sp.orderBy("id"))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 9. Connected components and strongly connected components

    * **Connected components** (`connectedComponents()`): treat every edge as a two-way
      road. Two vertices are in the same component if there is *any* path between them.
    * **Strongly connected components** (`stronglyConnectedComponents(maxIter)`): follow the
      arrows. Every member can reach every other member **and** come back.

    Each algorithm adds a `component` column (an id). We group by it to list the members.
    """)
    return


@app.cell
def _(F, g, mo, table):
    def members(df, label_col):
        return (
            df.groupBy(label_col)
            .agg(F.sort_array(F.collect_list("id")).alias("members"))
            .orderBy(F.size("members").desc(), F.col("members")[0])
            .select(F.size("members").alias("size"), "members")
        )


    components = g.connectedComponents()
    strong = g.stronglyConnectedComponents(maxIter=10)
    mo.hstack(
        [
            mo.vstack([mo.md("**connected** (direction ignored)"),
                       table(members(components, "component"))]),
            mo.vstack([mo.md("**strongly connected** (follow the arrows)"),
                       table(members(strong, "component"))]),
        ],
        justify="start",
        gap=2,
    )
    return (members,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 10. Label propagation: finding communities

    `labelPropagation(maxIter)` is a simple community detection algorithm:

    1. every vertex starts with its own label (its id),
    2. in each step, every vertex takes the label that is **most common among its
       neighbours**,
    3. after `maxIter` steps, vertices with the same label form a community.

    It is fast but not exact: ties and the number of steps change the answer, so treat
    the result as a hint, not a fact. Even Spark settings matter: this notebook uses
    4 shuffle partitions, and its communities differ from the ones in
    `graphframes_tour.log` (same graph, default settings).
    """)
    return


@app.cell
def _(g, members, table):
    communities = g.labelPropagation(maxIter=5)
    table(members(communities, "label"))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 11. PageRank: who is important?

    PageRank was invented at Google to rank web pages. Idea: **a vertex is important if
    important vertices point to it.** Picture a *random surfer* who walks the graph:

    * with probability **0.85** they follow a random outgoing edge of the current vertex,
    * with probability **0.15** (the **reset probability**) they jump to a random vertex.

    A vertex's PageRank is how often the surfer visits it in the long run. As a formula
    (the GraphX form that GraphFrames uses), repeated until the numbers stop changing:

    $$PR(v) = 0.15 + 0.85 \sum_{u \to v} \frac{PR(u)}{\text{outDegree}(u)}$$

    Each vertex splits its rank **equally** over its outgoing edges, so the **weight**
    of an edge is $1 / \text{outDegree}(\text{src})$.

    `g.pageRank()` returns a new GraphFrame: its `vertices` get a `pagerank` column and its
    `edges` get a `weight` column. You choose **how long to run**:

    * `tol=0.01`: keep iterating until no score changes by more than 0.01, or
    * `maxIter=20`: run exactly 20 iterations (used in 11b).
    """)
    return


@app.cell
def _(F, g, mo, table):
    ranks = g.pageRank(resetProbability=0.15, tol=0.01)
    _scores = ranks.vertices.select(
        "id", "name", F.round("pagerank", 4).alias("pagerank")
    ).orderBy(F.desc("pagerank"), "id")
    _top = _scores.collect()
    _total = ranks.vertices.agg(F.sum("pagerank")).collect()[0][0]
    mo.vstack([
        mo.hstack(
            [
                mo.vstack([mo.md("**vertices + `pagerank`**"), table(_scores)]),
                mo.vstack([mo.md("**edges + `weight`** (= 1 / outDegree of `src`)"),
                           table(ranks.edges.select("src", "dst",
                                                    F.round("weight", 4).alias("weight"))
                                 .orderBy("src", "dst"))]),
            ],
            justify="start",
            gap=2,
        ),
        mo.md(f"""
    **Reading the result.** **{_top[0]['name']}** ({_top[0]['pagerank']}) and
    **{_top[1]['name']}** ({_top[1]['pagerank']}) are far ahead of everyone else. They point
    at each other, and both Alice and Fanny feed rank into that pair, but nothing leaves it,
    so the random surfer gets "stuck" there until a random jump. **{_top[-1]['name']}**
    ({_top[-1]['pagerank']}) has no edges at all and only gets visited by random jumps.

    The scores add up to **{_total:.3f}**, about the number of vertices
    (**{g.vertices.count()}**): GraphFrames scales them that way, so the average score is 1.
    """),
    ])
    return (ranks,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 11a. A bar chart of the scores
    """)
    return


@app.cell
def _(F, plt, ranks):
    _rows = (
        ranks.vertices.orderBy("pagerank", F.desc("id"))
        .collect()
    )
    _fig, _ax = plt.subplots(figsize=(7, 3.2))
    _bars = _ax.barh([r["name"] for r in _rows], [r["pagerank"] for r in _rows],
                     color="#1565c0")
    _ax.bar_label(_bars, fmt="%.3f", padding=3, fontsize=9)
    _ax.axvline(1.0, color="gray", lw=1, ls="--")
    _ax.text(1.02, -0.6, "average = 1", color="gray", fontsize=8)
    _ax.set_xlabel("PageRank (tol = 0.01)")
    _ax.set_xlim(0, max(r["pagerank"] for r in _rows) * 1.2)
    _ax.spines[["top", "right"]].set_visible(False)
    _fig.tight_layout()
    _fig
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 11b. Watching PageRank converge (`maxIter`)

    PageRank is an **iterative** algorithm: every vertex starts with the same score, and
    each iteration passes rank along the edges once. Here we run it with
    `maxIter = 1, 2, 5, 10, 20, 50` and put the results side by side. Watch the scores
    settle down: after enough iterations, more iterations no longer change anything
    (at 4 decimals).
    """)
    return


@app.cell
def _(F, g, mo, table):
    _iterations = [1, 2, 5, 10, 20, 50]
    convergence = g.vertices.select("id", "name")
    for _n in _iterations:
        _pr = (g.pageRank(resetProbability=0.15, maxIter=_n).vertices
               .select("id", F.round("pagerank", 4).alias(f"iter_{_n}")))
        convergence = convergence.join(_pr, "id")
    convergence = convergence.orderBy("id")

    _last = convergence.collect()
    _changed = [r["name"] for r in _last if r["iter_20"] != r["iter_50"]]
    mo.vstack([
        table(convergence),
        mo.md(f"From 20 to 50 iterations, the scores that still change at 4 decimals: "
              f"**{', '.join(_changed) if _changed else 'none'}**. The Bob ⇄ Charlie loop "
              f"settles last: rank keeps bouncing between the two."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 11c. PageRank by hand (plain Python), to see there is no magic

    The same algorithm in a few lines of plain Python, on the collected edge list:

    1. start every vertex at 1.0,
    2. each iteration: every vertex gets $0.15 + 0.85 \times$ (rank received over its
       incoming edges), where each sender splits its rank over its out-edges,
    3. at the end, scale the scores so they add up to $N$ (the number of vertices).

    Step 3 is needed because some rank "leaks": a vertex with **no outgoing edges**
    (here Gabby) passes its rank to nobody. GraphFrames 0.12 (through GraphX) runs the
    same loop and does the same final scaling, so the two columns below should match.
    """)
    return


@app.cell
def _(F, g, mo, table):
    _ids = [r["id"] for r in g.vertices.orderBy("id").collect()]
    _edge_list = [(r["src"], r["dst"]) for r in g.edges.collect()]
    _out_degree = {v: sum(1 for s, _d in _edge_list if s == v) for v in _ids}

    _rank = {v: 1.0 for v in _ids}
    for _step in range(20):
        _received = {v: 0.0 for v in _ids}
        for _s, _d in _edge_list:
            _received[_d] += _rank[_s] / _out_degree[_s]
        _rank = {v: 0.15 + 0.85 * _received[v] for v in _ids}
    _scale = len(_ids) / sum(_rank.values())
    by_hand = {v: _rank[v] * _scale for v in _ids}

    _spark_pr = {
        r["id"]: r["pagerank"]
        for r in g.pageRank(resetProbability=0.15, maxIter=20).vertices.collect()
    }
    _compare = (
        g.vertices.select("id", "name").orderBy("id").toPandas()
        .assign(by_hand=lambda df: df["id"].map(by_hand).round(4),
                graphframes=lambda df: df["id"].map(_spark_pr).round(4))
    )
    _max_diff = max(abs(by_hand[v] - _spark_pr[v]) for v in _ids)
    mo.vstack([
        _compare,
        mo.md(f"20 iterations each. Largest difference between the two columns: "
              f"**{_max_diff:.2e}**, so plain Python and GraphFrames compute the same thing. "
              f"Spark's version is the one that scales to a graph with billions of edges."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### 11d. Personalized PageRank: important *for someone*

    In **personalized PageRank** the random surfer does not jump to a random vertex;
    they always jump back to **one source vertex**. The scores then answer
    *"which vertices are most relevant **to this person**?"*. This is how
    recommendation systems ("who to follow") use PageRank.

    * `g.pageRank(resetProbability=0.15, sourceId="a", maxIter=20)`: one source (Alice)
    * `g.parallelPersonalizedPageRank(sourceIds=[...], maxIter=20)`: several sources at
      once. The result column `pageranks` is a **vector** with one score per source;
      `vector_to_array` turns it into an array we can index.

    Personalized scores add up to 1 (they are visit probabilities), and a vertex the
    source can never reach gets 0.
    """)
    return


@app.cell
def _(F, g, mo, table, vector_to_array):
    from_alice = (
        g.pageRank(resetProbability=0.15, sourceId="a", maxIter=20)
        .vertices.select("id", "name", F.round("pagerank", 4).alias("from_Alice"))
    )
    _alice_rows = from_alice.orderBy(F.desc("from_Alice"), "id").collect()
    _alice_total = sum(r["from_Alice"] for r in _alice_rows)

    _sources = ["e", "b"]  # Esther and Bob
    _ppr = g.parallelPersonalizedPageRank(
        resetProbability=0.15, sourceIds=_sources, maxIter=20
    )
    two_sources = (
        _ppr.vertices
        .withColumn("_arr", vector_to_array("pageranks"))
        .select("id", "name",
                F.round(F.col("_arr")[0], 4).alias("from_Esther"),
                F.round(F.col("_arr")[1], 4).alias("from_Bob"))
        .orderBy("id")
    )
    _bob_reach = [r["name"] for r in two_sources.collect() if r["from_Bob"] > 0]
    _esther_zero = [r["name"] for r in two_sources.collect() if r["from_Esther"] == 0]
    mo.vstack([
        mo.md("**One source: Alice**"),
        table(from_alice.orderBy(F.desc("from_Alice"), "id")),
        mo.md(f"Most relevant to Alice (besides herself): **{_alice_rows[0]['name']}**, "
              f"**{_alice_rows[1]['name']}**. Scores add up to {_alice_total:.3f}."),
        mo.md("**Two sources at once: Esther and Bob** (`parallelPersonalizedPageRank`)"),
        table(two_sources),
        mo.md(f"A surfer who starts at Bob can only ever visit **{', '.join(_bob_reach)}**: "
              f"the Bob ⇄ Charlie loop has no way out, so everyone else scores 0 for Bob. "
              f"Esther's surfer can reach everyone except **{', '.join(_esther_zero)}**."),
    ])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Summary

    | Task | GraphFrames call |
    |---|---|
    | build a graph | `GraphFrame(vertices, edges)` (`id`; `src`, `dst`) |
    | degrees | `g.degrees`, `g.inDegrees`, `g.outDegrees` (properties) |
    | patterns | `g.find("(a)-[e]->(b); !(b)-[]->(a)")` + `filter` on `a.age`, `e.relationship`, ... |
    | stateful patterns | `reduce(step, [edge columns], F.lit(0))` as one column expression |
    | triangles | `g.triangleCount(StorageLevel.MEMORY_AND_DISK)` |
    | shortest paths | `g.bfs(fromExpr, toExpr)`, `g.shortestPaths(landmarks)` |
    | groups | `g.connectedComponents()`, `g.stronglyConnectedComponents(maxIter)`, `g.labelPropagation(maxIter)` |
    | importance | `g.pageRank(resetProbability, tol or maxIter)`, `sourceId=` for personalized, `g.parallelPersonalizedPageRank(sourceIds, maxIter)` |

    **Try it yourself:** add an edge `("g", "a", "friend")` in section 2 and re-run.
    Which results change, and why? (Gabby now has an edge: degrees, components,
    PageRank, ...)
    """)
    return


if __name__ == "__main__":
    app.run()
