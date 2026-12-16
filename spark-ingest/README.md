# spark-ingest

Ingest API for the Neo4j Connector for Apache Spark: building blocks for defining Neo4j ingestion jobs.

Spark and the connector are `provided` dependencies. The module drives the connector through `format("neo4j")`, so the
connector must be on the Spark classpath at runtime, installed separately by the user.

## Artifact

`org.neo4j.connectors:spark-ingest` is a single self-contained JAR:

```text
spark-ingest-${project.version}.jar
```

It contains `spark-ingest`, `import-spec`, and their non-Spark dependencies. Spark and the Neo4j Spark Connector are
excluded, so applications must supply them separately. Java and Python users consume the same JAR.

The Python package under `python/neo4j-spark-ingest` bundles it. Run its `build.sh` script to build both
the Java artifacts and the Python wheel.

## Planning an ingestion

`Neo4jIngestionApi` is the single public entry point. It parses and validates the raw YAML or JSON import specification,
binds its source names to the supplied `SparkSource` objects, and returns an executable plan. Creating a plan does not
start any Spark jobs.

```java
Set<SparkSource> sources = Set.of(
        new SparkSource("customer", spark.read().option("header", "true").csv("customer.csv")),
        new SparkSource("invoice", spark.read().option("header", "true").csv("invoice.csv"))
        // Declare the remaining sources referenced by the specification.
);

Map<String, String> options = Map.of(
        "url", "neo4j://localhost:7687",
        "username", "neo4j",
        "password", "password",
        "workers", "4",
        "batch.size", "5000");

try (var spec = Files.newBufferedReader(Path.of("fruteria.yaml"), StandardCharsets.UTF_8)) {
    var plan = Neo4jIngestionApi.plan(spark, sources, spec, options);
    plan.ingest(true); // true when relationship start/end keys are disjoint per partition
}
```

`plan` throws `SpecificationException` when parsing or validation fails. The options map supplies the Neo4j connection
and execution settings required by the plan; keeping it explicit avoids storing credentials in Spark configuration.

### Python through Py4J

PySpark already exposes the JVM through `spark._jvm`. Pass the underlying JVM objects (`DataFrame._jdf` and
`SparkSession._jsparkSession`) and use Java collections rather than Python `set` and `dict` objects:

```python
from pathlib import Path

jvm = spark._jvm

def spark_source(name, dataframe):
    return jvm.org.neo4j.spark.ingest.SparkSource(name, dataframe._jdf)

declared_sources = [
    spark_source("customer", spark.read.option("header", "true").csv("customer.csv")),
    spark_source("invoice", spark.read.option("header", "true").csv("invoice.csv")),
    # Declare the remaining sources referenced by the specification.
]

sources = jvm.java.util.HashSet()
for source in declared_sources:
    sources.add(source)

options = jvm.java.util.HashMap()
for key, value in {
    "url": "neo4j://localhost:7687",
    "username": "neo4j",
    "password": "password",
    "workers": "4",
    "batch.size": "5000",
}.items():
    options.put(key, value)

# java.io.Reader is abstract; use a concrete implementation such as StringReader.
# Reading the file in Python keeps UTF-8 explicit; Py4J converts the string to a Java String.
spec = jvm.java.io.StringReader(Path("fruteria.yaml").read_text(encoding="utf-8"))

plan = jvm.org.neo4j.spark.ingest.Neo4jIngestionApi.plan(
    spark._jsparkSession,
    sources,
    spec,
    options,
)
plan.ingest(False)
```

The returned plan is a JVM object; Py4J forwards `ingest` calls and converts the Python boolean to a Java `boolean`.
Both the `spark-ingest` and Neo4j Spark connector jars must be on the Spark driver and executor classpaths.
