# tag::setup[]
from pyspark.sql import SparkSession

# Replace with the actual connection URI and credentials
url = "neo4j://localhost:7687"
username = "neo4j"
password = "password"
dbname = "neo4j"

spark = (
    SparkSession.builder.config("neo4j.url", url)
    .config("neo4j.authentication.basic.username", username)
    .config("neo4j.authentication.basic.password", password)
    .config("neo4j.database", dbname)
    .getOrCreate()
)
# end::setup[]

# tag::code-runtime-parallel[]
df = (
    spark.read.format("org.neo4j.spark.DataSource")
    .option("query", "MATCH (o: Object) RETURN o")
    .option("cypher.tuning.runtime", "parallel")
    .load()
)
spark.stop()
# end::code-runtime-parallel[]

# tag::code-multiple-tuning[]
df = (
    spark.read.format("org.neo4j.spark.DataSource")
    .option("query", "MATCH (o: Object) RETURN o")
    .option("cypher.tuning.runtime", "parallel")
    .option("cypher.tuning.operatorEngine", "interpreted")
    .load()
)
spark.stop()
# end::code-multiple-tuning[]

# tag::code-cypher-version[]
df = (
    spark.read.format("org.neo4j.spark.DataSource")
    .option("query", "MATCH (o: Object) RETURN o")
    .option("cypher.version", "25")
    .load()
)
spark.stop()
# end::code-cypher-version[]
