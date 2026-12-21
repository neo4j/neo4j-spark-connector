from neo4j_spark_ingest import Neo4jIngestionPlan, SparkSource

from pyspark.sql import SparkSession

# Replace with the actual connection URI and credentials
NEO4J_URL = "neo4j://localhost:7687"
NEO4J_USERNAME = "neo4j"
NEO4J_PASSWORD = "password"
NEO4J_DB = "neo4j"

with (
    SparkSession.builder.getOrCreate()
) as spark:

    # Define the sources as `SparkSource` objects
    sources = {
        SparkSource("customer", spark.read.option("header", True).csv("customer.csv")),
        SparkSource("invoice", spark.read.option("header", True).csv("invoice.csv")),
        SparkSource("ordered", spark.read.option("header", True).csv("customer_ordered_invoice.csv")),
    }
    
    # Import the job specification
    with open("import-spec.yaml") as spec_file:
        spec = spec_file.read()
    
    # now you have all the pieces!
    ingestion = Neo4jIngestionPlan.plan(
        spark,
        sources,
        spec,
        {"neo4jUrl": NEO4J_URL, "neo4jPassword": NEO4J_PASSWORD}
    )
    
    ingestion.ingest()
