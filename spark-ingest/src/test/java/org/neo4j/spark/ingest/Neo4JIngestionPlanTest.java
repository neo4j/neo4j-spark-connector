package org.neo4j.spark.ingest;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.importer.v1.validation.SpecificationException;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.neo4j.Neo4jContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class Neo4JIngestionPlanTest {
    private static final String NEO4J_TEST_IMAGE =
        System.getenv().getOrDefault("NEO4J_TEST_IMAGE", "neo4j:2026-enterprise");

    @Container
    private static final Neo4jContainer NEO4J = new Neo4jContainer(
        DockerImageName.parse(NEO4J_TEST_IMAGE).asCompatibleSubstituteFor("neo4j"))
        .withAdminPassword("password")
        .withEnv("NEO4J_ACCEPT_LICENSE_AGREEMENT", "yes");

    private static SparkSession spark;
    private static Driver driver;

    @BeforeAll
    static void ingestData() throws SpecificationException, IOException {
        driver = GraphDatabase.driver(
            NEO4J.getBoltUrl(), AuthTokens.basic("neo4j", NEO4J.getAdminPassword()));

        spark = SparkSession.builder()
            .master("local[*]")
            .appName("spark-ingest-smoke-test")
            .config("spark.ui.enabled", "false")
            .getOrCreate();

        Set<SparkSource> sources = Set.of(
            new SparkSource("customer", sparkCsvRead("customer")),
            new SparkSource("invoice", sparkCsvRead("invoice")),
            new SparkSource("sku", sparkCsvRead("sku")),
            new SparkSource("fruit", sparkCsvRead("fruit")),
            new SparkSource("ordered", sparkCsvRead("customer_ordered_invoice")),
            new SparkSource("has", sparkCsvRead("invoice_contains_sku")),
            new SparkSource("typed", sparkCsvRead("sku_of_type_fruit")));

        Map<String, String> connectorOptions = new HashMap<>();
        connectorOptions.put("workers", "4");
        connectorOptions.put("url", NEO4J.getBoltUrl());
        connectorOptions.put("authentication.type", "basic");
        connectorOptions.put("authentication.basic.username", "neo4j");
        connectorOptions.put("authentication.basic.password", NEO4J.getAdminPassword());
        connectorOptions.put("batch.size", "15");

        try (var importSpecFile = Objects.requireNonNull(
            Neo4JIngestionPlanTest.class.getResourceAsStream("/specs/fruteria.yaml"))) {
            var spec = new String(importSpecFile.readAllBytes(), StandardCharsets.UTF_8);
            var plan = Neo4jIngestionAPI.plan(spark, sources, spec, connectorOptions);
            plan.ingest(false);
        }
    }

    @AfterAll
    static void tearDown() throws IOException {
        try {
            if (driver != null) {
                driver.close();
            }
        } finally {
            if (spark != null) {
                spark.close();
            }
        }
    }

    @ParameterizedTest(name = "(:{0}) == {1}", quoteTextArguments = false)
    @CsvSource({
        "Customer, 500",
        "Invoice, 1500",
        "Sku, 100",
        "Fruit Type, 22"
    })
    void should_ingest_nodes(String label, long expected) {
        try (var session = driver.session()) {
            var actual = session.executeRead(tx -> tx.run("MATCH (n:`" + label + "`) RETURN count(n) AS count")
                .single()
                .get("count")
                .asLong());

            assertThat(actual).isEqualTo(expected);
        }
    }

    @ParameterizedTest(name = "()-[:{0}]->() == {1}", quoteTextArguments = false)
    @CsvSource({
        "ORDERED, 1500",
        "ORDERED_BY, 1500",
        "CONTAINS, 15094",
        "OF_TYPE, 100"
    })
    void should_ingest_relationships(String type, long expected) {

        try (var session = driver.session()) {
            var actual = session.executeRead(tx -> tx.run("MATCH ()-[r:`" + type + "`]->() RETURN count(r) AS count")
                .single()
                .get("count")
                .asLong());

            assertThat(actual).isEqualTo(expected);
        }
    }

    @Test
    void should_preserve_total_amount() {
        try (var session = driver.session()) {
            var actual = session.executeRead(
                tx -> tx.run("MATCH ()-[r:CONTAINS]->() RETURN sum(toInteger(r.amount)) AS totalGoods")
                    .single()
                    .get("totalGoods")
                    .asLong());

            assertThat(actual).isEqualTo(30099L);
        }
    }

    @Test
    void should_create_expected_schema_objects() {
        try (var session = driver.session()) {
            var constraints = session.executeRead(
                tx -> tx.run("SHOW CONSTRAINTS YIELD id RETURN count(id) AS count")
                    .single()
                    .get("count")
                    .asLong());

            var indexes = session.executeRead(
                tx -> tx.run("SHOW INDEXES YIELD id RETURN count(id) AS count")
                    .single()
                    .get("count")
                    .asLong());

            var actual = constraints + indexes;

            // fresh neo4j starts with 2 indexes and key constraints create backing indexes
            assertThat(actual).isEqualTo(2L + 14L);
        }
    }

    private static Dataset<Row> sparkCsvRead(String fileName) {
        var path = Objects.requireNonNull(
                Neo4JIngestionPlanTest.class.getResource("/data/" + fileName + ".csv"))
            .getPath();
        return spark.read().option("header", true).csv(path);
    }
}
