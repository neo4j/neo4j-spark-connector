/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.neo4j.spark.ingest;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.neo4j.importer.v1.ImportSpecification;
import org.neo4j.importer.v1.cypher.CypherStatements;
import org.neo4j.importer.v1.pipeline.*;
import org.neo4j.importer.v1.targets.PropertyMapping;
import org.neo4j.spark.ingest.planner.DiagonalPartitionPlanner;
import org.neo4j.spark.ingest.planner.PartitionPlanner;
import org.neo4j.spark.ingest.planner.RoundRobinPartitionPlanner;
import org.neo4j.spark.ingest.spec.SpecStringFormatter;

public class Neo4jIngestionPlan {
    private final Map<String, String> configuration;
    private final Map<String, Dataset<Row>> datasets = new HashMap<>();
    private final SparkSession spark;
    private final ImportSpecification spec;
    private final int workers;

    public static final String FORMAT = "org.neo4j.spark.DataSource";

    public Neo4jIngestionPlan(SparkSession spark, ImportSpecification spec, Map<String, String> configuration) {
        this.spark = spark;
        this.spec = spec;
        this.configuration = configuration;

        Objects.requireNonNull(
                configuration.get("url"), "Must specify 'url' targeting a Neo4j instance in your config");
        Objects.requireNonNull(configuration.get("workers"), "Must specify 'workers' in your config");
        this.workers = Integer.parseInt(configuration.get("workers"));
    }

    public void ingest() {
        ingest(false);
    }

    public void ingest(boolean isDisjoint) {
        ingest(isDisjoint, ImportPipeline.of(spec));
    }

    private void ingest(boolean isDisjoint, ImportPipeline importPipeline) {
        for (var importStep : importPipeline) {
            if (importStep instanceof SourceStep sourceStep) {
                indexSource(sourceStep);
            } else if (importStep instanceof NodeTargetStep node) {
                ingestNode(node);
            } else if (importStep instanceof RelationshipTargetStep relationship) {
                ingestRelationship(relationship, isDisjoint);
            }
        }
    }

    private void indexSource(SourceStep sourceStep) {
        var sparkSource = (SparkSource) sourceStep.source();
        datasets.put(sparkSource.getName(), sparkSource.getData());
    }

    private void ingestNode(NodeTargetStep node) {
        SparkSession.setActiveSession(spark);
        spark.sparkContext().setCallSite("Neo4j Ingestion " + SpecStringFormatter.formatNodePattern(node));

        withSchema(
                        configure(datasets.get(node.sourceName())
                                .repartition(workers)
                                .write()),
                        CypherStatements.generateNodeSchema(node))
                .mode(SpecStringFormatter.formatWriteMode(node.writeMode()))
                .format(FORMAT)
                .option("labels", SpecStringFormatter.formatLabels(node.labels()))
                .option("node.keys", SpecStringFormatter.formatKeys(node.keyProperties()))
                .save();
    }

    private void ingestRelationship(RelationshipTargetStep relationship, boolean isDisjoint) {
        SparkSession.setActiveSession(spark);
        spark.sparkContext()
                .setCallSite("Neo4j Ingestion " + SpecStringFormatter.formatRelationshipPattern(relationship));

        // note: these are arrays because we assume composite keys
        var startColumns = relationship.startNode().keyProperties().stream()
                .map(PropertyMapping::getSourceField)
                .map(functions::col)
                .toArray(Column[]::new);

        var endColumns = relationship.endNode().keyProperties().stream()
                .map(PropertyMapping::getSourceField)
                .map(functions::col)
                .toArray(Column[]::new);

        PartitionPlanner planner;

        if (isDisjoint) {
            planner = new DiagonalPartitionPlanner(
                    spark, datasets.get(relationship.sourceName()), startColumns, endColumns, workers);
        } else {
            planner = new RoundRobinPartitionPlanner(
                    spark, datasets.get(relationship.sourceName()), startColumns, endColumns, workers);
        }

        try {
            for (var wave : planner.plan()) {
                ingestRelationshipWave(planner.getWave(wave), relationship);
            }
        } finally {
            planner.unpersist();
        }
    }

    private void ingestRelationshipWave(DataFrameWriter<Row> waveWriter, RelationshipTargetStep relationship) {
        var sourceLabels =
                SpecStringFormatter.formatLabels(relationship.startNode().labels());
        var sourceKeys = SpecStringFormatter.formatKeys(relationship.startNode().keyProperties());
        var targetLabels =
                SpecStringFormatter.formatLabels(relationship.endNode().labels());
        var targetKeys = SpecStringFormatter.formatKeys(relationship.endNode().keyProperties());

        var writer = withSchema(configure(waveWriter), CypherStatements.generateRelationshipSchema(relationship))
                .mode(SpecStringFormatter.formatWriteMode(relationship.writeMode()))
                .format(FORMAT)
                .option("relationship", relationship.type())
                .option("relationship.source.labels", sourceLabels)
                .option("relationship.source.node.keys", sourceKeys)
                .option(
                        "relationship.source.save.mode",
                        SpecStringFormatter.formatNodeMatchMode(relationship.nodeMatchMode()))
                .option("relationship.target.labels", targetLabels)
                .option("relationship.target.node.keys", targetKeys)
                .option(
                        "relationship.target.save.mode",
                        SpecStringFormatter.formatNodeMatchMode(relationship.nodeMatchMode()));

        var relationshipKeys = SpecStringFormatter.formatKeys(relationship.keyProperties());
        var relationshipProperties = SpecStringFormatter.formatProperties(relationship.nonKeyProperties());

        if (!relationshipKeys.isBlank()) {
            writer = writer.option("relationship.keys", relationshipKeys);
        }

        if (!relationshipProperties.isBlank()) {
            writer = writer.option("relationship.properties", relationshipProperties);
        }

        writer.save();
    }

    private DataFrameWriter<Row> configure(DataFrameWriter<Row> writer) {
        for (var opt : this.configuration.keySet()) {
            writer = writer.option(opt, this.configuration.get(opt));
        }
        return writer;
    }

    private static DataFrameWriter<Row> withSchema(DataFrameWriter<Row> writer, List<String> statements) {
        for (int i = 0; i < statements.size(); i++) {
            writer = writer.option("script." + i, statements.get(i));
        }
        return writer;
    }
}
