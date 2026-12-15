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

import java.io.Reader;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.spark.sql.SparkSession;
import org.neo4j.importer.v1.ImportSpecificationDeserializer;
import org.neo4j.importer.v1.sources.Source;
import org.neo4j.importer.v1.validation.SpecificationException;

public final class Neo4jIngestionApi {

    private Neo4jIngestionApi() {}

    /**
     * Parses and validates an import specification against externally supplied Spark sources. Then creates a new
     * ingestion plan that can be executed.
     * <p>
     * This method only creates the logical plan for ingestion. No Spark jobs are started until
     * {@link Neo4jIngestionPlan#ingest()} is called.
     * <p>
     * This API uses Neo4j Spark Connector under the hood. The top-level {@code config} section of the specification
     * configures all instances of the connector that the ingestion plan will use. It must declare any connection
     * parameters that are required for the ingestion, such as {@code url}, {@code authentication}, {@code database}
     * and {@code batch.size}, as well as {@code workers}.
     * <p>
     * Note that the options are not limited or validated. What you pass will be bypassed to the connector itself. So
     * use with caution. E.g. do not pass node-only options or relationship-only options (unless your ingestion contains
     * only nodes or only relationships respectively). Do not pass invalid options (keys or values). For more guidance
     * on what options are available, see the documentation of the Neo4j Spark Connector.
     *
     * @param spark   the Spark session that owns the sources and runs the ingestion
     * @param sources sources referenced by name from the import specification
     * @param spec    the raw YAML or JSON import specification
     * @return an executable ingestion plan
     * @throws SpecificationException if the specification cannot be parsed or fails validation
     * @see <a href="https://neo4j.com/docs/spark/current/">Neo4j Spark Connector documentation</a>
     */
    public static Neo4jIngestionPlan plan(SparkSession spark, Set<SparkSource> sources, Reader spec)
            throws SpecificationException {
        return plan(spark, sources, spec, Map.of());
    }

    /**
     * Same as {@link #plan(SparkSession, Set, Reader)}, with support for variable interpolation.
     * <p>
     * Each variable is referenced as {@code $name} in the specification, including in the values of the top-level
     * {@code config} section. Variable names must start with a letter and contain only letters, digits or underscores.
     * Values must be non-null strings, numbers or booleans.
     *
     * @param spark     the Spark session that owns the sources and runs the ingestion
     * @param sources   sources referenced by name from the import specification
     * @param spec      the raw YAML or JSON import specification
     * @param variables variables referenced as {@code $name} from the specification
     * @return an executable ingestion plan
     * @throws SpecificationException if the specification cannot be parsed or fails validation
     */
    public static Neo4jIngestionPlan plan(
            SparkSession spark, Set<SparkSource> sources, Reader spec, Map<String, ?> variables)
            throws SpecificationException {
        Objects.requireNonNull(spark, "spark");
        Objects.requireNonNull(sources, "sources");
        Objects.requireNonNull(spec, "spec");
        Objects.requireNonNull(variables, "variables");

        Set<Source> externalSources = new HashSet<>(sources);

        var options = ImportSpecificationDeserializer.Options.builder().externalSources(externalSources);
        if (!variables.isEmpty()) {
            options.enableInterpolation().interpolationVariables(variables).allowInterpolationAt("$.config.*");
        }

        var importSpecification = ImportSpecificationDeserializer.deserialize(spec, options.build());

        return new Neo4jIngestionPlan(spark, importSpecification);
    }
}
