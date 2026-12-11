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
package org.neo4j.spark.ingest.validation;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.neo4j.importer.v1.sources.Source;
import org.neo4j.importer.v1.validation.SpecificationError;
import org.neo4j.importer.v1.validation.SpecificationValidationResult;
import org.neo4j.spark.ingest.SparkSource;

class OnlySparkSourcesValidatorTest {

    private final OnlySparkSourcesValidator validator = new OnlySparkSourcesValidator();

    @Test
    void passes_with_spark_sources() throws IOException {
        try (var spark = SparkSession.builder()
                .master("local[1]")
                .appName("only-spark-sources-validator-test")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate()) {
            validator.visitSource(0, new SparkSource("a-source", spark.emptyDataFrame()));

            var builder = SpecificationValidationResult.builder();

            assertThat(validator.report(builder)).isFalse();
            assertThat(builder.build().getErrors()).isEmpty();
        }
    }

    @Test
    void fails_with_non_spark_sources() {
        validator.visitSource(0, new OtherSource("a-source", "spark"));
        validator.visitSource(1, new OtherSource("another-source", "bigquery"));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(
                        new SpecificationError(
                                "$.sources[0]",
                                "SPIN-001",
                                "Source \"a-source\" is of unsupported type \"spark\": only Spark sources are supported"),
                        new SpecificationError(
                                "$.sources[1]",
                                "SPIN-001",
                                "Source \"another-source\" is of unsupported type \"bigquery\": only Spark sources are supported"));
    }

    private record OtherSource(String name, String type) implements Source {

        @Override
        public String getType() {
            return type;
        }

        @Override
        public String getName() {
            return name;
        }
    }
}
