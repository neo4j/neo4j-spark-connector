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

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.neo4j.importer.v1.Configuration;
import org.neo4j.importer.v1.validation.SpecificationError;
import org.neo4j.importer.v1.validation.SpecificationValidationResult;

class UrlConfigurationValidatorTest {

    private final MandatoryUrlSettingValidator validator = new MandatoryUrlSettingValidator();

    @Test
    void passes_with_url() {
        validator.visitConfiguration(new Configuration(Map.of("url", "neo4j://localhost:7687")));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isFalse();
        assertThat(builder.build().getErrors()).isEmpty();
    }

    @Test
    void fails_without_url() {
        validator.visitConfiguration(new Configuration(Map.of("workers", 1)));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(new SpecificationError(
                        "$.config.url", "SPIN-005", "Must specify 'url' targeting a Neo4j instance in your config"));
    }

    @Test
    void fails_with_non_string_url() {
        validator.visitConfiguration(new Configuration(Map.of("url", 42)));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(new SpecificationError(
                        "$.config.url", "SPIN-005", "Must specify 'url' targeting a Neo4j instance in your config"));
    }
}
