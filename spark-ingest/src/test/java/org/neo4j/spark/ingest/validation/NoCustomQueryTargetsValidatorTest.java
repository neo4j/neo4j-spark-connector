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

import org.junit.jupiter.api.Test;
import org.neo4j.importer.v1.targets.CustomQueryTarget;
import org.neo4j.importer.v1.validation.SpecificationError;
import org.neo4j.importer.v1.validation.SpecificationValidationResult;

class NoCustomQueryTargetsValidatorTest {

    private final NoCustomQueryTargetsValidator validator = new NoCustomQueryTargetsValidator();

    @Test
    void passes_without_custom_query_targets() {
        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isFalse();
        assertThat(builder.build().getErrors()).isEmpty();
    }

    @Test
    void fails_with_custom_query_targets() {
        validator.visitCustomQueryTarget(0, new CustomQueryTarget(true, "a-query", "a-source", null, "RETURN 1"));
        validator.visitCustomQueryTarget(1, new CustomQueryTarget(true, "another-query", "a-source", null, "RETURN 2"));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(new SpecificationError(
                        "$.targets.queries", "SPIN-004", "Custom query targets are not supported"));
    }
}
