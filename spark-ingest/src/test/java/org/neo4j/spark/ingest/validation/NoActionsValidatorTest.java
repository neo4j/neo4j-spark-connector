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
import org.neo4j.importer.v1.actions.ActionStage;
import org.neo4j.importer.v1.actions.plugin.CypherAction;
import org.neo4j.importer.v1.actions.plugin.CypherExecutionMode;
import org.neo4j.importer.v1.validation.SpecificationError;
import org.neo4j.importer.v1.validation.SpecificationValidationResult;

class NoActionsValidatorTest {

    private final NoActionsValidator validator = new NoActionsValidator();

    @Test
    void passes_without_actions() {
        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isFalse();
        assertThat(builder.build().getErrors()).isEmpty();
    }

    @Test
    void fails_with_actions() {
        validator.visitAction(0, action("a-action"));
        validator.visitAction(1, action("another-action"));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(new SpecificationError("$.actions", "SPIN-003", "Actions are not supported"));
    }

    private static CypherAction action(String name) {
        return new CypherAction(true, name, ActionStage.START, "RETURN 1", CypherExecutionMode.TRANSACTION);
    }
}
