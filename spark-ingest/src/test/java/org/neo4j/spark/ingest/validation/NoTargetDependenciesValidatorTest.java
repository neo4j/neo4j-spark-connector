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

import java.util.List;
import org.junit.jupiter.api.Test;
import org.neo4j.importer.v1.targets.NodeMatchMode;
import org.neo4j.importer.v1.targets.NodeReference;
import org.neo4j.importer.v1.targets.NodeTarget;
import org.neo4j.importer.v1.targets.RelationshipTarget;
import org.neo4j.importer.v1.targets.WriteMode;
import org.neo4j.importer.v1.validation.SpecificationError;
import org.neo4j.importer.v1.validation.SpecificationValidationResult;

class NoTargetDependenciesValidatorTest {

    private final NoTargetDependenciesValidator validator = new NoTargetDependenciesValidator();

    @Test
    void passes_without_target_dependencies() {
        validator.visitNodeTarget(0, nodeTarget(List.of()));
        validator.visitRelationshipTarget(0, relationshipTarget(List.of()));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isFalse();
        assertThat(builder.build().getErrors()).isEmpty();
    }

    @Test
    void fails_with_target_dependencies() {
        validator.visitNodeTarget(0, nodeTarget(List.of("another-node")));
        validator.visitRelationshipTarget(0, relationshipTarget(List.of("a-node", "another-node")));

        var builder = SpecificationValidationResult.builder();

        assertThat(validator.report(builder)).isTrue();
        assertThat(builder.build().getErrors())
                .containsExactly(
                        new SpecificationError(
                                "$.targets.nodes[0].depends_on",
                                "SPIN-002",
                                "Explicit target dependencies are not supported yet"),
                        new SpecificationError(
                                "$.targets.relationships[0].depends_on",
                                "SPIN-002",
                                "Explicit target dependencies are not supported yet"));
    }

    private static NodeTarget nodeTarget(List<String> dependencies) {
        return new NodeTarget(
                true,
                "a-node",
                "a-source",
                dependencies,
                WriteMode.CREATE,
                List.of(),
                List.of("Person"),
                List.of(),
                null);
    }

    private static RelationshipTarget relationshipTarget(List<String> dependencies) {
        return new RelationshipTarget(
                true,
                "a-relationship",
                "a-source",
                dependencies,
                "KNOWS",
                WriteMode.CREATE,
                NodeMatchMode.MATCH,
                List.of(),
                new NodeReference("a-node"),
                new NodeReference("another-node"),
                List.of(),
                null);
    }
}
