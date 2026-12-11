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

import java.util.LinkedHashSet;
import java.util.Set;
import org.neo4j.importer.v1.targets.NodeTarget;
import org.neo4j.importer.v1.targets.RelationshipTarget;
import org.neo4j.importer.v1.targets.Target;
import org.neo4j.importer.v1.validation.SpecificationValidationResult.Builder;
import org.neo4j.importer.v1.validation.SpecificationValidator;

public class NoTargetDependenciesValidator implements SpecificationValidator {

    private static final String ERROR_CODE = "SPIN-002";

    private final Set<String> invalidTargetPaths = new LinkedHashSet<>();

    @Override
    public void visitNodeTarget(int index, NodeTarget target) {
        checkDependencies(String.format("$.targets.nodes[%d]", index), target);
    }

    @Override
    public void visitRelationshipTarget(int index, RelationshipTarget target) {
        checkDependencies(String.format("$.targets.relationships[%d]", index), target);
    }

    @Override
    public boolean report(Builder builder) {
        invalidTargetPaths.forEach(path -> builder.addError(
                String.format("%s.depends_on", path),
                ERROR_CODE,
                "Explicit target dependencies are not supported yet"));
        return !invalidTargetPaths.isEmpty();
    }

    private void checkDependencies(String path, Target target) {
        if (!target.getDependencies().isEmpty()) {
            invalidTargetPaths.add(path);
        }
    }
}
