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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

import java.io.IOException;
import java.io.StringReader;
import java.util.Set;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.neo4j.importer.v1.validation.InvalidSpecificationException;
import org.neo4j.importer.v1.validation.SpecificationError;

class Neo4jIngestionPlanTest {

    private static SparkSession spark;

    @BeforeAll
    static void setUp() {
        spark = SparkSession.builder()
                .master("local[1]")
                .appName("spark-ingestion-plan-test")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate();
    }

    @AfterAll
    static void tearDown() throws IOException {
        spark.close();
    }

    @Test
    void fails_when_spec_does_not_declare_url() {
        assertErrorCode("""
                version: '1'
                config:
                  workers: 1
                targets:
                  nodes:
                    - name: a-node
                      source: a-source
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                """, "SPIN-005");
    }

    @Test
    void fails_when_spec_does_not_declare_workers() {
        assertErrorCode("""
                version: '1'
                config:
                  url: neo4j://localhost:7687
                targets:
                  nodes:
                    - name: a-node
                      source: a-source
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                """, "SPIN-006");
    }

    @Test
    void fails_when_spec_declares_actions() {
        assertErrorCode("""
                version: '1'
                targets:
                  nodes:
                    - name: a-node
                      source: a-source
                      depends_on:
                        - another-node
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                actions:
                  - name: a-action
                    type: cypher
                    stage: start
                    query: RETURN 1
                """, "SPIN-003");
    }

    @Test
    void fails_when_spec_declares_target_dependencies() {
        assertErrorCode("""
                version: '1'
                targets:
                  nodes:
                    - name: a-node
                      source: a-source
                      depends_on:
                        - another-node
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                    - name: another-node
                      source: a-source
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                """, "SPIN-002");
    }

    @Test
    void fails_when_spec_declares_custom_query_targets() {
        assertErrorCode("""
                version: '1'
                targets:
                  nodes:
                    - name: a-node
                      source: a-source
                      labels:
                        - Person
                      properties:
                        - source_field: id
                          target_property: id
                  queries:
                    - name: a-query
                      source: a-source
                      query: RETURN 1
                """, "SPIN-004");
    }

    private static void assertErrorCode(String specContent, String errorCode) {
        var sources = Set.of(new SparkSource("a-source", spark.emptyDataFrame()));

        assertThatThrownBy(() -> Neo4jIngestionApi.plan(spark, sources, new StringReader(specContent)))
                .isInstanceOf(InvalidSpecificationException.class)
                .satisfies(error -> assertThat(((InvalidSpecificationException) error)
                                .getResult()
                                .getErrors())
                        .extracting(SpecificationError::getCode)
                        .contains(errorCode));
    }
}
