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
package org.neo4j.spark

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatExceptionOfType
import org.junit.jupiter.api.Test
import org.neo4j.cypherdsl.parser.UnsupportedCypherException
import org.neo4j.driver.QueryConfig
import org.neo4j.spark.testsupport.Neo4jExtensions.DriverExtensions
import org.neo4j.spark.testsupport.SparkConnectorScalaSuiteIT

class CompositeDatabaseIT extends SparkConnectorScalaSuiteIT {

  private val driver = SparkConnectorScalaSuiteIT.driver

  @Test
  def rejects_composite_database_query_that_neo4j_accepts(): Unit = {
    try {
      driver.createOrReplaceDatabase("conn272data")
      runSystemQuery("CREATE COMPOSITE DATABASE conn272composite IF NOT EXISTS")
      runSystemQuery("CREATE ALIAS conn272composite.fabric FOR DATABASE conn272data")
      driver.executableQuery("CREATE (:Person {name: 'Alice'})")
        .withConfig(QueryConfig.builder().withDatabase("conn272data").build())
        .execute()

      val query = """CALL {
                    |  USE conn272composite.fabric
                    |  MATCH (p:Person)
                    |  RETURN p.name AS name
                    |}
                    |RETURN name
                    |""".stripMargin
      val directResult = driver.executableQuery(query)
        .withConfig(QueryConfig.builder().withDatabase("conn272composite").build())
        .execute()
        .records()
      assertThat(directResult.get(0).get("name").asString()).isEqualTo("Alice")

      assertThatExceptionOfType(classOf[UnsupportedCypherException])
        .isThrownBy(() =>
          SparkConnectorScalaSuiteIT.ss.read.format(classOf[DataSource].getName)
            .option("url", SparkConnectorScalaSuiteIT.server.getBoltUrl)
            .option("database", "conn272composite")
            .option("query", query)
            .load()
        )
        .withMessageContaining("You used one Cypher construct not yet supported by the Cypher-DSL")
    } finally {
      runSystemQuery("DROP ALIAS conn272composite.fabric FOR DATABASE")
      runSystemQuery("DROP COMPOSITE DATABASE conn272composite IF EXISTS")
      driver.dropDatabase("conn272data")
    }
  }

  private def runSystemQuery(query: String): Unit = {
    driver.executableQuery(query)
      .withConfig(QueryConfig.builder().withDatabase("system").build())
      .execute()
    ()
  }
}
