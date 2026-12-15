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

import org.apache.spark.sql.SaveMode
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatExceptionOfType
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.neo4j.cypherdsl.parser.UnsupportedCypherException
import org.neo4j.driver.QueryConfig
import org.neo4j.driver.exceptions.ClientException
import org.neo4j.spark.testsupport.Neo4jExtensions.DriverExtensions
import org.neo4j.spark.testsupport.SparkConnectorScalaSuiteIT

class CompositeDatabaseIT extends SparkConnectorScalaSuiteIT {

  private val driver = SparkConnectorScalaSuiteIT.driver

  @ParameterizedTest(name = "withCall={0}")
  @ValueSource(booleans = Array(true, false))
  def rejects_composite_database_query_that_neo4j_accepts(withCall: Boolean): Unit = {
    try {
      driver.createOrReplaceDatabase("db0")
      runSystemQuery("CREATE COMPOSITE DATABASE compositeDb IF NOT EXISTS")
      runSystemQuery("CREATE ALIAS compositeDb.data FOR DATABASE db0")
      driver.executableQuery("CREATE (:Person {name: 'Alice'})")
        .withConfig(QueryConfig.builder().withDatabase("db0").build())
        .execute()

      val query = if (withCall) {
        """CALL {
          |  USE compositeDb.data
          |  MATCH (p:Person)
          |  RETURN p.name AS name
          |}
          |RETURN name
          |""".stripMargin
      } else {
        """USE compositeDb.data
          |MATCH (p:Person)
          |RETURN p.name AS name
          |""".stripMargin
      }

      val directResult = driver.executableQuery(query)
        .withConfig(QueryConfig.builder().withDatabase("compositeDb").build())
        .execute()
        .records()
      assertThat(directResult.get(0).get("name").asString()).isEqualTo("Alice")

      assertThatExceptionOfType(classOf[UnsupportedCypherException])
        .isThrownBy(() =>
          SparkConnectorScalaSuiteIT.ss.read.format(classOf[DataSource].getName)
            .option("url", SparkConnectorScalaSuiteIT.server.getBoltUrl)
            .option("database", "compositeDb")
            .option("query", query)
            .load()
        )
        .withMessageContaining("You used one Cypher construct not yet supported by the Cypher-DSL")
    } finally {
      runSystemQuery("DROP ALIAS compositeDb.data FOR DATABASE")
      runSystemQuery("DROP COMPOSITE DATABASE compositeDb IF EXISTS")
      driver.dropDatabase("db0")
    }
  }

  @ParameterizedTest(name = "withCall={0}")
  @ValueSource(booleans = Array(true, false))
  def rejects_composite_database_write_query_that_neo4j_accepts(withCall: Boolean): Unit = {
    try {
      driver.createOrReplaceDatabase("db0")
      runSystemQuery("CREATE COMPOSITE DATABASE compositeDb IF NOT EXISTS")
      runSystemQuery("CREATE ALIAS compositeDb.data FOR DATABASE db0")

      val query = if (withCall) {
        """CALL () {
          |  USE compositeDb.data
          |  CREATE (:Person {name: 'Alice'})
          |}
          |""".stripMargin
      } else {
        """USE compositeDb.data
          |CREATE (:Person {name: 'Alice'})
          |""".stripMargin
      }

      driver.executableQuery(query)
        .withConfig(QueryConfig.builder().withDatabase("compositeDb").build())
        .execute()
      val directResult = driver.executableQuery("MATCH (p:Person) RETURN p.name AS name")
        .withConfig(QueryConfig.builder().withDatabase("db0").build())
        .execute()
        .records()
      assertThat(directResult.get(0).get("name").asString()).isEqualTo("Alice")

      val thrown = catchThrowable(() =>
        SparkConnectorScalaSuiteIT.ss.sql("SELECT 1 AS value")
          .write.format(classOf[DataSource].getName)
          .mode(SaveMode.Append)
          .option("url", SparkConnectorScalaSuiteIT.server.getBoltUrl)
          .option("database", "compositeDb")
          .option("query", query)
          .save()
      )
      if (withCall) {
        assertThat(thrown).isInstanceOf(classOf[ClientException])
        assertThat(thrown).hasMessageContaining("Transaction operations are not supported on composite databases")
      } else {
        assertThat(thrown).isInstanceOf(classOf[IllegalArgumentException])
        assertThat(thrown).hasMessageContaining("USE clause must be either the first clause")
      }
    } finally {
      runSystemQuery("DROP ALIAS compositeDb.data FOR DATABASE")
      runSystemQuery("DROP COMPOSITE DATABASE compositeDb IF EXISTS")
      driver.dropDatabase("db0")
    }
  }

  private def runSystemQuery(query: String): Unit = {
    driver.executableQuery(query)
      .withConfig(QueryConfig.builder().withDatabase("system").build())
      .execute()
    ()
  }
}
