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

import org.apache.spark.sql.Row
import org.apache.spark.sql.SaveMode
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Assume
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import org.neo4j.caniuse.CanIUse
import org.neo4j.caniuse.Dbms
import org.neo4j.driver.Session
import org.neo4j.driver.SessionConfig
import org.neo4j.driver.exceptions.ClientException

import java.util.Arrays

@RunWith(classOf[Parameterized])
class CompositeDatabaseIT(val withCall: Boolean) extends SparkConnectorScalaSuiteIT {

  private val driver = SparkConnectorScalaSuiteIT.driver

  @Before
  def skipNeo4jVersions(): Unit = {
    Assume.assumeTrue(
      CanIUse.INSTANCE.canIUse(Dbms.INSTANCE.compositeDatabases()).withNeo4j(SparkConnectorScalaSuiteIT.neo4j)
    )
  }

  @Test
  def compositeDatabaseRead(): Unit = {
    try {
      createCompositeDatabase()
      withSession("db0")(_.run("CREATE (:Person {name: 'Alice'})").consume())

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

      val directResult = withSession("compositeDb")(_.run(query).list())
      assertEquals("Alice", directResult.get(0).get("name").asString())

      if (withCall) {
        val result = readCompositeDatabase(query)
        assertEquals("Alice", result.get(0).getAs[String]("name"))
      } else {
        val exception = assertThrows(classOf[IllegalArgumentException], () => readCompositeDatabase(query))
        assertTrue(exception.getMessage.contains("USE clause must be either the first clause"))
      }
    } finally {
      dropCompositeDatabase()
    }
  }

  @Test
  def compositeDatabaseWrite(): Unit = {
    try {
      createCompositeDatabase()

      val query = if (withCall) {
        """CALL {
          |  USE compositeDb.data
          |  CREATE (:Person {name: 'Alice'})
          |}
          |""".stripMargin
      } else {
        """USE compositeDb.data
          |CREATE (:Person {name: 'Alice'})
          |""".stripMargin
      }

      withSession("compositeDb")(_.run(query).consume())
      val directResult = withSession("db0")(_.run("MATCH (p:Person) RETURN p.name AS name").list())
      assertEquals("Alice", directResult.get(0).get("name").asString())

      if (withCall) {
        val exception = assertThrows(classOf[ClientException], () => writeCompositeDatabase(query))
        assertTrue(exception.getMessage.contains("Transaction operations are not supported on composite databases"))
      } else {
        val exception = assertThrows(classOf[IllegalArgumentException], () => writeCompositeDatabase(query))
        assertTrue(exception.getMessage.contains("USE clause must be either the first clause"))
      }
    } finally {
      dropCompositeDatabase()
    }
  }

  private def readCompositeDatabase(query: String): java.util.List[Row] =
    SparkConnectorScalaSuiteIT.ss.read.format(classOf[DataSource].getName)
      .option("url", SparkConnectorScalaSuiteIT.server.getBoltUrl)
      .option("database", "compositeDb")
      .option("query", query)
      .load()
      .collectAsList()

  private def writeCompositeDatabase(query: String): Unit =
    SparkConnectorScalaSuiteIT.ss.sql("SELECT 1 AS value")
      .write.format(classOf[DataSource].getName)
      .mode(SaveMode.Append)
      .option("url", SparkConnectorScalaSuiteIT.server.getBoltUrl)
      .option("database", "compositeDb")
      .option("query", query)
      .save()

  private def createCompositeDatabase(): Unit = {
    runSystemQuery("CREATE OR REPLACE DATABASE db0 WAIT 30 seconds")
    runSystemQuery("CREATE COMPOSITE DATABASE compositeDb IF NOT EXISTS")
    runSystemQuery("CREATE ALIAS compositeDb.data FOR DATABASE db0")
  }

  private def dropCompositeDatabase(): Unit = {
    runSystemQuery("DROP ALIAS compositeDb.data FOR DATABASE")
    runSystemQuery("DROP COMPOSITE DATABASE compositeDb IF EXISTS")
    runSystemQuery("DROP DATABASE db0 IF EXISTS WAIT 30 seconds")
  }

  private def runSystemQuery(query: String): Unit =
    withSession("system")(_.run(query).consume())

  private def withSession[T](database: String)(block: Session => T): T = {
    val session = driver.session(SessionConfig.forDatabase(database))
    try block(session)
    finally session.close()
  }
}

object CompositeDatabaseIT {

  @Parameterized.Parameters(name = "withCall={0}")
  def parameters(): java.util.Collection[java.lang.Boolean] =
    Arrays.asList(java.lang.Boolean.TRUE, java.lang.Boolean.FALSE)
}
