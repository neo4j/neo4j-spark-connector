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
import org.apache.spark.sql.connector.write.PhysicalWriteInfo
import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.types.StructType
import org.assertj.core.api.Assertions.assertThatExceptionOfType
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doReturn
import org.mockito.Mockito.doThrow
import org.mockito.Mockito.mock
import org.mockito.Mockito.spy
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.mockito.Mockito.when
import org.neo4j.caniuse.Neo4j
import org.neo4j.caniuse.Neo4jDeploymentType.SELF_MANAGED
import org.neo4j.caniuse.Neo4jEdition.ENTERPRISE
import org.neo4j.caniuse.Neo4jVersion
import org.neo4j.driver.Driver
import org.neo4j.driver.Session
import org.neo4j.driver.SessionConfig
import org.neo4j.driver.exceptions.ServiceUnavailableException
import org.neo4j.spark.util.Neo4jDriverOptions
import org.neo4j.spark.util.Neo4jOptions
import org.neo4j.spark.util.ValidateConnection
import org.neo4j.spark.writer.Neo4jBatchWriter

import java.util.Collections

class DriverLifecycleTest {

  private val neo4j = new Neo4j(new Neo4jVersion(5, 26, 0), ENTERPRISE, SELF_MANAGED, Collections.emptySet())

  @Test
  def closesDriverAfterSuccessfulConnectionValidation(): Unit = {
    val driver = mock(classOf[Driver])

    ValidateConnection(optionsCreating(driver), "job-1").validate()

    verify(driver).verifyConnectivity()
    verify(driver).close()
  }

  @Test
  def closesDriverAfterFailedConnectionValidation(): Unit = {
    val driver = mock(classOf[Driver])
    doThrow(new ServiceUnavailableException("boom")).when(driver).verifyConnectivity()

    assertThatExceptionOfType(classOf[ServiceUnavailableException])
      .isThrownBy(() => ValidateConnection(optionsCreating(driver), "job-1").validate())

    verify(driver).close()
  }

  @Test
  def closesIndexAwaitDriverAndSessionsBeforeCommit(): Unit = {
    val driver = mock(classOf[Driver])
    val session = mock(classOf[Session])
    when(driver.session(any(classOf[SessionConfig]))).thenReturn(session)
    when(session.isOpen).thenReturn(true)

    val writer = new Neo4jBatchWriter(
      neo4j,
      "job-1",
      new StructType(),
      SaveMode.Append,
      optionsCreating(driver)
    )

    writer.createBatchWriterFactory(mock(classOf[PhysicalWriteInfo]))

    verify(session, times(2)).close()
    verify(driver).close()

    writer.commit(Array.empty[WriterCommitMessage])
    verify(driver, times(1)).close()
  }

  /**
   * Options whose connection hands out the given driver instead of connecting to a server.
   */
  private def optionsCreating(driver: Driver): Neo4jOptions = {
    val connection = mock(classOf[Neo4jDriverOptions])
    when(connection.createDriver()).thenReturn(driver)
    val neo4jOptions = spy(new Neo4jOptions(options))
    doReturn(connection, Nil: _*).when(neo4jOptions).connection
    neo4jOptions
  }

  private def options: Map[String, String] = Map(
    Neo4jOptions.URL -> "bolt://localhost:7687",
    "labels" -> ":Person"
  )
}
