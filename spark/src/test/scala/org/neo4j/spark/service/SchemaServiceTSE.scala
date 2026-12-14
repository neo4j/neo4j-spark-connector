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
package org.neo4j.spark.service

import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.neo4j.driver.TransactionContext
import org.neo4j.spark.converter.CypherToSparkTypeConverter
import org.neo4j.spark.testsupport.Closeables.use
import org.neo4j.spark.testsupport.SparkConnectorScalaBaseTSE
import org.neo4j.spark.testsupport.SparkConnectorScalaSuiteIT
import org.neo4j.spark.testsupport.SparkConnectorScalaSuiteIT.neo4j
import org.neo4j.spark.util.DriverCache
import org.neo4j.spark.util.Neo4jOptions
import org.neo4j.spark.util.Neo4jUtil
import org.neo4j.spark.util.QueryType

class SchemaServiceTSE extends SparkConnectorScalaBaseTSE {

  @BeforeEach
  def beforeEach(): Unit = {
    use(SparkConnectorScalaSuiteIT.session("system")) {
      session =>
        session.run("CREATE OR REPLACE DATABASE neo4j WAIT 30 seconds")
          .consume()
    }
  }

  @Test
  def testGetSchemaFromNodeBoolean(): Unit = {
    initTest("CREATE (p:Person {is_hero: true})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("is_hero", DataTypes.BooleanType))), schema)
  }

  @Test
  def testGetSchemaFromNodeString(): Unit = {
    initTest("CREATE (p:Person {name: 'John'})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("name", DataTypes.StringType))), schema)
  }

  @Test
  def testGetSchemaFromNodeLong(): Unit = {
    initTest("CREATE (p:Person {age: 93})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("age", DataTypes.LongType))), schema)
  }

  @Test
  def testGetSchemaFromNodeDouble(): Unit = {
    initTest("CREATE (p:Person {ratio: 43.120})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("ratio", DataTypes.DoubleType))), schema)
  }

  @Test
  def testGetSchemaFromNodePoint2D(): Unit = {
    initTest("CREATE (p:Person {location: point({x: 12.32, y: 49.32})})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("location", CypherToSparkTypeConverter.pointType))), schema)
  }

  @Test
  def testGetSchemaFromDate(): Unit = {
    initTest("CREATE (p:Person {born_on: date('1998-01-05')})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("born_on", DataTypes.DateType))), schema)
  }

  @Test
  def testGetSchemaFromDateTime(): Unit = {
    initTest("CREATE (p:Person {arrived_at: datetime('1998-01-05')})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("arrived_at", DataTypes.TimestampType))), schema)
  }

  @Test
  def testGetSchemaFromTime(): Unit = {
    initTest("CREATE (p:Person {arrived_at: time('125035.556+0100')})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("arrived_at", CypherToSparkTypeConverter.timeType))), schema)
  }

  @Test
  def testGetSchemaFromStringArray(): Unit = {
    initTest("CREATE (p:Person {names: ['John', 'Doe']})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(
      getExpectedStructType(Seq(StructField("names", DataTypes.createArrayType(DataTypes.StringType)))),
      schema
    )
  }

  @Test
  def testGetSchemaFromDateArray(): Unit = {
    initTest("CREATE (p:Person {names: [date('2019-11-19'), date('2019-11-20')]})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(
      getExpectedStructType(Seq(StructField("names", DataTypes.createArrayType(DataTypes.DateType)))),
      schema
    )
  }

  @Test
  def testGetSchemaFromTimestampArray(): Unit = {
    initTest("CREATE (p:Person {dates: [datetime('2019-11-19'), datetime('2019-11-20')]})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(
      getExpectedStructType(Seq(StructField("dates", DataTypes.createArrayType(DataTypes.TimestampType)))),
      schema
    )
  }

  @Test
  def testGetSchemaFromTimeArray(): Unit = {
    initTest("CREATE (p:Person {dates: [time('125035.556+0100'), time('125125.556+0100')]})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(
      getExpectedStructType(Seq(StructField("dates", DataTypes.createArrayType(CypherToSparkTypeConverter.timeType)))),
      schema
    )
  }

  @Test
  def testGetSchemaFromIntegerArray(): Unit = {
    initTest("CREATE (p:Person {ages: [42, 101]})")
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(getExpectedStructType(Seq(StructField("ages", DataTypes.createArrayType(DataTypes.LongType)))), schema)
  }

  @Test
  def testGetSchemaFromMultipleNodes(): Unit = {
    initTest(
      """
      CREATE (p1:Person {age: 31, name: 'Jane Doe'}),
        (p2:Person {name: 'John Doe', age: 33, location: null}),
        (p3:Person {age: 25, location: point({latitude: 12.12, longitude: 31.13})})
    """
    )
    val options = Map(QueryType.LABELS.toString.toLowerCase -> "Person")
    val schema = getSchema(options)

    assertEquals(
      getExpectedStructType(Seq(
        StructField("age", DataTypes.LongType),
        StructField("location", CypherToSparkTypeConverter.pointType),
        StructField("name", DataTypes.StringType)
      )),
      schema
    )
  }

  @Test
  def testGetSchemaFromEmptyArray(): Unit = {
    initTest("CREATE (:Typed {id: 1, arr: []}), (:Typed {id: 2, arr: []})")
    val options = Map(
      QueryType.QUERY.toString.toLowerCase -> "MATCH (t:Typed) RETURN t.id AS id, t.arr AS arr ORDER BY id"
    )

    val wantFields = Seq(
      StructField("id", DataTypes.LongType),
      StructField("arr", DataTypes.createArrayType(DataTypes.StringType))
    )

    val gotSchema = getSchema(options)

    assertEquals(StructType(wantFields), gotSchema)
  }

  @Test
  def testGetSchemaFromMixedArraysOneEmpty(): Unit = {
    initTest("CREATE (:Typed {id: 1, arr: []}), (:Typed {id: 2, arr: [1, 2, 3]})")
    val options = Map(
      QueryType.QUERY.toString.toLowerCase -> "MATCH (t:Typed) RETURN t.id AS id, t.arr AS arr ORDER BY id"
    )

    val wantFields = Seq(
      StructField("id", DataTypes.LongType),
      StructField("arr", DataTypes.createArrayType(DataTypes.LongType))
    )

    val gotSchema = getSchema(options)

    assertEquals(StructType(wantFields), gotSchema)
  }

  @Test
  def testValidateQueryUsesCypherVersionWhenDefaultLanguageIsCypher5(): Unit = {
    // Cypher 25 and DEFAULT LANGUAGE are not available on Neo4j 5.x
    assumeTrue(neo4j.getCypherVersions.contains("25"), "Neo4j server does not support Cypher 25")
    use(SparkConnectorScalaSuiteIT.session("system")) {
      session =>
        session.run("CREATE OR REPLACE DATABASE neo4j DEFAULT LANGUAGE CYPHER 5 WAIT 30 seconds")
          .consume()
    }
    initTest("CREATE (:Host {ip: '10.0.0.1'})")
    val neo4jOptions = new Neo4jOptions(Map(
      Neo4jOptions.URL -> SparkConnectorScalaSuiteIT.server.getBoltUrl,
      Neo4jOptions.CYPHER_VERSION -> "25"
    ))
    val driverCache = new DriverCache(neo4jOptions.connection)
    val schemaService = new SchemaService(neo4j, neo4jOptions, driverCache)
    try {
      // Cypher 25 only: fails under the database default (Cypher 5) unless the EXPLAIN carries the preamble
      val error = schemaService.validateQuery(
        "MATCH (n:Host) LET x = n.ip RETURN x",
        new java.util.HashMap[String, AnyRef]()
      )
      assertEquals("", error)
    } finally {
      schemaService.close()
      driverCache.close()
    }
  }

  private def getExpectedStructType(structFields: Seq[StructField]): StructType = {
    val additionalFields: Seq[StructField] = Seq(
      StructField(Neo4jUtil.INTERNAL_LABELS_FIELD, DataTypes.createArrayType(DataTypes.StringType), nullable = true),
      StructField(Neo4jUtil.INTERNAL_ID_FIELD, DataTypes.StringType, nullable = false)
    )
    StructType(structFields.concat(additionalFields).reverse)
  }

  private def initTest(query: String): Unit = {
    SparkConnectorScalaSuiteIT.session()
      .executeWrite((tx: TransactionContext) => tx.run(query).consume())
  }

  private def getSchema(options: Map[String, String]): StructType = {
    val neo4jOptions: Neo4jOptions =
      new Neo4jOptions(options + (Neo4jOptions.URL -> SparkConnectorScalaSuiteIT.server.getBoltUrl))

    val driverCache = new DriverCache(neo4jOptions.connection)
    val schemaService: SchemaService = new SchemaService(neo4j, neo4jOptions, driverCache)

    val schema: StructType = schemaService.struct()
    schemaService.close()
    driverCache.close()

    schema
  }
}
