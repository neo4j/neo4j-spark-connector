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
package org.neo4j.spark.cypher

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.TestInstance.Lifecycle
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.Arguments.argumentSet
import org.junit.jupiter.params.provider.MethodSource

import java.util.stream.Stream

@TestInstance(Lifecycle.PER_CLASS)
class QueryEmbedderTest {

  private val embedder = new QueryEmbedder()

  @ParameterizedTest
  @MethodSource(Array("embed_read_cases"))
  def embeds_user_defined_query(query: String, scriptResult: String, expected: String): Unit = {
    val result = embedder.embedRead(query, scriptResult).build().getCypher

    assertThat(result).isEqualTo(expected)
  }

  @ParameterizedTest
  @MethodSource(Array("embed_write_cases"))
  def embeds_user_defined_write_query(query: String, scriptResult: String, expected: String): Unit = {
    val result = embedder.embedWrite(query, "events", "event", scriptResult).build().getCypher

    assertThat(result).isEqualTo(expected)
  }

  @ParameterizedTest
  @MethodSource(Array("cypher25_rejected_read_cases"))
  def rejects_cypher25_syntax_that_the_rewrite_would_drop(query: String, expectedConstruct: String): Unit = {
    assertThatThrownBy(() => embedder.embedRead(query, ""))
      .isInstanceOf(classOf[IllegalArgumentException])
      .hasMessageContaining("Cypher 25")
      .hasMessageContaining(expectedConstruct)
  }

  @ParameterizedTest
  @MethodSource(Array("cypher25_rejected_write_cases"))
  def rejects_cypher25_syntax_on_write(query: String, expectedConstruct: String): Unit = {
    assertThatThrownBy(() => embedder.embedWrite(query, "events", "event", ""))
      .isInstanceOf(classOf[IllegalArgumentException])
      .hasMessageContaining("Cypher 25")
      .hasMessageContaining(expectedConstruct)
  }

  private def embed_read_cases(): Stream[Arguments] =
    Stream.of(
      argumentSet(
        "returns automatically aliased fields",
        "MATCH (o:Object) RETURN o.name",
        "",
        "CALL () {MATCH (o:Object) RETURN o.name AS `o.name`} RETURN `o.name`"
      ),
      argumentSet(
        "preserves return all",
        "MATCH (o:Object) RETURN *",
        "",
        "CALL () {MATCH (o:Object) RETURN *} RETURN *"
      ),
      argumentSet(
        "embeds script result prelude",
        "MATCH (o:Object) RETURN o",
        "WITH $scriptResult AS scriptResult ",
        "CALL () {WITH $scriptResult AS scriptResult MATCH (o:Object) RETURN o} RETURN o"
      ),
      argumentSet(
        "uses final return order from nested call",
        "MATCH (n) CALL (n) { RETURN 1 AS a, 2 AS b } RETURN b AS x, a AS y",
        "",
        "CALL () {MATCH (n) CALL (*) {RETURN 1 AS a, 2 AS b} RETURN b AS x, a AS y} RETURN x, y"
      ),
      argumentSet(
        "uses final return names from deeper nested call",
        "CALL { CALL { RETURN 1 AS a, 2 AS b } RETURN b AS c, a AS d } RETURN d AS x, c AS y",
        "",
        "CALL () {CALL () {CALL () {RETURN 1 AS a, 2 AS b} RETURN b AS c, a AS d} RETURN d AS x, c AS y} RETURN x, y"
      ),
      argumentSet(
        "preserves order after asterisk",
        "WITH 42 as y RETURN *, y AS x",
        "",
        "CALL () {WITH 42 AS y RETURN *, y AS x} RETURN *, x"
      ),
      argumentSet(
        "allows NEXT as relationship type",
        "MATCH (a)-[:NEXT]->(b) RETURN b",
        "",
        "CALL () {MATCH (a)-[:NEXT]->(b) RETURN b} RETURN b"
      ),
      argumentSet(
        "allows NEXT as property and alias",
        "MATCH (n) RETURN n.next AS next",
        "",
        "CALL () {MATCH (n) RETURN n.next AS next} RETURN next"
      ),
      argumentSet(
        "allows NEXT inside string literal",
        "MATCH (n) WHERE n.note = 'use NEXT here' RETURN n",
        "",
        "CALL () {MATCH (n) WHERE n.note = 'use NEXT here' RETURN n} RETURN n"
      ),
      argumentSet(
        "allows FILTER inside line comment",
        "MATCH (n) // FILTER is fine in comments\nRETURN n",
        "",
        "CALL () {MATCH (n) RETURN n} RETURN n"
      ),
      argumentSet(
        "allows FILTER as parameter name",
        "MATCH (n) WHERE n.x = $filter RETURN n",
        "",
        "CALL () {MATCH (n) WHERE n.x = $filter RETURN n} RETURN n"
      ),
      argumentSet(
        "allows FILTER as label",
        "MATCH (n:Filter) RETURN n",
        "",
        "CALL () {MATCH (n:Filter) RETURN n} RETURN n"
      )
    )

  private def cypher25_rejected_read_cases(): Stream[Arguments] =
    Stream.of(
      argumentSet(
        "rejects FILTER",
        "MATCH (n:Host) FILTER n.ip = '1' RETURN n.ip AS ip",
        "FILTER"
      ),
      argumentSet(
        "rejects LET",
        "MATCH (n:Host) LET x = n.ip RETURN x",
        "LET"
      ),
      argumentSet(
        "rejects top level NEXT",
        "MATCH (n) RETURN n.a AS a NEXT FILTER a > 1 RETURN a",
        "NEXT"
      ),
      argumentSet(
        "rejects NEXT inside CALL subquery",
        "MATCH (n) CALL (n) { RETURN n.a AS a NEXT FILTER a > 1 RETURN a } RETURN a",
        "NEXT"
      ),
      argumentSet(
        "rejects FOR",
        "FOR ip IN ['a', 'b'] MATCH (h:Host {ip: ip}) RETURN h.ip AS ip",
        "FOR"
      ),
      argumentSet(
        "rejects DIFFERENT RELATIONSHIPS",
        "MATCH (h:Host)-[r:KNOWS]->(h2:Host) DIFFERENT RELATIONSHIPS RETURN h.ip",
        "DIFFERENT RELATIONSHIPS"
      ),
      argumentSet(
        "rejects REPEATABLE ELEMENTS",
        "MATCH REPEATABLE ELEMENTS (h:Host)-[r:KNOWS]->(h2:Host) RETURN h.ip",
        "REPEATABLE ELEMENTS"
      )
    )

  private def cypher25_rejected_write_cases(): Stream[Arguments] =
    Stream.of(
      argumentSet(
        "rejects NEXT on write",
        "CREATE (n:RejectedWrite {ip: event.ip}) NEXT SET n.done = true",
        "NEXT"
      )
    )

  private def embed_write_cases(): Stream[Arguments] =
    Stream.of(
      argumentSet(
        "embeds write query",
        "CREATE (:EmbeddedWriteBasic {name: event.name})",
        "",
        "UNWIND $events AS event CALL (event) {CREATE (:`EmbeddedWriteBasic` {name: event.name})}"
      ),
      argumentSet(
        "embeds script result prelude",
        "CREATE (:EmbeddedWriteScript {name: event.name, suffix: scriptResult[0].suffix})",
        "WITH $scriptResult AS scriptResult ",
        "UNWIND $events AS event CALL (event) {WITH $scriptResult AS scriptResult CREATE (:`EmbeddedWriteScript` {name: event.name, suffix: scriptResult[0].suffix})}"
      ),
      argumentSet(
        "embeds nested call",
        "CREATE (n:EmbeddedWriteNested {name: event.name}) CALL (n) { SET n.nested = true } SET n.after = true",
        "",
        "UNWIND $events AS event CALL (event) {CREATE (n:`EmbeddedWriteNested` {name: event.name}) CALL (*) {SET n.nested = true} SET n.after = true}"
      ),
      argumentSet(
        "embeds skip and limit",
        "UNWIND event.values AS value WITH value ORDER BY value SKIP 1 LIMIT 1 CREATE (:EmbeddedWriteSkipLimit {value: value})",
        "",
        "UNWIND $events AS event CALL (event) {UNWIND event.values AS value WITH value ORDER BY value ASC SKIP 1 LIMIT 1 CREATE (:`EmbeddedWriteSkipLimit` {value: value})}"
      ),
      argumentSet(
        "allows NEXT as property on write",
        "CREATE (n:EmbeddedWriteNext {next: event.next})",
        "",
        "UNWIND $events AS event CALL (event) {CREATE (n:`EmbeddedWriteNext` {next: event.next})}"
      )
    )
}
