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

/**
 * The connector rewrites custom queries: it parses them with the Cypher-DSL
 * parser and renders them back inside a `CALL () { ... }` subquery. That parser
 * does not understand Cypher 25 syntax yet. When it meets one of the new
 * clauses, it silently stops parsing and keeps only the part it understood -
 * which can change the meaning of the query (everything after a top-level
 * `NEXT` is dropped, and the first stage runs on its own).
 *
 * This guard prevents that in two steps, both driven by `guard`:
 *
 *  1. before the rewrite: does the query text use one of the unsupported
 *     clauses? Words that are glued to `:`, `.`, `` ` `` or `$` are
 *     identifiers, not clauses: `[:NEXT]` is a relationship type, `n.next` a
 *     property, `` `next` `` an escaped name, `$next` a parameter. Words
 *     inside string literals and comments do not count either.
 *
 *  2. after the rewrite: is the clause still there? A clause that
 *     was present in the original query but is missing from the rewritten one
 *     was dropped by the parser - so the query must not be run. This step is
 *     what keeps queries that merely *use the words as names* working: those
 *     words survive the rewrite untouched, so nothing is reported.
 */
private[cypher] object Cypher25SyntaxGuard {

  // The unsupported Cypher 25 clauses. The lookbehind skips words that are
  // glued to ':', '.', '`' or '$', because those are identifiers, not clauses.
  private val Pattern =
    """(?i)\b(?<![:.`$])(FILTER|LET|NEXT|FOR|REPEATABLE\s+ELEMENTS|DIFFERENT\s+RELATIONSHIPS)\b""".r

  /**
   * Runs `rewrite`, then makes sure it did not run away from `original`:
   *
   *  - a parser error about one of the unsupported clauses is reported with
   *    the user-facing `unsupported` message
   *  - a clause that `original` had and the rewritten text lost is reported
   *    the same way
   *
   * @param original the query before the rewrite
   * @param rewrite  the rewrite itself, run lazily
   * @param rendered turns the rewrite's result into the rewritten query text
   */
  def guard[T](original: String)(rewrite: => T)(rendered: T => String): T = {
    val expected = count(original)
    if (expected.isEmpty) {
      rewrite
    } else {
      val result =
        try rewrite
        catch {
          case e: Exception if mentions(e, expected.keySet) =>
            throw unsupported(expected.keySet, e)
        }
      val actual = count(rendered(result))
      val lost = expected.filter { case (clause, times) =>
        times > actual.getOrElse(clause, 0)
      }.keySet
      if (lost.nonEmpty) throw unsupported(lost)
      result
    }
  }

  /** True when a parser error message mentions one of the clauses.
    * Multi-word clauses like DIFFERENT RELATIONSHIPS can show up in an error
    * as just their first word ('Invalid input 'DIFFERENT''), so any word of
    * the clause counts.
    */
  private def mentions(error: Throwable, clauses: Set[String]): Boolean = {
    Option(error.getMessage).exists { message =>
      val words = message.toUpperCase.split("\\W+").toSet
      clauses.exists(clause => clause.split("\\s+").exists(words.contains))
    }
  }

  private def unsupported(clauses: Set[String], cause: Throwable = null): IllegalArgumentException = {
    val error = new IllegalArgumentException(
      s"""Your query uses Cypher 25 syntax (${clauses.mkString(", ")}) that this connector cannot process yet.
         |The connector rewrites custom queries before sending them to Neo4j, and its parser
         |silently drops these clauses, which would change the meaning of your query.
         |Please rewrite the query using Cypher 5 equivalents instead:
         |  FILTER  -> WHERE
         |  LET     -> WITH ... AS
         |  NEXT    -> WITH ... AS
         |  FOR     -> UNWIND ... AS
         |or check the connector documentation for Cypher 25 support.""".stripMargin
    )
    if (cause != null) error.initCause(cause)
    error
  }

  /** Counts how often each unsupported clause appears in the query text. */
  private def count(query: String): Map[String, Int] = {
    val blanked = blankOutStringsAndComments(query)
    Pattern.findAllMatchIn(blanked)
      .map(m => m.group(1).toUpperCase.replaceAll("\\s+", " "))
      .toSeq
      .groupBy(identity)
      .map { case (clause, occurrences) => clause -> occurrences.size }
  }

  /**
   * Returns the query with everything inside strings ('...', "...", `...`)
   * and comments (// ... and /* ... */) replaced by spaces. What is left is
   * only query structure - keywords and identifiers - which is all the
   * clause search needs to look at.
   */
  private def blankOutStringsAndComments(query: String): String = {
    val chars = query.toCharArray
    var i = 0
    var quote = ' ' // the quote character we are inside of, ' ' = none

    while (i < chars.length) {
      val c = chars(i)
      if (quote != ' ') { // inside a string or a `name`
        chars(i) = ' '
        if (c == '\\') { // escaped character, like \" or \'
          if (i + 1 < chars.length) chars(i + 1) = ' '
          i += 2
        } else if (c == quote && i + 1 < chars.length && chars(i + 1) == quote) {
          chars(i + 1) = ' ' // doubled quote, like 'it''s'
          i += 2
        } else {
          if (c == quote) quote = ' ' // the string ends here
          i += 1
        }
      } else if (c == '/' && i + 1 < chars.length && chars(i + 1) == '/') {
        while (i < chars.length && chars(i) != '\n') { // line comment
          chars(i) = ' '
          i += 1
        }
      } else if (c == '/' && i + 1 < chars.length && chars(i + 1) == '*') {
        chars(i) = ' '
        chars(i + 1) = ' '
        i += 2
        while (
          i < chars.length // block comment
          && !(chars(i) == '*' && i + 1 < chars.length && chars(i + 1) == '/')
        ) {
          chars(i) = ' '
          i += 1
        }
        if (i < chars.length) { // blank the closing */
          chars(i) = ' '
          chars(i + 1) = ' '
          i += 2
        }
      } else if (c == '\'' || c == '"' || c == '`') {
        quote = c // a string or `name` starts here
        chars(i) = ' '
        i += 1
      } else {
        i += 1
      }
    }
    new String(chars)
  }
}
