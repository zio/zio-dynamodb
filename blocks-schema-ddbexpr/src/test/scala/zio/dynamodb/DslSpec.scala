/*
 * Copyright 2021-2026 John A. De Goes and the ZIO Contributors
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

package zio.dynamodb

import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.dsl._
// Only needed here to reference the ADT node types (DdbKeyExpr.KeyRange, DdbExpr.And) in
// isSubtype[...] assertions below — real call sites never need this, only tests that
// inspect the internal expression shape do. put/get/scan/=== etc. all come from `dsl._`
// alone, unqualified, since dsl extends DdbExprApiSyntax/DdbKeyExprSyntax/DdbExprSyntax directly.
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbKeyExpr, DdbUpdateExprInterpreter }
import zio.test._
import zio.test.Assertion._

/**
 * Exercises the single `import zio.dynamodb.blocks.schema.ddbexpr.dsl._` facade across CRUD, key
 *  expressions, condition combinators (`&&`), and update syntax in one file, proving it covers
 *  every piece a real call site needs — not just the trivial single-predicate case. Other specs
 *  in this module import `DdbExprApi._`, `DdbKeyExpr._`, and `DdbExpr._` separately; `dsl._`
 *  is purely a convenience over the same three. Note `put`/`get`/`scan` etc. are callable
 *  unqualified (no `DdbExprApi.` prefix needed) since `dsl` mixes their defining trait in
 *  directly.
 */
object DslSpec extends ZIOSpecDefault {

  // ── Models ───────────────────────────────────────────────────────────────────

  private sealed trait Priority
  private object Priority {
    case object Low  extends Priority
    case object High extends Priority
    implicit val schema: Schema[Priority] = Schema.derived
  }

  private case class Ticket(id: String, score: Int, priority: Priority)
  private object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket]  = Schema.derived
    val id: Lens[Ticket, String]         = $(_.id)
    val score: Lens[Ticket, Int]         = $(_.score)
    val priority: Lens[Ticket, Priority] = $(_.priority)
  }

  private def run[A](q: DynamoDBQuery[_, A]): A = DummyIOInterpreter.run(q).unsafeRun()

  private val tickets = Table[Ticket]("tickets")

  // Mirrors the docs/index.md "See it in action" snippet exactly (model names included) as a
  // compile-time check of that precise shape — a method's body is type-checked whether or not
  // it's ever called, so this fails the build if the doc's code stops compiling, without
  // needing a real AbstractInterpreter[zio.Task] (blocks-schema-ddbexpr doesn't depend on any interpreter
  // module) to actually run it.
  private sealed trait Genre
  private object Genre {
    case object Drama  extends Genre
    case object Comedy extends Genre
    implicit val schema: Schema[Genre] = Schema.derived
  }

  private final case class Movie(id: String, genre: Genre)
  private object Movie extends CompanionOptics[Movie] {
    implicit val schema: Schema[Movie] = Schema.derived
    val id: Lens[Movie, String]        = $(_.id)
    val genre: Lens[Movie, Genre]      = $(_.genre)
  }

  private val movies = Table[Movie]("movies")

  private def docsIndexExample(interpreter: AbstractInterpreter[zio.Task]) =
    for {
      _     <- interpreter.run(put(movies, Movie("m1", Genre.Drama)))
      movie <- interpreter.run(get(movies)(Movie.id.partitionKey === "m1"))
      page  <- interpreter.run(scan(movies, 20).filter(Movie.genre === Genre.Drama))
    } yield (movie, page)

  def spec = suite("dsl facade")(
    test("put/get CRUD, callable unqualified via dsl") {
      val putQuery = put(tickets, Ticket("t1", 42, Priority.High))
      val getQuery = get(tickets)(Ticket.id.partitionKey === "t1")
      assertTrue(run(putQuery) == () && run(getQuery).isEmpty)
    },
    test("partitionKey === plus sortKey > builds a KeyRange key expression (DdbKeyExpr syntax)") {
      val keyExpr = Ticket.id.partitionKey === "t1" && Ticket.score.sortKey > 10
      assert(keyExpr)(isSubtype[DdbKeyExpr.KeyRange[_, _]](anything))
    },
    // SchemaExpr && SchemaExpr resolves via ZIO Blocks' own native &&, producing a SchemaExpr —
    // it's mixing a SchemaExpr predicate with a DDB-specific one (.attributeExists) that
    // actually needs DdbExpr's SchemaExprBoolBridge to combine them into a DdbExpr.
    test("&& combinator mixing a SchemaExpr predicate with a DDB-specific one (SchemaExprBoolBridge)") {
      val cond = Ticket.score > 0 && Ticket.id.attributeExists
      assert(cond)(isSubtype[DdbExpr.And[_]](anything))
    },
    test("a High-Level get with a request parameter it doesn't support fails with UnsupportedRequestParameter") {
      val result = scala.util.Try(run(get(tickets)(Ticket.id.partitionKey === "t1").segment(1, 4)))
      assert(result.failed.get)(hasProblem[DynamoDBError.QueryBuilderError.UnsupportedRequestParameter](anything))
    },
    test("a High-Level put with a request parameter it doesn't support fails with UnsupportedRequestParameter") {
      val result =
        scala.util.Try(run(put(tickets, Ticket("t1", 42, Priority.High)).consistency(ConsistencyMode.Strong)))
      assert(result.failed.get)(hasProblem[DynamoDBError.QueryBuilderError.UnsupportedRequestParameter](anything))
    },
    test(".filter with a combined condition runs through scan") {
      val scanQuery = scan(tickets, 20).filter(Ticket.score > 0 && Ticket.priority === Priority.High)
      assertTrue(run(scanQuery).items.isEmpty)
    },
    test("update syntax (OpticUpdateOps) renders a SET action") {
      val action =
        DdbUpdateExprInterpreter.toAction(Ticket.score.set(99), Ticket.schema.deriving(DynamoDBCodecDeriver).derive)
      assertTrue(action.render.execute._2.startsWith("set"))
    }
  )
}
