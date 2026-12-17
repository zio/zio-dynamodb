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

import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbKeyExpr, DdbKeyExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._

object DdbKeyExprSpec extends ZIOSpecDefault {

  // ── Models ───────────────────────────────────────────────────────────────────

  private case class Ticket(id: String, score: Int, name: String)
  private object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket] = Schema.derived
    val id: Lens[Ticket, String]        = $(_.id)
    val score: Lens[Ticket, Int]        = $(_.score)
    val name: Lens[Ticket, String]      = $(_.name)
  }

  // ── Helpers ──────────────────────────────────────────────────────────────────

  private def render(kce: KeyConditionExpr[_]): String = kce.render.execute._2

  private def interpret[S](expr: DdbKeyExpr[S])(implicit
    schema: Schema[S]
  ): Either[DynamoDBError.QueryBuilderError, KeyConditionExpr[S]] =
    DdbKeyExprInterpreter.toKeyConditionExpr(expr, schema.deriving(DynamoDBCodecDeriver).derive)

  // ── Spec ─────────────────────────────────────────────────────────────────────

  def spec = suite("DdbKeyExpr")(
    suite("partition key only")(
      test("partitionKey produces PartitionKeyEquals") {
        val expr = Ticket.id.partitionKey === "alice"
        assert(interpret(expr))(isRight(isSubtype[KeyConditionExpr.PartitionKeyEquals[Ticket]](anything)))
      },
      test("partitionKey renders field alias = value alias") {
        val expr = Ticket.id.partitionKey === "alice"
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(startsWithString("#n") && containsString("=") && containsString(":v"))
          )
      }
    ),
    suite("composite (partitionKey + sortKey equality)")(
      test("partitionKey && sortKey === produces CompositePrimaryKeyExpr") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey === 42
        assert(interpret(expr))(isRight(isSubtype[KeyConditionExpr.CompositePrimaryKeyExpr[Ticket]](anything)))
      },
      test("partitionKey && sortKey === renders partitionKey AND sortKey") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey === 42
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString("AND") && containsString("=") && containsString(":v"))
          )
      }
    ),
    suite("key range (partitionKey + sortKey range / function)")(
      test("partitionKey && sortKey > produces KeyRangeExpr") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey > 10
        assert(interpret(expr))(isRight(isSubtype[KeyConditionExpr.KeyRangeExpr[Ticket]](anything)))
      },
      test("partitionKey && sortKey > renders >") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey > 10
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString(">"))
          )
      },
      test("partitionKey && sortKey >= renders >=") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey >= 10
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString(">="))
          )
      },
      test("partitionKey && sortKey < renders <") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey < 100
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString("<"))
          )
      },
      test("partitionKey && sortKey <= renders <=") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey <= 100
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString("<="))
          )
      },
      test("partitionKey && sortKey.between renders BETWEEN ... AND ...") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.score.sortKey.between(10, 100)
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString("BETWEEN") && containsString("AND") && containsString(":v"))
          )
      },
      test("partitionKey && sortKey.beginsWith renders begins_with") {
        val expr = Ticket.id.partitionKey === "alice" && Ticket.name.sortKey.beginsWith("prefix")
        interpret(expr)
          .map(render)
          .fold(
            _ => assertNever("interpreter failed"),
            s => assert(s)(containsString("begins_with") && containsString(":v"))
          )
      }
    )
  )

  private def assertNever(msg: String) = assertTrue(msg == "impossible")
}
