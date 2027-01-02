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

import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ Problem, UnsupportedOperation }
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.test._
import zio.test.Assertion._

object DdbExprUpdateEitherSpec extends ZIOSpecDefault {

  final case class Address(street: String)
  object Address { implicit val schema: Schema[Address] = Schema.derived }

  final case class Doc(
    n: Int,
    outcome: Either[Int, Address],
    tags: Either[Set[String], Option[Int]],
    byKey: Map[String, Int]
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]             = Schema.derived
    val n: Lens[Doc, Int]                        = $(_.n)
    val outcome: Lens[Doc, Either[Int, Address]] = $(_.outcome)
    val error: Optional[Doc, Int]                = $(_.outcome.when[Left[Int, Address]].value)
    val street: Optional[Doc, String]            = $(_.outcome.when[Right[Int, Address]].value.street)
    val tags: Optional[Doc, Set[String]]         = $(_.tags.when[Left[Set[String], Option[Int]]].value)
    val count: Optional[Doc, Int]                =
      $(_.tags.when[Right[Set[String], Option[Int]]].value.when[Some[Int]].value)
    val someKey: Optional[Doc, Int]              = $(_.byKey.atKey("Left"))
  }

  private val codec = Doc.schema.deriving(DynamoDBCodecDeriver).derive

  private def problems(update: DdbUpdateExpr[Doc]): List[Problem] =
    (DdbUpdateExprInterpreter.toAction(update, codec) match {
      case Action.Actions(all) => all.toList
      case single              => List(single)
    }).collect { case Action.Failure(all) => all }.flatten

  private def refused(name: String, update: DdbUpdateExpr[Doc], path: String) =
    test(s"$name fails") {
      assert(problems(update))(hasSize(equalTo(1))) &&
      assert(problems(update))(
        forall(
          isSubtype[UnsupportedOperation](
            hasField("message", _.message, containsString(s"'$path'") && containsString(name))
          )
        )
      )
    }

  def spec = suite("High-Level updates of one side of an Either")(
    refused("set", Doc.error.set(1), "outcome.Left"),
    refused("set", Doc.count.set(1), "tags.Right"),
    refused("set", Doc.error.set(Doc.n), "outcome.Left"),
    refused("setIfNotExists", Doc.error.setIfNotExists(1), "outcome.Left"),
    refused("remove", Doc.error.remove, "outcome.Left"),
    refused("add", Doc.error.add(1), "outcome.Left"),
    refused("addSet", Doc.tags.addSet(Set("a")), "tags.Left"),
    refused("deleteFromSet", Doc.tags.deleteFromSet(Set("a")), "tags.Left"),
    test("every refused update is reported") {
      assert(problems(Doc.error.set(1) + Doc.n.set(2) + Doc.tags.addSet(Set("a"))))(hasSize(equalTo(2)))
    },
    test("the whole Either, a field inside a side, increment and a map key called Left are allowed") {
      assert(
        problems(Doc.outcome.set(Left(1): Either[Int, Address]) + Doc.someKey.set(1)) ++
          problems(Doc.street.set("High St")) ++ problems(Doc.error.increment(1))
      )(isEmpty)
    }
  )
}
