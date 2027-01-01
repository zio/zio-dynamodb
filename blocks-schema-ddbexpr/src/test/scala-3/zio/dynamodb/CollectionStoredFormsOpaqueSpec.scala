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
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnsupportedOperation
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.dynamodb.blocks.schema.ddbexpr.DdbUpdateExprInterpreter
import zio.test._
import zio.test.Assertion._

opaque type CrewId = String
object CrewId:
  def apply(s: String): CrewId = s
  given Schema[CrewId]         = Schema[String].transform(identity, identity)

case class Crew(members: Set[CrewId]) derives Schema
object Crew extends CompanionOptics[Crew]:
  val members: Lens[Crew, Set[CrewId]] = $(_.members)

object CollectionStoredFormsOpaqueSpec extends ZIOSpecDefault {
  def spec = suite("A Set of Scala 3 opaque types with a transform schema")(
    test("is stored as a List, so addSet fails") {
      val codec  = Schema[Crew].deriving(DynamoDBCodecDeriver).derive
      val update = Crew.members.addSet(Set(CrewId("a")))
      assertTrue(codec.toItem(Crew(Set(CrewId("a")))) == Item("members" -> List("a"))) &&
      assert(DdbUpdateExprInterpreter.toAction(update, codec))(
        isSubtype[UpdateExpression.Action.Failure[_]](
          hasField("problems", _.problems.toList, forall(isSubtype[UnsupportedOperation](anything)))
        )
      )
    }
  )
}
