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

import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ Problem, UnsupportedOperation }
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.test._
import zio.test.Assertion._

object DdbExprUpdateAliasSpec extends ZIOSpecDefault {

  final case class Inner(@Modifier.alias("oldCode") code: Int)
  object Inner {
    implicit val schema: Schema[Inner] = Schema.derived
  }

  final case class Doc(
    id: String,
    @Modifier.alias("labels") @Modifier.alias("marks") tags: Set[String],
    @Modifier.alias("points") score: Int,
    @Modifier.alias("oldInner") inner: Inner,
    plain: Int
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc] = Schema.derived
    val tags: Lens[Doc, Set[String]] = $(_.tags)
    val score: Lens[Doc, Int]        = $(_.score)
    val code: Lens[Doc, Int]         = $(_.inner.code)
    val plain: Lens[Doc, Int]        = $(_.plain)
  }

  private val codec = Doc.schema.deriving(DynamoDBCodecDeriver).derive

  private def actions(update: DdbUpdateExpr[Doc]): List[Action[Doc]] =
    DdbUpdateExprInterpreter.toAction(update, codec) match {
      case Action.Actions(all) => all.toList
      case single              => List(single)
    }

  private def removed(update: DdbUpdateExpr[Doc]): List[String] =
    actions(update).collect { case Action.RemoveAction(path) => path.toString }

  private def problems(update: DdbUpdateExpr[Doc]): List[Problem] =
    actions(update).collect { case Action.Failure(all) => all }.flatten

  private def removes(name: String, update: DdbUpdateExpr[Doc], size: Int)(paths: String*) =
    test(name)(assert(removed(update))(equalTo(paths.toList)) && assert(actions(update))(hasSize(equalTo(size))))

  private def refused(name: String, update: DdbUpdateExpr[Doc])(mentions: String*) =
    test(name) {
      assert(problems(update))(hasSize(equalTo(1))) &&
      assert(problems(update))(
        forall(
          isSubtype[UnsupportedOperation](
            hasField("message", _.message, mentions.map(containsString(_)).reduce(_ && _))
          )
        )
      )
    }

  def spec = suite("High-Level updates of a field with an alias")(
    removes("set also removes the older name", Doc.score.set(1), size = 2)("points"),
    removes("set removes every older name", Doc.tags.set(Set("a")), size = 3)("labels", "marks"),
    removes("set to an empty set removes every name", Doc.tags.set(Set.empty[String]), size = 3)(
      "tags",
      "labels",
      "marks"
    ),
    removes("remove removes every name", Doc.tags.remove, size = 3)("tags", "labels", "marks"),
    removes("in a nested record", Doc.code.set(1), size = 2)("inner.oldCode"),
    removes("a field without an alias is only set", Doc.plain.set(1), size = 1)(),
    removes("increment is left as it is", Doc.score.increment(1), size = 1)(),
    refused("setIfNotExists", Doc.score.setIfNotExists(1))("'score'", "'points'", "setIfNotExists"),
    refused("add", Doc.score.add(1))("'score'", "'points'", "add"),
    refused("addSet", Doc.tags.addSet(Set("a")))("'tags'", "'labels', 'marks'", "addSet"),
    refused("deleteFromSet", Doc.tags.deleteFromSet(Set("a")))("'tags'", "'labels', 'marks'", "deleteFromSet"),
    test("every refused update is reported") {
      assert(problems(Doc.score.add(1) + Doc.plain.set(2) + Doc.tags.addSet(Set("a"))))(hasSize(equalTo(2)))
    },
    test("without an alias they're allowed") {
      assert(problems(Doc.plain.add(1) + Doc.plain.setIfNotExists(1)))(isEmpty)
    }
  )
}
