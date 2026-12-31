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

import zio.blocks.chunk.Chunk
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ InvalidPath, UnencodableValue }
import zio.dynamodb.ProjectionExpression.$
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.test._
import zio.test.Assertion._

import scala.util.Try

object EmptySetsSpec extends ZIOSpecDefault {

  private val none    = Set.empty[String]
  private val numbers = Set.empty[Int]
  private val binary  = AttributeValue.BinarySet(Nil)
  private val key     = PrimaryKey("id" -> "1")
  private val tags    = $("tags")

  // DummyIO's fail throws the DynamoDBError, so a failed run surfaces as a Left.
  private def run(q: DynamoDBQuery[_, _]): Either[Throwable, Any] = Try(DummyIOInterpreter.run(q).unsafeRun()).toEither

  // Fails with an UnencodableValue for each of these, in order, and nothing else.
  private def rejects(name: String, q: => DynamoDBQuery[_, _])(naming: String*) =
    test(name) {
      val messages = run(q).left.toOption.collect { case e: QueryBuilderError => e.problems.map(_.message) }
      assert(run(q))(isLeft(hasProblemKinds(naming.map(_ => classOf[UnencodableValue]): _*))) &&
      assertTrue(messages.exists(ms => ms.zip(naming).forall { case (m, n) => m.contains(n) }))
    }

  private def accepts(name: String, q: => DynamoDBQuery[_, _]) =
    test(name)(assert(run(q))(isRight(anything)))

  private def put(fields: (String, AttributeValue)*) = DynamoDBQuery.putItem("t", Item(fields.toMap))

  private def list(avs: AttributeValue*) = AttributeValue.List(Chunk.fromIterable(avs))

  private def map(entries: (String, AttributeValue)*) =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private val a: AttributeValue       = AttributeValue.StringSet(Set("a"))
  private val noTags: AttributeValue  = AttributeValue.StringSet(none)
  private val noCodes: AttributeValue = AttributeValue.NumberSet(Set.empty)

  private def update(action: UpdateExpression.Action[Any]) = DynamoDBQuery.updateItem("t", key)(action)

  def spec = suite("Empty sets")(
    suite("in an item")(
      accepts("is left to the AWS conversion as a top-level attribute", put("tags" -> noTags, "codes" -> noCodes)),
      accepts("isn't confused with a set that has elements", put("l" -> list(a), "m" -> map("k" -> a))),
      accepts("isn't confused with an empty list or map", put("l" -> list(list(), map()), "m" -> map("k" -> list()))),
      rejects("fails inside a list, naming the element", put("groups" -> list(a, noTags, a)))("'groups[1]'"),
      rejects("fails inside a map, naming the entry", put("byKey" -> map("x" -> a, "y" -> noCodes)))("'byKey.y'"),
      rejects("fails for a set of binaries", put("l" -> list(binary)))("'l[0]'"),
      rejects("fails at any depth", put("l" -> list(map("m" -> list(a, noTags)))))("'l[0].m[1]'"),
      rejects("fails for an item built with Item(...)", DynamoDBQuery.putItem("t", Item("l" -> List(Set("a"), none))))(
        "'l[1]'"
      ),
      rejects("reports each one", put("l" -> list(noTags, a, noCodes)))("'l[0]'", "'l[2]'")
    ),
    suite("in an update")(
      rejects("fails in set", update(tags.set(none)))("'tags'"),
      rejects("fails inside a list given to set", update($("l").set(List(Set("a"), none))))("'l'"),
      rejects("fails in setIfNotExists", update(tags.setIfNotExists(none)))("'tags'"),
      rejects("fails in add", update(tags.add(none)))("'tags'"),
      rejects("fails in addSet", update(tags.addSet(none)))("'tags'"),
      rejects("fails in deleteFromSet", update(tags.deleteFromSet(none)))("'tags'"),
      rejects("fails in appendList", update($("l").appendList(List(none))))("'l'"),
      rejects("fails in prependList", update($("l").prependList(List(none))))("'l'"),
      rejects("reports each action", update(tags.set(none) + $("codes").set(numbers)))("'tags'", "'codes'"),
      accepts("doesn't fail for a set that has elements", update(tags.set(Set("a")) + $("codes").remove))
    ),
    suite("in a condition")(
      rejects("fails in ===", DynamoDBQuery.scan("t", 1).filter(tags === none))("'tags'"),
      rejects("fails in a query's filter", queryWith(tags === none))("'tags'"),
      rejects("fails in in", DynamoDBQuery.deleteItem("t", key).where(tags.in(none, Set("a"))))("'tags'"),
      rejects("fails in contains", DynamoDBQuery.deleteItem("t", key).where($("l").contains(none)))("'l'"),
      rejects("fails inside a list compared with", DynamoDBQuery.deleteItem("t", key).where($("l") === List(none)))(
        "'l'"
      ),
      rejects("reports both sides of && and ||", DynamoDBQuery.scan("t", 1).filter(both))("'tags'", "'codes'", "'l'"),
      accepts("doesn't fail for a set that has elements", DynamoDBQuery.scan("t", 1).filter(tags === Set("a")))
    ),
    suite("in a key condition")(
      rejects("fails in a partition key", keyed(id === none))("'id'"),
      rejects("reports both keys", keyed(id === none && sk === numbers))("'id'", "'sk'"),
      rejects("fails in >", keyed(id === "1" && sk > none))("'sk'"),
      rejects("fails in >=", keyed(id === "1" && sk >= none))("'sk'"),
      rejects("fails in <", keyed(id === "1" && sk < none))("'sk'"),
      rejects("fails in <=", keyed(id === "1" && sk <= none))("'sk'"),
      rejects("fails in beginsWith", keyed(id === "1" && sk.beginsWith(none)))("'sk'"),
      rejects("reports the partition key and both bounds of between", keyed(id === none && sk.between(none, none)))(
        "'id'",
        "'sk'",
        "'sk'"
      ),
      rejects("is reported with the filter's", keyed(id === none).filter(tags === none))("'id'", "'tags'")
    ),
    suite("in several parts of one request")(
      rejects("reports an item's and its condition's", put("l" -> list(noTags)).where(tags === none))(
        "'l[0]'",
        "'tags'"
      ),
      rejects("reports an action's and its condition's", update(tags.set(none)).where($("codes") === numbers))(
        "'tags'",
        "'codes'"
      ),
      rejects(
        "reports every item of a batch write, across tables",
        DynamoDBQuery.batchWriteItem(List("t1" -> "x", "t2" -> "y")) { case (table, name) =>
          DynamoDBQuery.putItem(table, Item("id" -> name, name -> List(none)))
        }
      )("'x[0]'", "'y[0]'"),
      rejects(
        "reports every item of a transaction",
        DynamoDBQuery.transactWriteItems(
          put("l" -> list(noTags)),
          update(tags.set(none)),
          DynamoDBQuery.deleteItem("t", key).where($("codes") === numbers),
          DynamoDBQuery.conditionCheck("t", key)($("checked") === none)
        )
      )("'l[0]'", "'tags'", "'codes'", "'checked'"),
      test("is reported in a condition on a query that had already failed") {
        val failed = DynamoDBQuery.Fail(() => QueryBuilderError(new InvalidPath("first")))
        assert(run(failed.withCondition(tags === none && $("codes") === numbers)))(
          isLeft(hasProblemKinds(classOf[InvalidPath], classOf[UnencodableValue], classOf[UnencodableValue]))
        )
      },
      test("is reported with an invalid path") {
        assert(run(put("l" -> list(noTags)).where($("a..b") === none)))(
          isLeft(
            hasProblemKinds(classOf[InvalidPath], classOf[UnencodableValue], classOf[UnencodableValue])
          )
        )
      }
    )
  )

  private def both = tags === none && ($("codes") === numbers || $("l") === List(none))

  private def id = $("id").partitionKey
  private def sk = $("sk").sortKey

  private def keyed(key: KeyConditionExpr[Any]) = DynamoDBQuery.query("t", 1).whereKey(key)

  private def queryWith(filter: ConditionExpression[Any]) =
    DynamoDBQuery.query("t", 1).whereKey($("id").partitionKey === "1").filter(filter)
}
