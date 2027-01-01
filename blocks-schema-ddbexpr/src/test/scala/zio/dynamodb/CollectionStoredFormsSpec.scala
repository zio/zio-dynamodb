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
import zio.blocks.chunk.Chunk
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnsupportedOperation
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.DdbUpdateExprInterpreter
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.prelude.Newtype
import zio.test._

// How a set or map is stored depends on its element or key type; a wrapper type isn't looked through.
object CollectionStoredFormsSpec extends ZIOSpecDefault {

  final case class UserId(value: String)
  object UserId {
    implicit val schema: Schema[UserId] = Schema[String].transform[UserId](UserId(_), _.value)
  }
  final case class Level(value: Int)
  object Level  {
    implicit val schema: Schema[Level] = Schema[Int].transform[Level](Level(_), _.value)
  }

  object Tag extends Newtype[String] {
    implicit val schema: Schema[Tag.Type] = Schema[String].transform(Tag.wrap, Tag.unwrap)
  }

  final case class Team(names: Set[String], members: Set[UserId], tags: Set[Tag.Type])
  object Team extends CompanionOptics[Team] {
    implicit val schema: Schema[Team]    = Schema.derived
    val names: Lens[Team, Set[String]]   = $(_.names)
    val members: Lens[Team, Set[UserId]] = $(_.members)
    val tags: Lens[Team, Set[Tag.Type]]  = $(_.tags)
  }

  private def str(s: String): AttributeValue             = AttributeValue.String(s)
  private def num(n: Int): AttributeValue                = AttributeValue.Number(BigDecimal(n))
  private def list(avs: AttributeValue*): AttributeValue = AttributeValue.List(Chunk.fromIterable(avs))

  private def stores[A: Schema](name: String, value: A)(expected: AttributeValue) =
    test(name) {
      val codec  = Schema[A].deriving(DynamoDBCodecDeriver).derive
      val stored = codec.encoder(value)
      assertTrue(stored == expected, codec.decoder(stored) == Right(value))
    }

  def spec = suite("Stored forms of sets and maps")(
    stores("a Set of String as a StringSet", Set("a"))(AttributeValue.StringSet(Set("a"))),
    stores("a Set of numbers as a NumberSet", Set(1))(AttributeValue.NumberSet(Set(BigDecimal(1)))),
    stores("a Set of byte sequences as a BinarySet", Set(Chunk[Byte](1)))(
      AttributeValue.BinarySet(List(Chunk[Byte](1)))
    ),
    stores("a Set of a String wrapper as a List", Set(UserId("a")))(list(str("a"))),
    stores("a Set of a number wrapper as a List", Set(Level(1)))(list(num(1))),
    stores("a Set of Boolean as a List", Set(true))(list(AttributeValue.Bool(true))),
    stores("a Map with String keys as a Map", Map("a" -> 1))(
      AttributeValue.Map(Map(AttributeValue.String("a") -> num(1)))
    ),
    stores("a Map with number keys as a List of pairs", Map(1 -> 2))(list(list(num(1), num(2)))),
    stores("a Map with wrapper keys as a List of pairs", Map(UserId("a") -> 1))(list(list(str("a"), num(1)))),
    stores("a Set of a newtype with a transform schema as a List", Set(Tag("a")))(list(str("a"))),
    test("addSet and deleteFromSet fail on a Set of newtypes stored as a List") {
      val codec    = Schema[Team].deriving(DynamoDBCodecDeriver).derive
      val update   = Team.tags.addSet(Set(Tag("a"))) + Team.tags.deleteFromSet(Set(Tag("b")))
      val problems = DdbUpdateExprInterpreter.toAction(update, codec) match {
        case UpdateExpression.Action.Actions(all) =>
          all.toList.collect { case UpdateExpression.Action.Failure(ps) => ps }.flatten
        case _                                    => Nil
      }
      assertTrue(problems.size == 2, problems.forall(_.isInstanceOf[UnsupportedOperation]))
    },
    test("addSet and deleteFromSet don't compile on a Set of wrapper classes") {
      val native = Team.names.addSet(Set("a")) + Team.names.deleteFromSet(Set("a"))
      for {
        add    <- typeCheck("""Team.members.addSet(Set(UserId("a")))""")
        delete <- typeCheck("""Team.members.deleteFromSet(Set(UserId("a")))""")
      } yield assertTrue(native != null, add.left.exists(_.contains("llow")), delete.left.exists(_.contains("llow")))
    }
  )
}
