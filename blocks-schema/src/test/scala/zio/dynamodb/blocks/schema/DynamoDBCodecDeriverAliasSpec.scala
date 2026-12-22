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

package zio.dynamodb.blocks.schema

import zio.blocks.schema.{ Modifier, Schema }
import zio.dynamodb.AttributeValue
import zio.test._

object DynamoDBCodecDeriverAliasSpec extends ZIOSpecDefault {

  final case class Person(@Modifier.alias("nm") @Modifier.alias("n") name: String, age: Int)
  object Person { implicit val schema: Schema[Person] = Schema.derived }

  final case class Renamed(@Modifier.rename("full_name") @Modifier.alias("nm") name: String)
  object Renamed { implicit val schema: Schema[Renamed] = Schema.derived }

  final case class Pair(@Modifier.alias("l") left: Int, @Modifier.alias("r") right: Int)
  object Pair { implicit val schema: Schema[Pair] = Schema.derived }

  private def codec[A: Schema](deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive

  private def map(entries: (String, AttributeValue)*): AttributeValue =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private def str(s: String): AttributeValue = AttributeValue.String(s)
  private def num(n: Int): AttributeValue    = AttributeValue.Number(BigDecimal(n))

  private def causes[A: Schema](stored: AttributeValue) =
    codec[A]().decoder(stored).left.toOption.map(_.causes.map(_.message).toSet)

  def spec = suite("a field's @alias names")(
    test("are read when the field is stored under one of them") {
      assertTrue(
        codec[Person]().decoder(map("nm" -> str("Ann"), "age" -> num(30))) == Right(Person("Ann", 30)),
        codec[Person]().decoder(map("n" -> str("Ann"), "age" -> num(30))) == Right(Person("Ann", 30)),
        codec[Person]().decoder(map("name" -> str("Ann"), "age" -> num(30))) == Right(Person("Ann", 30))
      )
    },
    test("are read alongside a renamed field's stored name") {
      assertTrue(
        codec[Renamed]().decoder(map("full_name" -> str("Ann"))) == Right(Renamed("Ann")),
        codec[Renamed]().decoder(map("nm" -> str("Ann"))) == Right(Renamed("Ann"))
      )
    },
    test("are never written: encoding uses the field's stored name") {
      assertTrue(codec[Person]().encoder(Person("Ann", 30)) == map("name" -> str("Ann"), "age" -> num(30)))
    },
    test("are known fields when extra fields are rejected") {
      val strict = DynamoDBCodecDeriver.withRejectExtraFields(true)
      assertTrue(codec[Person](strict).decoder(map("nm" -> str("Ann"), "age" -> num(30))) == Right(Person("Ann", 30)))
    },
    test("a field stored under more than one of its names fails, every such field reported") {
      assertTrue(
        causes[Person](map("name" -> str("Ann"), "nm" -> str("Bob"), "age" -> num(30))).contains(
          Set("field 'name': stored under more than one of its names: 'name', 'nm'")
        ),
        causes[Pair](map("left" -> num(1), "l" -> num(2), "r" -> num(3), "right" -> num(4))).contains(
          Set(
            "field 'left': stored under more than one of its names: 'left', 'l'",
            "field 'right': stored under more than one of its names: 'right', 'r'"
          )
        )
      )
    },
    test("an alias clash is reported with the record's other problems") {
      assertTrue(
        causes[Person](map("nm" -> str("Ann"), "n" -> str("Bob"), "age" -> str("x"))).contains(
          Set(
            "field 'name': stored under more than one of its names: 'nm', 'n'",
            "field 'age': expected Number, found String"
          )
        )
      )
    }
  )
}
