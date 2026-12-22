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

import zio.blocks.schema.{ Modifier, NameMapper, Schema }
import zio.dynamodb.AttributeValue
import zio.test._

object DynamoDBCodecDeriverAliasSpec extends ZIOSpecDefault {

  final case class Person(@Modifier.alias("nm") @Modifier.alias("n") name: String, age: Int)
  object Person { implicit val schema: Schema[Person] = Schema.derived }

  final case class Renamed(@Modifier.rename("full_name") @Modifier.alias("nm") name: String)
  object Renamed { implicit val schema: Schema[Renamed] = Schema.derived }

  final case class Pair(@Modifier.alias("l") left: Int, @Modifier.alias("r") right: Int)
  object Pair { implicit val schema: Schema[Pair] = Schema.derived }

  final case class Redundant(@Modifier.alias("name") @Modifier.alias("nm") @Modifier.alias("nm") name: String)
  object Redundant { implicit val schema: Schema[Redundant] = Schema.derived }

  final case class Mapped(@Modifier.alias("user_name") userName: String)
  object Mapped { implicit val schema: Schema[Mapped] = Schema.derived }

  final case class AliasClash(@Modifier.alias("b") a: Int, b: Int)
  object AliasClash { implicit val schema: Schema[AliasClash] = Schema.derived }

  final case class RenameClash(@Modifier.rename("x") a: Int, @Modifier.rename("x") b: Int)
  object RenameClash { implicit val schema: Schema[RenameClash] = Schema.derived }

  final case class Tree(@Modifier.alias("value") v: Int, children: List[Tree])
  object Tree { implicit val schema: Schema[Tree] = Schema.derived }

  @Modifier.discriminator("type")
  sealed trait AliasesDiscriminator
  object AliasesDiscriminator {
    final case class Case(@Modifier.alias("type") value: String) extends AliasesDiscriminator
    implicit val schema: Schema[AliasesDiscriminator] = Schema.derived
  }

  @Modifier.discriminator("type")
  sealed trait NamedAsDiscriminator
  object NamedAsDiscriminator {
    final case class Case(@Modifier.rename("type") value: String) extends NamedAsDiscriminator
    implicit val schema: Schema[NamedAsDiscriminator] = Schema.derived
  }

  final case class Inner(@Modifier.alias("type") kind: String)
  object Inner { implicit val schema: Schema[Inner] = Schema.derived }

  @Modifier.discriminator("type")
  sealed trait NestedNamedAsDiscriminator
  object NestedNamedAsDiscriminator {
    final case class Case(inner: Inner) extends NestedNamedAsDiscriminator
    implicit val schema: Schema[NestedNamedAsDiscriminator] = Schema.derived
  }

  private def codec[A: Schema](deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive

  private def map(entries: (String, AttributeValue)*): AttributeValue =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private def str(s: String): AttributeValue = AttributeValue.String(s)
  private def num(n: Int): AttributeValue    = AttributeValue.Number(BigDecimal(n))

  private def causes[A: Schema](stored: AttributeValue) =
    codec[A]().decoder(stored).left.toOption.map(_.causes.map(_.message).toSet)

  private def derivationError[A: Schema]: Option[String] =
    scala.util.Try(codec[A]()).failed.toOption.map(_.getMessage)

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
    test("are fetched by a High-Level get: the field's projected names include them") {
      assertTrue(codec[Person]().recordFieldNames.toSet == Set("name", "nm", "n", "age"))
    },
    test("that repeat each other or the stored name are ignored") {
      assertTrue(
        codec[Redundant]().decoder(map("name" -> str("Ann"))) == Right(Redundant("Ann")),
        codec[Redundant]().decoder(map("nm" -> str("Ann"))) == Right(Redundant("Ann")),
        codec[Mapped](DynamoDBCodecDeriver.withFieldNameMapper(NameMapper.SnakeCase))
          .decoder(map("user_name" -> str("Ann"))) == Right(Mapped("Ann"))
      )
    },
    test("that another field also uses fail derivation, as two fields renamed to one name do") {
      assertTrue(
        derivationError[AliasClash].contains(
          "Cannot derive a DynamoDB codec for AliasClash: fields 'a' and 'b' are both stored under 'b' " +
            "(check @rename, @alias and the field name mapper)"
        ),
        derivationError[RenameClash].exists(_.contains("fields 'a' and 'b' are both stored under 'x'"))
      )
    },
    test("that are a variant's discriminator field fail derivation, as a field stored under it does") {
      assertTrue(
        derivationError[AliasesDiscriminator].contains(
          "Cannot derive a DynamoDB codec for Case: field 'value' is stored under 'type', the discriminator field " +
            "(check @rename, @alias and the field name mapper)"
        ),
        derivationError[NamedAsDiscriminator].exists(_.contains("field 'value' is stored under 'type'"))
      )
    },
    test("may be the discriminator field's name in a record nested inside a case, which has its own map") {
      val c: NestedNamedAsDiscriminator = NestedNamedAsDiscriminator.Case(Inner("k"))
      val stored                        = map("type" -> str("Case"), "inner" -> map("type" -> str("k")))
      assertTrue(codec[NestedNamedAsDiscriminator]().decoder(stored) == Right(c))
    },
    test("that fail derivation leave later derivations on the same thread unaffected") {
      val failed = derivationError[AliasesDiscriminator].isDefined
      assertTrue(failed, codec[Person]().encoder(Person("Ann", 30)) == map("name" -> str("Ann"), "age" -> num(30)))
    },
    test("name a bad value read through an alias by that alias") {
      assertTrue(
        causes[Person](map("nm" -> num(5), "age" -> num(30))).contains(Set("field 'nm': expected String, found Number"))
      )
    },
    test("are known fields of every occurrence of a recursive record when extra fields are rejected") {
      val strict = DynamoDBCodecDeriver.withRejectExtraFields(true)
      val stored = map(
        "v"        -> num(1),
        "children" -> AttributeValue.List(List(map("value" -> num(2), "children" -> AttributeValue.List(Nil))))
      )
      assertTrue(codec[Tree](strict).decoder(stored) == Right(Tree(1, List(Tree(2, Nil)))))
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
