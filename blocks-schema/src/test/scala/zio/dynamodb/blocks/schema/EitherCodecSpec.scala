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

import zio.blocks.schema.{ DynamicOptic, NameMapper, Schema }
import zio.blocks.schema.json.DiscriminatorKind
import zio.dynamodb.AttributeValue
import zio.dynamodb.blocks.CodecNavigator
import zio.test._

object EitherCodecSpec extends ZIOSpecDefault {
  import Schema1Compat._

  final case class Opts(a: Option[Int] = None, value: Option[Int] = None)
  object Opts     { implicit val schema: Schema[Opts] = Schema.derived     }
  final case class NoFields()
  object NoFields { implicit val schema: Schema[NoFields] = Schema.derived }
  final case class Tree(id: String, next: Either[String, Tree])
  object Tree     { implicit val schema: Schema[Tree] = Schema.derived     }

  private type E = Either[String, Int]

  private def codec[A: Schema](deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver): DynamoDBCodec[A] =
    Schema[A].deriving(deriver).derive

  private def str(s: String): AttributeValue                          = AttributeValue.String(s)
  private def num(i: Int): AttributeValue                             = AttributeValue.Number(BigDecimal(i))
  private def map(entries: (String, AttributeValue)*): AttributeValue =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private def roundTrips[A: Schema](values: A*): Boolean = {
    val c = codec[A]()
    values.forall(v => c.decoder(c.encoder(v)) == Right(v))
  }

  private def message[A: Schema](av: AttributeValue): String = codec[A]().decoder(av).fold(_.message, _.toString)

  def spec = suite("Either codec")(
    test("stores the value under Left or Right, whatever the discriminator and name mappers") {
      val derivers = List(
        DynamoDBCodecDeriver,
        DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("kind")),
        DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("value")),
        DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None),
        DynamoDBCodecDeriver.withCaseNameMapper(NameMapper.KebabCase).withFieldNameMapper(NameMapper.PascalCase)
      )
      val stored   = List[(E, AttributeValue)](Left("a") -> map("Left" -> str("a")), Right(1) -> map("Right" -> num(1)))
      assertTrue(derivers.forall { deriver =>
        val c = codec[E](deriver)
        stored.forall { case (value, av) => c.encoder(value) == av && c.decoder(av) == Right(value) }
      })
    },
    test("round-trips empty, optional, nested and recursive values") {
      assertTrue(
        roundTrips[Either[Map[String, Int], Int]](Left(Map.empty), Left(Map("value" -> 1)), Right(1)),
        roundTrips[Either[Opts, Option[Int]]](Left(Opts()), Left(Opts(value = Some(1))), Right(None), Right(Some(1))),
        roundTrips[Either[Either[String, Int], Int]](Left(Left("a")), Left(Right(1)), Right(2)),
        roundTrips(Tree("1", Right(Tree("2", Left("end")))))
      )
    },
    test("reads 2.x's NULL for a Unit or a class without fields, which only ReadBothWriteOld writes") {
      type U = Either[NoFields, Unit]
      val sides   = List[(String, U)]("Left" -> Left(NoFields()), "Right" -> Right(()))
      val results = for {
        mode          <- List(ReadNewWriteNew, ReadBothWriteNew, ReadBothWriteOld)
        (name, value) <- sides
        c = codec[U](DynamoDBCodecDeriver.withSchema1EnumCompatibility(mode))
      } yield {
        val written = map(name -> (if (mode == ReadBothWriteOld) AttributeValue.Null else map()))
        c.encoder(value) == written &&
        List(map(name -> AttributeValue.Null), map(name -> map())).forall(c.decoder(_) == Right(value))
      }
      assertTrue(results == List.fill(6)(true))
    },
    test("NULL for a class with fields is an error by default, as it may not stand for that class") {
      assertTrue(message[Either[Opts, Int]](map("Left" -> AttributeValue.Null)).contains("expected Map, found Null"))
    },
    test(
      "with the 2.x setting, fields added to a class since it was stored as NULL take their defaults or are missing"
    ) {
      val leftNull = map("Left" -> AttributeValue.Null)
      assertTrue(List(ReadBothWriteNew, ReadBothWriteOld).forall { mode =>
        val deriver = DynamoDBCodecDeriver.withSchema1EnumCompatibility(mode)
        codec[Either[Opts, Int]](deriver).decoder(leftNull) == Right(Left(Opts())) &&
        codec[Either[Tree, Int]](deriver).decoder(leftNull).left.exists(_.message.contains("Left.id"))
      })
    },
    test("a path to the value has no segment for the value field") {
      val path = DynamicOptic(IndexedSeq(DynamicOptic.Node.Case("Left"), DynamicOptic.Node.Field("value")))
      assertTrue(
        CodecNavigator.resolve(codec[E](), path).map(r => (r.path.toString, r.codec.encoder("a"))) ==
          Right(("Left", str("a")))
      )
    },
    test("a value that isn't an Either is an error that says why") {
      assertTrue(
        message[E](map("Right" -> str("x"))).contains("Right"),
        message[E](map("Up" -> str("x"))).contains("found 'Up'"),
        message[E](map()).contains("found 0 entries"),
        message[E](map("Left" -> str("a"), "Right" -> num(1))).contains("found 2 entries"),
        message[E](str("a")).contains("expected Map, found String")
      )
    },
    test("an empty set, which DynamoDB can't store, is stored as NULL") {
      type S = Either[Set[String], Int]
      val stored = map("Left" -> AttributeValue.Null)
      val path   = DynamicOptic(IndexedSeq(DynamicOptic.Node.Case("Left"), DynamicOptic.Node.Field("value")))
      assertTrue(
        codec[S]().encoder(Left(Set.empty)) == stored,
        codec[S]().decoder(stored) == Right(Left(Set.empty): S),
        CodecNavigator.resolve(codec[S](), path).map(_.codec.encoder(Set.empty)) == Right(AttributeValue.Null)
      )
    }
  )
}
