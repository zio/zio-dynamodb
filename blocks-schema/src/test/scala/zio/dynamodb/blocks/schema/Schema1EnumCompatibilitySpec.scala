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
import zio.blocks.schema.json.DiscriminatorKind
import zio.blocks.typeid.TypeId
import zio.dynamodb.DynamoDBError.DecodingError
import zio.dynamodb.{ AttributeValue, Decoder, Encoder }
import zio.dynamodb.blocks.schema.Schema1Compat._
import zio.test._
import zio.test.Assertion._

// 2.x stored a case without fields as {"Cash": NULL} when another case of the sealed trait had fields.
object Schema1EnumCompatibilitySpec extends ZIOSpecDefault {

  sealed trait Payment
  case object Cash                                               extends Payment
  final case class Empty()                                       extends Payment
  final case class Card(last4: String, tip: Option[Int] = None)  extends Payment
  final case class Voucher(code: Option[String], count: Int = 1) extends Payment
  @Modifier.rename("bank") @Modifier.alias("wire")
  case object Transfer                                           extends Payment
  object Payment { implicit val schema: Schema[Payment] = Schema.derived }

  sealed trait Light
  case object Red         extends Light
  final case class Blue() extends Light
  object Light { implicit val schema: Schema[Light] = Schema.derived }

  sealed trait Coupon
  case object NoCoupon                         extends Coupon
  final case class Code(value: Option[String]) extends Coupon
  object Coupon { implicit val schema: Schema[Coupon] = Schema.derived }

  private def payment(mode: Schema1Compat) =
    Payment.schema.deriving(DynamoDBCodecDeriver.withSchema1EnumCompatibility(mode)).derive

  private def str(s: String): AttributeValue.String                    = AttributeValue.String(s)
  private def stored(name: String, av: AttributeValue): AttributeValue = AttributeValue.Map(Map(str(name) -> av))
  private def asNull(name: String): AttributeValue                     = stored(name, AttributeValue.Null)
  private def asMap(name: String): AttributeValue                      = stored(name, AttributeValue.Map.empty)
  private def message(result: Either[DecodingError, Any]): String      = result.fold(_.message, _.toString)

  private val fieldless: List[(String, Payment)] =
    List("Cash" -> Cash, "Empty" -> Empty(), "bank" -> Transfer)

  def spec = suite("withSchema1EnumCompatibility")(
    test("by default the 2.x form is an error that names the case, and {} is written") {
      val codec = payment(ReadNewWriteNew)
      assertTrue(
        fieldless.forall { case (name, _) => message(codec.decoder(asNull(name))).contains(name) },
        fieldless.forall { case (name, _) => codec.decoder(asNull(name)).isLeft },
        fieldless.map { case (_, value) => codec.encoder(value) } == fieldless.map { case (name, _) => asMap(name) }
      )
    },
    test("both ReadBoth modes read both forms") {
      assertTrue(List(ReadBothWriteOld, ReadBothWriteNew).forall { mode =>
        val codec = payment(mode)
        fieldless.forall { case (name, value) =>
          codec.decoder(asNull(name)) == Right(value) && codec.decoder(asMap(name)) == Right(value)
        }
      })
    },
    test("ReadBothWriteOld writes NULL for a case without fields, ReadBothWriteNew writes {}") {
      val values = fieldless.map(_._2)
      assertTrue(
        values.map(payment(ReadBothWriteOld).encoder) == fieldless.map { case (name, _) => asNull(name) },
        values.map(payment(ReadBothWriteNew).encoder) == fieldless.map { case (name, _) => asMap(name) }
      )
    },
    test("a case with fields is stored the same way in every mode") {
      val expected = stored("Card", AttributeValue.Map(Map(str("last4") -> str("1234"))))
      val codecs   = List(ReadNewWriteNew, ReadBothWriteOld, ReadBothWriteNew).map(payment)
      val written  = codecs.map(_.encoder(Card("1234")))
      val read     = codecs.map(_.decoder(expected))
      assertTrue(written.forall(_ == expected), read.forall(_ == Right(Card("1234"))))
    },
    test("fields added to a case since take their defaults, and a required one is reported as missing") {
      val codec = payment(ReadBothWriteOld)
      val card  = codec.decoder(asNull("Card"))
      assertTrue(
        codec.decoder(asNull("Voucher")) == Right(Voucher(None, 1)),
        codec.decoder(asNull("wire")) == Right(Transfer)
      ) &&
      assert(card)(isLeft(anything)) && assert(message(card))(containsString("Card") && containsString("last4"))
    },
    test("a case with a codec of its own keeps the form that codec writes") {
      val own   = new DynamoDBCodec[Cash.type] {
        def encoder: Encoder[Cash.type] = _ => str("own")
        def decoder: Decoder[Cash.type] = {
          case AttributeValue.String("own") => Right(Cash)
          case other                        => Left(DecodingError(s"not own: $other"))
        }
      }
      val codec = Payment.schema
        .deriving(DynamoDBCodecDeriver.withSchema1EnumCompatibility(ReadBothWriteOld))
        .instance(TypeId.of[Cash.type], own)
        .derive
      assertTrue(
        codec.encoder(Cash) == stored("Cash", str("own")),
        codec.decoder(stored("Cash", str("own"))) == Right(Cash),
        codec.decoder(asNull("Cash")).isLeft
      )
    },
    test("when no case has fields ReadBothWriteOld stores the bare name, even with withEnumValuesAsStrings(false)") {
      val codecs = List(true, false).map { strings =>
        Light.schema
          .deriving(
            DynamoDBCodecDeriver.withEnumValuesAsStrings(strings).withSchema1EnumCompatibility(ReadBothWriteOld)
          )
          .derive
      }
      assertTrue(
        codecs.map(_.encoder(Blue())) == List(str("Blue"), str("Blue")),
        codecs.map(_.decoder(str("Red"))) == List(Right(Red), Right(Red))
      )
    },
    test("and still reads the maps withEnumValuesAsStrings(false) wrote") {
      val maps = DynamoDBCodecDeriver.withEnumValuesAsStrings(false)
      assertTrue(List(maps, maps.withDiscriminatorKind(DiscriminatorKind.Field("kind"))).forall { deriver =>
        val written = Light.schema.deriving(deriver).derive.encoder(Blue())
        val codec   = Light.schema.deriving(deriver.withSchema1EnumCompatibility(ReadBothWriteOld)).derive
        codec.decoder(written) == Right(Blue()) && codec.decoder(stored("Green", AttributeValue.Map.empty)).isLeft
      })
    },
    test("ReadBothWriteNew reads bare names with withEnumValuesAsStrings(false), which writes maps") {
      val maps  = DynamoDBCodecDeriver.withEnumValuesAsStrings(false).withSchema1EnumCompatibility(ReadBothWriteNew)
      val codec = Light.schema.deriving(maps).derive
      val field = Light.schema.deriving(maps.withDiscriminatorKind(DiscriminatorKind.Field("kind"))).derive
      assertTrue(
        codec.encoder(Blue()) == asMap("Blue"),
        codec.decoder(str("Blue")) == Right(Blue()),
        codec.decoder(asMap("Blue")) == Right(Blue()),
        field.decoder(str("Blue")) == Right(Blue())
      )
    },
    test("with DiscriminatorKind.None a case name wins over a case whose own codec reads any String") {
      val text  = new DynamoDBCodec[Card] {
        def encoder: Encoder[Card] = card => str(card.last4)
        def decoder: Decoder[Card] = {
          case AttributeValue.String(s) => Right(Card(s))
          case other                    => Left(DecodingError(s"not a String: $other"))
        }
      }
      val codec = Payment.schema
        .deriving(
          DynamoDBCodecDeriver
            .withDiscriminatorKind(DiscriminatorKind.None)
            .withSchema1EnumCompatibility(ReadBothWriteOld)
        )
        .instance(TypeId.of[Card], text)
        .derive
      assertTrue(
        codec.decoder(codec.encoder(Transfer)) == Right(Transfer),
        codec.decoder(codec.encoder(Card("1234"))) == Right(Card("1234")),
        codec.decoder(codec.encoder(Card("Card"))) == Right(Card("Card"))
      )
    },
    test("with DiscriminatorKind.None, ReadBothWriteOld writes the bare name, and every mode reads it") {
      val none    = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)
      val old     = Payment.schema.deriving(none.withSchema1EnumCompatibility(ReadBothWriteOld)).derive
      val strict  = none.withEnumValuesAsStrings(false).withSchema1EnumCompatibility(ReadBothWriteOld)
      val maps    = Payment.schema.deriving(strict).derive
      val default = Payment.schema.deriving(none).derive
      assertTrue(
        fieldless.forall { case (name, value) =>
          old.encoder(value) == str(name) && List(old, maps, default).forall(_.decoder(str(name)) == Right(value))
        },
        default.encoder(Transfer) == AttributeValue.Map.empty,
        old.encoder(Card("1234")) == default.encoder(Card("1234"))
      )
    },
    test("with DiscriminatorKind.None, ReadBothWriteOld reads {} as a case whose fields were all left out") {
      val none  = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)
      val codec = Coupon.schema.deriving(none.withSchema1EnumCompatibility(ReadBothWriteOld)).derive
      assertTrue(
        codec.encoder(Code(None)) == AttributeValue.Map.empty,
        codec.decoder(AttributeValue.Map.empty) == Right(Code(None)),
        codec.decoder(codec.encoder(NoCoupon)) == Right(NoCoupon)
      )
    },
    test("DiscriminatorKind.Field isn't affected") {
      val deriver = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("kind"))
      val compat  = Payment.schema.deriving(deriver.withSchema1EnumCompatibility(ReadBothWriteOld)).derive
      assertTrue(fieldless.forall { case (name, value) =>
        compat.encoder(value) == stored("kind", str(name)) && compat.decoder(stored("kind", str(name))) == Right(value)
      })
    }
  )
}
