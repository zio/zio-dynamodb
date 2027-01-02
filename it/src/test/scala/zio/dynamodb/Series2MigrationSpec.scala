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

import java.time._
import java.util.{ Base64, UUID }

import scala.io.Source

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import zio.blocks.chunk.Chunk
import zio.blocks.schema.json.{ DiscriminatorKind, Json }
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.test._
import zio.{ Task, URLayer, ZIO, ZLayer }

// Items the published zio-dynamodb 2.x wrote (see it/series2-fixtures/WriteSeries2Items.scala), used with every
// withSchema1...Compatibility setting on.
object Series2MigrationSpec extends DynamoDBLocalSpec {

  final case class Row[A](id: String, value: A)
  object Row { implicit def schema[A: Schema]: Schema[Row[A]] = Schema.derived }

  // The derived schema of a generic class can't hold a primitive, so each of these needs its own.
  private implicit val booleanRow: Schema[Row[Boolean]] = Schema.derived
  private implicit val unitRow: Schema[Row[Unit]]       = Schema.derived
  private implicit val charRow: Schema[Row[Char]]       = Schema.derived
  private implicit val byteRow: Schema[Row[Byte]]       = Schema.derived
  private implicit val shortRow: Schema[Row[Short]]     = Schema.derived
  private implicit val intRow: Schema[Row[Int]]         = Schema.derived
  private implicit val longRow: Schema[Row[Long]]       = Schema.derived
  private implicit val floatRow: Schema[Row[Float]]     = Schema.derived
  private implicit val doubleRow: Schema[Row[Double]]   = Schema.derived

  private implicit val tuple2: Schema[(Int, String)]                = Schema.derived
  private implicit val tuple3: Schema[(Int, String, Boolean)]       = Schema.derived
  private implicit val tuple4: Schema[(Int, String, Boolean, Long)] = Schema.derived

  final class Optics[A](implicit schema: Schema[Row[A]]) extends CompanionOptics[Row[A]] {
    val id: Lens[Row[A], String] = $(_.id)
    val value: Lens[Row[A], A]   = $(_.value)
  }

  final case class Address(street: String, @Modifier.rename("post_code") postcode: String, flat: Option[Int])
  object Address { implicit val schema: Schema[Address] = Schema.derived }

  final case class NoFields()
  object NoFields { implicit val schema: Schema[NoFields] = Schema.derived }

  final case class UserId(value: String)
  object UserId { implicit val schema: Schema[UserId] = Schema[String].transform(UserId(_), _.value) }

  sealed trait Payment
  object Payment {
    case object Cash                     extends Payment
    final case class Voucher()           extends Payment
    final case class Card(last4: String) extends Payment
    @Modifier.rename("bank_transfer")
    final case class Bank(iban: String)  extends Payment
    implicit val schema: Schema[Payment] = Schema.derived
  }

  sealed trait Colour
  object Colour {
    case object Red  extends Colour
    case object Blue extends Colour
    implicit val schema: Schema[Colour] = Schema.derived
  }

  sealed trait Size
  object Size {
    case object Small extends Size
    case object Large extends Size
    implicit val schema: Schema[Size] = Schema.derived
  }

  sealed trait Shape
  object Shape {
    case object Point                       extends Shape
    final case class Circle(radius: Double) extends Shape
    implicit val schema: Schema[Shape] = Schema.derived
  }

  sealed trait Contact
  object Contact {
    case object Unknown                     extends Contact
    final case class Email(address: String) extends Contact
    final case class Phone(number: String)  extends Contact
    implicit val schema: Schema[Contact] = Schema.derived
  }

  sealed trait Asset
  object Asset {
    case object Gold                      extends Asset
    sealed trait Crypto                   extends Asset
    final case class Coin(symbol: String) extends Crypto
    implicit val schema: Schema[Asset] = Schema.derived
  }

  private final case class Outcome(
    readKeepingOldFormat: Boolean,
    readWritingNewFormat: Boolean,
    matched: Boolean,
    writtenBackUnchanged: Boolean
  ) {
    def works: Boolean = this == Outcome.Works
  }
  private object Outcome {
    val Works: Outcome =
      Outcome(readKeepingOldFormat = true, readWritingNewFormat = true, matched = true, writtenBackUnchanged = true)
  }

  private final class Sample(
    val id: String,
    val outcome: (String, Interpreter[Task], Item) => Task[Outcome],
    val readsWithDefaults: Item => Boolean
  )

  private def settings(mode: Schema1Compat): DynamoDBCodecDeriver =
    DynamoDBCodecDeriver
      .withSchema1TupleCompatibility(mode)
      .withSchema1ByteSequenceCompatibility(mode)
      .withSchema1ByteCompatibility(mode)
      .withSchema1YearCompatibility(mode)
      .withSchema1InstantCompatibility(mode)
      .withSchema1NoneCompatibility(mode)
      .withSchema1EnumCompatibility(mode)

  private def sample[A](
    id: String,
    configure: DynamoDBCodecDeriver => DynamoDBCodecDeriver = identity
  )(value: A)(implicit schema: Schema[Row[A]]): Sample = {
    val optics                     = new Optics[A]
    val row                        = Row(id, value)
    def codec(mode: Schema1Compat) = schema.deriving(configure(settings(mode))).derive

    def outcome(tableName: String, interp: Interpreter[Task], item: Item): Task[Outcome] = {
      def table(mode: Schema1Compat) = DdbExprApi.Table(tableName, codec(mode))
      def reads(mode: Schema1Compat) =
        interp.run(DdbExprApi.get(table(mode))(optics.id.partitionKey === id)).map(_.contains(Right(row)))
      val old                        = table(Schema1Compat.ReadBothWriteOld)
      for {
        _       <- interp.run(DynamoDBQuery.putItem(tableName, item))
        readOld <- reads(Schema1Compat.ReadBothWriteOld)
        readNew <- reads(Schema1Compat.ReadBothWriteNew)
        matched <- interp.run(DdbExprApi.scan(old, 10).filter(optics.value === value)).map(_.items.size == 1)
        _       <- interp.run(DdbExprApi.put(old, row))
        written <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> id)))
      } yield Outcome(readOld, readNew, matched, written.contains(item))
    }

    new Sample(
      id,
      outcome,
      item =>
        codec(Schema1Compat.ReadNewWriteNew).decoder(AttributeValue.Map(item.map.map { case (k, v) =>
          AttributeValue.String(k) -> v
        }.toMap)) == Right(row)
    )
  }

  private def discriminator(kind: DiscriminatorKind): DynamoDBCodecDeriver => DynamoDBCodecDeriver =
    _.withDiscriminatorKind(kind)

  private val dateTime = LocalDateTime.of(2026, 1, 2, 3, 4, 5)
  private val kind     = discriminator(DiscriminatorKind.Field("kind"))
  private val none     = discriminator(DiscriminatorKind.None)

  private val working: List[Sample] = List(
    sample("string")("a"),
    sample("boolean")(true),
    sample("char")('c'),
    sample("byte")(7.toByte),
    sample("short")(8.toShort),
    sample("int")(-9),
    sample("long")(Long.MaxValue),
    sample("float")(1.5f),
    sample("double")(2.25),
    sample("big-decimal")(BigDecimal("12345678901234567890.123")),
    sample("big-int")(BigInt("12345678901234567890")),
    sample("uuid")(UUID.fromString("00000000-0000-0001-0000-000000000002")),
    sample("instant-seconds")(Instant.parse("2026-01-02T03:04:05Z")),
    sample("instant-millis")(Instant.parse("2026-01-02T03:04:05.100Z")),
    sample("instant-nanos")(Instant.parse("2026-01-02T03:04:05.123456789Z")),
    sample("local-date")(dateTime.toLocalDate),
    sample("local-time")(dateTime.toLocalTime),
    sample("local-date-time")(dateTime),
    sample("offset-time")(OffsetTime.of(dateTime.toLocalTime, ZoneOffset.ofHours(1))),
    sample("offset-date-time")(OffsetDateTime.of(dateTime, ZoneOffset.ofHours(1))),
    sample("zoned-date-time")(ZonedDateTime.of(dateTime, ZoneId.of("Europe/London"))),
    sample("duration")(Duration.ofSeconds(90)),
    sample("period")(Period.of(1, 2, 3)),
    sample("year")(Year.of(2026)),
    sample("year-month")(YearMonth.of(2026, 1)),
    sample("month-day")(MonthDay.of(1, 2)),
    sample("month")(Month.JANUARY: Month),
    sample("day-of-week")(DayOfWeek.FRIDAY: DayOfWeek),
    sample("zone-id")(ZoneId.of("Europe/London")),
    sample("zone-offset")(ZoneOffset.ofHours(1)),
    sample("option-some")(Option(1)),
    sample("option-none")(Option.empty[Int]),
    sample("list-of-options")(List(Option(1), None)),
    sample("list")(List(1, 2)),
    sample("list-empty")(List.empty[Int]),
    sample("vector")(Vector("a", "b")),
    sample("list-of-instants")(List(Instant.parse("2026-01-02T03:04:05Z"))),
    sample("bytes")(Chunk[Byte](1, 2, 3)),
    sample("list-of-bytes")(List(Chunk[Byte](1, 2), Chunk[Byte](-3))),
    sample("set-of-chunks")(Set(Chunk[Byte](1, 2), Chunk[Byte](-3))),
    sample(
      "size",
      _.withDiscriminatorKind(DiscriminatorKind.Field("discriminator"))
        .withEnumValuesAsStrings(false)
        .withSchema1EnumCompatibility(Schema1Compat.ReadNewWriteNew)
    )(Size.Large: Size),
    sample("either-left")(Left("a"): Either[String, Int]),
    sample("either-right")(Right(1): Either[String, Int]),
    sample("either-right-unit")(Right(()): Either[String, Unit]),
    sample("either-left-no-fields")(Left(NoFields()): Either[NoFields, Int]),
    sample("either-left-map")(Left(Map("value" -> 1)): Either[Map[String, Int], Int]),
    sample("set-of-strings")(Set("a", "b")),
    sample("set-of-ints")(Set(1, 2)),
    sample("set-of-bytes")(Set[Byte](1, 2)),
    sample("set-of-booleans")(Set(true)),
    sample("set-of-wrappers")(Set(UserId("u1"))),
    sample("set-empty")(Set.empty[String]),
    sample("map")(Map("a" -> 1)),
    sample("map-empty")(Map.empty[String, Int]),
    sample("map-of-ints")(Map(1 -> "a")),
    sample("map-of-wrappers")(Map(UserId("u1") -> 1)),
    sample("tuple2")((1, "a")),
    sample("tuple3")((1, "a", true)),
    sample("tuple4")((1, "a", true, 2L)),
    sample("wrapper")(UserId("u1")),
    sample("record")(Address("High St", "N1", None)),
    sample("list-of-records")(List(Address("High St", "N1", Some(2)))),
    sample("payment-case-object")(Payment.Cash: Payment),
    sample("payment-no-fields")(Payment.Voucher(): Payment),
    sample("payment-fields")(Payment.Card("1234"): Payment),
    sample("payment-renamed-case")(Payment.Bank("GB1"): Payment),
    sample("list-of-payments")(List[Payment](Payment.Cash, Payment.Card("1234"))),
    sample("colour")(Colour.Blue: Colour),
    sample("shape-case-object", kind)(Shape.Point: Shape),
    sample("shape-fields", kind)(Shape.Circle(1.5): Shape),
    sample("contact-case-object", none)(Contact.Unknown: Contact),
    sample("contact-first", none)(Contact.Email("a@b.c"): Contact),
    sample("contact-second", none)(Contact.Phone("1"): Contact),
    sample("asset-case-object")(Asset.Gold: Asset)
  )

  // Written by 2.x built with Scala 3 as {"Crypto": {"Coin": ...}}, and with Scala 2.13 as {"Coin": ...}.
  private val nested: Sample = sample("asset-nested")(Asset.Coin("X"): Asset)

  // No setting handles these in full. Move a sample to `working` once one does.
  private val gaps: List[Sample] = List(
    sample("unit")(()),
    sample("no-fields")(NoFields()),
    nested
  )

  private def attributeValue(json: Json): AttributeValue =
    json match {
      case Json.Object(fields) if fields.size == 1 =>
        fields.head match {
          case ("S", Json.String(s))     => AttributeValue.String(s)
          case ("N", Json.String(n))     => AttributeValue.Number(BigDecimal(n))
          case ("B", Json.String(b))     => AttributeValue.Binary(Base64.getDecoder.decode(b))
          case ("BOOL", Json.Boolean(b)) => AttributeValue.Bool(b)
          case ("NULL", _)               => AttributeValue.Null
          case ("SS", Json.Array(ss))    => AttributeValue.StringSet(ss.collect { case Json.String(s) => s }.toSet)
          case ("NS", Json.Array(ns))    =>
            AttributeValue.NumberSet(ns.collect { case Json.String(n) => BigDecimal(n) }.toSet)
          case ("L", Json.Array(avs))    => AttributeValue.List(avs.map(attributeValue))
          case ("M", m: Json.Object)     =>
            AttributeValue.Map(attributes(m).map { case (k, v) => AttributeValue.String(k) -> v })
          case other                     => sys.error(s"unexpected attribute value $other")
        }
      case other                                   => sys.error(s"unexpected attribute value $other")
    }

  private def attributes(json: Json.Object): Map[String, AttributeValue] =
    json.value.map { case (k, v) => k -> attributeValue(v) }.toMap

  private def items(resource: String): Map[String, Item] = {
    val source = Source.fromResource(resource)
    try
      source
        .getLines()
        .map { line =>
          val (id, json) = line.splitAt(line.indexOf('\t'))
          Json.parse(json.trim) match {
            case Right(item: Json.Object) => id -> new AttrMap(attributes(item))
            case other                    => sys.error(s"$resource, $id: $other")
          }
        }
        .toMap
    finally source.close()
  }

  private lazy val scala3Items   = items("series2-scala-3.tsv")
  private lazy val scala213Items = items("series2-scala-2.13.tsv")

  private def outcome(sample: Sample, items: Map[String, Item])(check: Outcome => TestResult) =
    withSingleIdKeyTable((tableName, interp) => sample.outcome(tableName, interp, items(sample.id)).map(check))

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec = suite("items written by 2.x")(
    suite("are read, matched by === and written back unchanged")(
      working.map(s => test(s.id)(outcome(s, scala3Items)(o => assertTrue(o == Outcome.Works)))) :+
        test("asset-nested, from Scala 2.13")(outcome(nested, scala213Items)(o => assertTrue(o == Outcome.Works))): _*
    ),
    suite("known gaps")(
      gaps.map(s => test(s.id)(outcome(s, scala3Items)(o => assertTrue(!o.works)))): _*
    ),
    test("only the forms the migration guide lists fail to decode with the default settings") {
      val failing = (working ++ gaps).filterNot(s => s.readsWithDefaults(scala3Items(s.id))).map(_.id).toSet
      assertTrue(
        failing == Set(
          "byte",
          "set-of-bytes",
          "bytes",
          "list-of-bytes",
          "set-of-chunks",
          "year",
          "tuple3",
          "tuple4",
          "payment-case-object",
          "payment-no-fields",
          "list-of-payments",
          "asset-case-object",
          "asset-nested",
          "no-fields"
        )
      )
    },
    test("every item has a sample, and only nested sealed traits depend on 2.x's Scala version") {
      val differing = scala3Items.keySet.filter(id => !scala213Items.get(id).contains(scala3Items(id)))
      assertTrue(
        (working ++ gaps).map(_.id).toSet == scala3Items.keySet,
        scala213Items.keySet == scala3Items.keySet,
        differing == Set("asset-nested")
      )
    }
  ).provideSome[DynamoDbAsyncClient](envLayer)
}
