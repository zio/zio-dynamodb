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

//> using dep "dev.zio::zio-dynamodb:1.0.0-RC27"

// Writes one item per sample with the published zio-dynamodb 2.x to DynamoDB Local, reads each back with the AWS SDK
// alone, and prints them as DynamoDB JSON, one `id<TAB>item` per line. Series2MigrationSpec reads the output. Run it on
// both Scala versions, as 2.x stores nested sealed traits differently on each:
//
//   docker run -d --rm -p 8000:8000 amazon/dynamodb-local
//   scala-cli run WriteSeries2Items.scala --scala 3.3.6   -- http://localhost:8000 > ../src/test/resources/series2-scala-3.tsv
//   scala-cli run WriteSeries2Items.scala --scala 2.13.18 -- http://localhost:8000 > ../src/test/resources/series2-scala-2.13.tsv

import java.net.URI
import java.time._
import java.util.UUID

import scala.jdk.CollectionConverters._

import software.amazon.awssdk.auth.credentials.{ AwsBasicCredentials, StaticCredentialsProvider }
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.{ AttributeValue => AwsValue, GetItemRequest }
import zio._
import zio.aws.core.config.AwsConfig
import zio.aws.dynamodb.DynamoDb
import zio.aws.netty.NettyHttpClient
import zio.dynamodb._
import zio.schema.annotation.{ caseName, discriminatorName, fieldName, noDiscriminator, simpleEnum }
import zio.schema.{ DeriveSchema, Schema }

final case class Sample[A](id: String, value: A)
object Sample { implicit def schema[A: Schema]: Schema[Sample[A]] = DeriveSchema.gen[Sample[A]] }

final case class Address(street: String, @fieldName("post_code") postcode: String, flat: Option[Int])
object Address { implicit val schema: Schema[Address] = DeriveSchema.gen[Address] }

final case class NoFields()
object NoFields { implicit val schema: Schema[NoFields] = DeriveSchema.gen[NoFields] }

final case class UserId(value: String)
object UserId { implicit val schema: Schema[UserId] = Schema[String].transform(UserId(_), _.value) }

// No annotation, some cases have fields
sealed trait Payment
object Payment {
  case object Cash                                           extends Payment
  final case class Voucher()                                 extends Payment
  final case class Card(last4: String)                       extends Payment
  @caseName("bank_transfer") final case class Bank(iban: String) extends Payment
  implicit val schema: Schema[Payment] = DeriveSchema.gen[Payment]
}

// No annotation, no case has fields
sealed trait Colour
object Colour {
  case object Red  extends Colour
  case object Blue extends Colour
  implicit val schema: Schema[Colour] = DeriveSchema.gen[Colour]
}

@simpleEnum sealed trait Size
object Size {
  case object Small extends Size
  case object Large extends Size
  implicit val schema: Schema[Size] = DeriveSchema.gen[Size]
}

@discriminatorName("kind") sealed trait Shape
object Shape {
  case object Point                       extends Shape
  final case class Circle(radius: Double) extends Shape
  implicit val schema: Schema[Shape] = DeriveSchema.gen[Shape]
}

@noDiscriminator sealed trait Contact
object Contact {
  case object Unknown                     extends Contact
  final case class Email(address: String) extends Contact
  final case class Phone(number: String)  extends Contact
  implicit val schema: Schema[Contact] = DeriveSchema.gen[Contact]
}

// A sealed trait nested in another
sealed trait Asset
object Asset {
  case object Gold                      extends Asset
  sealed trait Crypto                   extends Asset
  final case class Coin(symbol: String) extends Crypto
  implicit val schema: Schema[Asset] = DeriveSchema.gen[Asset]
}

object WriteSeries2Items extends ZIOAppDefault {
  private val table = "samples"

  private def sample[A: Schema](id: String)(value: A): (String, ZIO[DynamoDBExecutor, Throwable, Any]) =
    id -> DynamoDBQuery.put(table, Sample(id, value)).execute

  private val dateTime = LocalDateTime.of(2026, 1, 2, 3, 4, 5)

  private val samples: List[(String, ZIO[DynamoDBExecutor, Throwable, Any])] = List(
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
    sample("duration")(java.time.Duration.ofSeconds(90)),
    sample("period")(Period.of(1, 2, 3)),
    sample("year")(Year.of(2026)),
    sample("year-month")(YearMonth.of(2026, 1)),
    sample("month-day")(MonthDay.of(1, 2)),
    sample("month")(Month.JANUARY),
    sample("day-of-week")(DayOfWeek.FRIDAY),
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
    sample("either-left")(Left("a"): Either[String, Int]),
    sample("either-right")(Right(1): Either[String, Int]),
    sample("either-right-unit")(Right(()): Either[String, Unit]),
    sample("either-left-no-fields")(Left(NoFields()): Either[NoFields, Int]),
    sample("either-left-map")(Left(Map("value" -> 1)): Either[Map[String, Int], Int]),
    sample("unit")(()),
    sample("no-fields")(NoFields()),
    sample("wrapper")(UserId("u1")),
    sample("record")(Address("High St", "N1", None)),
    sample("list-of-records")(List(Address("High St", "N1", Some(2)))),
    sample("payment-case-object")(Payment.Cash: Payment),
    sample("payment-no-fields")(Payment.Voucher(): Payment),
    sample("payment-fields")(Payment.Card("1234"): Payment),
    sample("payment-renamed-case")(Payment.Bank("GB1"): Payment),
    sample("list-of-payments")(List[Payment](Payment.Cash, Payment.Card("1234"))),
    sample("colour")(Colour.Blue: Colour),
    sample("size")(Size.Large: Size),
    sample("shape-case-object")(Shape.Point: Shape),
    sample("shape-fields")(Shape.Circle(1.5): Shape),
    sample("contact-case-object")(Contact.Unknown: Contact),
    sample("contact-first")(Contact.Email("a@b.c"): Contact),
    sample("contact-second")(Contact.Phone("1"): Contact),
    sample("asset-case-object")(Asset.Gold: Asset),
    sample("asset-nested")(Asset.Coin("X"): Asset)
  )

  private def quote(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  private def json(av: AwsValue): String =
    av.`type` match {
      case AwsValue.Type.S    => s"""{"S":${quote(av.s)}}"""
      case AwsValue.Type.N    => s"""{"N":${quote(av.n)}}"""
      case AwsValue.Type.BOOL => s"""{"BOOL":${av.bool}}"""
      case AwsValue.Type.NUL  => """{"NULL":true}"""
      case AwsValue.Type.B    => s"""{"B":${quote(base64(av.b.asByteArray))}}"""
      case AwsValue.Type.SS   => s"""{"SS":${av.ss.asScala.sorted.map(quote).mkString("[", ",", "]")}}"""
      case AwsValue.Type.NS   => s"""{"NS":${av.ns.asScala.sorted.map(quote).mkString("[", ",", "]")}}"""
      case AwsValue.Type.BS   =>
        s"""{"BS":${av.bs.asScala.map(b => quote(base64(b.asByteArray))).sorted.mkString("[", ",", "]")}}"""
      case AwsValue.Type.L    => s"""{"L":${av.l.asScala.map(json).mkString("[", ",", "]")}}"""
      case AwsValue.Type.M    => s"""{"M":${item(av.m)}}"""
      case other              => sys.error(s"unexpected type $other")
    }

  private def item(m: java.util.Map[String, AwsValue]): String =
    m.asScala.toList.sortBy(_._1).map { case (k, v) => s"${quote(k)}:${json(v)}" }.mkString("{", ",", "}")

  private def base64(bytes: Array[Byte]): String = java.util.Base64.getEncoder.encodeToString(bytes)

  def run = for {
    args       <- getArgs
    endpoint    = URI.create(args.headOption.getOrElse("http://localhost:8000"))
    credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"))
    raw         = DynamoDbAsyncClient.builder
                    .endpointOverride(endpoint)
                    .region(Region.US_EAST_1)
                    .credentialsProvider(credentials)
                    .build
    live        = NettyHttpClient.default >>> AwsConfig.default >>> DynamoDb.customized(
                    _.endpointOverride(endpoint).region(Region.US_EAST_1).credentialsProvider(credentials)
                  ) >>> DynamoDBExecutor.live
    _          <- (for {
                    _ <- DynamoDBQuery.deleteTable(table).execute.ignore
                    _ <- DynamoDBQuery
                           .createTable(table, KeySchema("id"), BillingMode.PayPerRequest)(
                             AttributeDefinition.attrDefnString("id")
                           )
                           .execute
                    _ <- ZIO.foreachDiscard(samples) { case (id, write) =>
                           val key = Map("id" -> AwsValue.fromS(id)).asJava
                           write *> ZIO
                             .fromCompletionStage(raw.getItem(GetItemRequest.builder.tableName(table).key(key).build))
                             .flatMap(r => Console.printLine(s"$id\t${item(r.item)}"))
                         }
                  } yield ()).provide(live)
  } yield ()
}
