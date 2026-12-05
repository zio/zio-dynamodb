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

import zio.ZIO
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._
import zio.test.Assertion._

import java.time.{
  Instant,
  LocalDate,
  LocalDateTime,
  LocalTime,
  MonthDay,
  OffsetDateTime,
  Period,
  Year,
  YearMonth,
  ZoneOffset,
  ZonedDateTime
}

// between accepts the date / time types whose stored ISO strings sort in time order, and rejects those whose strings
// don't; each accepted type is checked against the codec's actual stored form.
object DdbExprBetweenTemporalSpec extends ZIOSpecDefault {

  final case class Dated(
    date: LocalDate,
    dateTime: LocalDateTime,
    time: LocalTime,
    yearMonth: YearMonth,
    monthDay: MonthDay,
    year: Year,
    instant: Instant,
    offsetDateTime: OffsetDateTime,
    zonedDateTime: ZonedDateTime,
    duration: java.time.Duration,
    period: Period,
    flag: Boolean
  )
  object Dated extends CompanionOptics[Dated] {
    implicit val schema: Schema[Dated]              = Schema.derived
    val date: Lens[Dated, LocalDate]                = $(_.date)
    val dateTime: Lens[Dated, LocalDateTime]        = $(_.dateTime)
    val time: Lens[Dated, LocalTime]                = $(_.time)
    val yearMonth: Lens[Dated, YearMonth]           = $(_.yearMonth)
    val monthDay: Lens[Dated, MonthDay]             = $(_.monthDay)
    val year: Lens[Dated, Year]                     = $(_.year)
    val instant: Lens[Dated, Instant]               = $(_.instant)
    val offsetDateTime: Lens[Dated, OffsetDateTime] = $(_.offsetDateTime)
    val zonedDateTime: Lens[Dated, ZonedDateTime]   = $(_.zonedDateTime)
    val duration: Lens[Dated, java.time.Duration]   = $(_.duration)
    val period: Lens[Dated, Period]                 = $(_.period)
    val flag: Lens[Dated, Boolean]                  = $(_.flag)
  }

  private val codec = Dated.schema.deriving(DynamoDBCodecDeriver).derive

  private val sample = Dated(
    date = LocalDate.of(2026, 1, 1),
    dateTime = LocalDateTime.of(2026, 1, 1, 10, 0, 0, 500000000),
    time = LocalTime.of(10, 0, 30),
    yearMonth = YearMonth.of(2026, 1),
    monthDay = MonthDay.of(1, 31),
    year = Year.of(2026),
    instant = Instant.EPOCH,
    offsetDateTime = OffsetDateTime.of(2026, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC),
    zonedDateTime = ZonedDateTime.of(2026, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC),
    duration = java.time.Duration.ofSeconds(1),
    period = Period.ofDays(1),
    flag = true
  )

  private def stored(field: String): Option[AttributeValue] =
    codec.encoder(sample) match {
      case AttributeValue.Map(m) => m.get(AttributeValue.String(field))
      case _                     => None
    }

  private def str(s: String): AttributeValue = AttributeValue.String(s)

  private def between(
    lo: AttributeValue,
    hi: AttributeValue
  ): Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Dated]]] =
    isRight(
      isSubtype[ConditionExpression.Between[_]](
        hasField[ConditionExpression.Between[_], AttributeValue]("minValue", _.minValue, equalTo(lo)) &&
          hasField[ConditionExpression.Between[_], AttributeValue]("maxValue", _.maxValue, equalTo(hi))
      )
    )

  private def condition(
    e: DdbExpr[Dated, Boolean]
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Dated]] =
    DdbExprInterpreter.toConditionExpression(e, codec)

  private val rejectedByGrammar: Assertion[Either[String, Unit]] =
    isLeft(hasField("lower", _.toLowerCase, containsString("allows")))

  def spec = suite("DdbExpr - between on date / time fields")(
    test("the codec stores the accepted date / time types as ISO strings, and Year as a Number") {
      assert(List("instant", "date", "dateTime", "time", "yearMonth", "monthDay").map(stored))(
        forall(isSome(isSubtype[AttributeValue.String](anything)))
      ) &&
      assert(stored("year"))(isSome(isSubtype[AttributeValue.Number](anything)))
    },
    test("between encodes both bounds as the field's stored form") {
      assert(condition(Dated.instant.between(Instant.EPOCH, Instant.ofEpochMilli(500))))(
        between(str("1970-01-01T00:00:00.000000000Z"), str("1970-01-01T00:00:00.500000000Z"))
      ) &&
      assert(condition(Dated.date.between(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 2, 1))))(
        between(str("2026-01-01"), str("2026-02-01"))
      ) &&
      assert(
        condition(
          Dated.dateTime.between(LocalDateTime.of(2026, 1, 1, 10, 0), LocalDateTime.of(2026, 1, 1, 10, 0, 0, 500000000))
        )
      )(between(str("2026-01-01T10:00"), str("2026-01-01T10:00:00.500"))) &&
      assert(condition(Dated.time.between(LocalTime.of(9, 0), LocalTime.of(17, 30))))(
        between(str("09:00"), str("17:30"))
      ) &&
      assert(condition(Dated.yearMonth.between(YearMonth.of(2026, 1), YearMonth.of(2026, 6))))(
        between(str("2026-01"), str("2026-06"))
      ) &&
      assert(condition(Dated.monthDay.between(MonthDay.of(1, 1), MonthDay.of(3, 31))))(
        between(str("--01-01"), str("--03-31"))
      ) &&
      assert(condition(Dated.year.between(Year.of(2020), Year.of(2026))))(
        between(AttributeValue.Number(BigDecimal(2020)), AttributeValue.Number(BigDecimal(2026)))
      )
    },
    test("compile time: between accepts every date / time type whose stored strings sort in time order") {
      ZIO
        .collectAll(
          List(
            typeCheck("Dated.instant.between(Instant.EPOCH, Instant.EPOCH)"),
            typeCheck("Dated.date.between(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 2, 1))"),
            typeCheck("Dated.dateTime.between(LocalDateTime.of(2026, 1, 1, 0, 0), LocalDateTime.of(2026, 1, 2, 0, 0))"),
            typeCheck("Dated.time.between(LocalTime.of(9, 0), LocalTime.of(17, 0))"),
            typeCheck("Dated.yearMonth.between(YearMonth.of(2026, 1), YearMonth.of(2026, 6))"),
            typeCheck("Dated.monthDay.between(MonthDay.of(1, 1), MonthDay.of(3, 31))"),
            typeCheck("Dated.year.between(Year.of(2020), Year.of(2026))")
          )
        )
        .map(results => assert(results)(forall(isRight(anything))))
    },
    test("compile time: between rejects types whose stored strings don't sort in time order") {
      ZIO
        .collectAll(
          List(
            typeCheck("Dated.offsetDateTime.between(sample.offsetDateTime, sample.offsetDateTime)"),
            typeCheck("Dated.zonedDateTime.between(sample.zonedDateTime, sample.zonedDateTime)"),
            typeCheck("Dated.duration.between(java.time.Duration.ZERO, java.time.Duration.ZERO)"),
            typeCheck("Dated.period.between(Period.ZERO, Period.ZERO)"),
            typeCheck("Dated.flag.between(false, true)")
          )
        )
        .map(results => assert(results)(forall(rejectedByGrammar)))
    }
  )
}
