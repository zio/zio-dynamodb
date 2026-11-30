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

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import zio.{ URLayer, ZIO, ZLayer }
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._
import zio.test.TestAspect

import java.time.{ LocalDate, LocalDateTime, LocalTime, MonthDay, Year, YearMonth }

// between on each date / time type it accepts, against DynamoDB Local: the stored strings must compare in time order,
// including fractions of a second, zero seconds dropped by toString, and month boundaries.
object BetweenTemporalSpec extends DynamoDBLocalSpec {

  final case class Dated(
    id: String,
    date: LocalDate,
    dateTime: LocalDateTime,
    time: LocalTime,
    yearMonth: YearMonth,
    monthDay: MonthDay,
    year: Year
  )
  object Dated extends CompanionOptics[Dated] {
    implicit val schema: Schema[Dated]       = Schema.derived
    val id: Lens[Dated, String]              = $(_.id)
    val date: Lens[Dated, LocalDate]         = $(_.date)
    val dateTime: Lens[Dated, LocalDateTime] = $(_.dateTime)
    val time: Lens[Dated, LocalTime]         = $(_.time)
    val yearMonth: Lens[Dated, YearMonth]    = $(_.yearMonth)
    val monthDay: Lens[Dated, MonthDay]      = $(_.monthDay)
    val year: Lens[Dated, Year]              = $(_.year)
  }

  // In time order a < b < c < d for every field; each between below selects b and c.
  private val items: List[Dated] = List(
    Dated(
      "a",
      LocalDate.of(2026, 1, 1),
      LocalDateTime.of(2026, 1, 1, 10, 0),
      LocalTime.of(10, 0),
      YearMonth.of(2026, 1),
      MonthDay.of(1, 1),
      Year.of(2020)
    ),
    Dated(
      "b",
      LocalDate.of(2026, 1, 2),
      LocalDateTime.of(2026, 1, 1, 10, 0, 0, 500000000),
      LocalTime.of(10, 0, 0, 500000000),
      YearMonth.of(2026, 2),
      MonthDay.of(1, 31),
      Year.of(2021)
    ),
    Dated(
      "c",
      LocalDate.of(2026, 10, 1),
      LocalDateTime.of(2026, 1, 1, 10, 0, 30),
      LocalTime.of(10, 0, 30),
      YearMonth.of(2026, 10),
      MonthDay.of(10, 1),
      Year.of(2022)
    ),
    Dated(
      "d",
      LocalDate.of(2027, 1, 1),
      LocalDateTime.of(2026, 1, 1, 10, 1),
      LocalTime.of(10, 1),
      YearMonth.of(2027, 1),
      MonthDay.of(12, 31),
      Year.of(2023)
    )
  )
  private val b                  = items(1)
  private val c                  = items(2)

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec =
    suite("between on date / time fields, against DynamoDB Local")(
      test("between returns exactly the items in range, for every accepted date / time type") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table                                                                  = DdbExprApi.Table[Dated](tableName)
          def ids(filter: DdbExpr[Dated, Boolean]): ZIO[Any, Throwable, Set[String]] =
            interpreter
              .run(DdbExprApi.scan(table, 100).filter(filter))
              .map(_.items.collect { case Right(d) => d.id }.toSet)
          for {
            _         <- ZIO.foreachDiscard(items)(item => interpreter.run(DdbExprApi.put(table, item)))
            date      <- ids(Dated.date.between(b.date, c.date))
            dateTime  <- ids(Dated.dateTime.between(b.dateTime, c.dateTime))
            time      <- ids(Dated.time.between(b.time, c.time))
            yearMonth <- ids(Dated.yearMonth.between(b.yearMonth, c.yearMonth))
            monthDay  <- ids(Dated.monthDay.between(b.monthDay, c.monthDay))
            year      <- ids(Dated.year.between(b.year, c.year))
          } yield assertTrue(
            date == Set("b", "c"),
            dateTime == Set("b", "c"),
            time == Set("b", "c"),
            yearMonth == Set("b", "c"),
            monthDay == Set("b", "c"),
            year == Set("b", "c")
          )
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
