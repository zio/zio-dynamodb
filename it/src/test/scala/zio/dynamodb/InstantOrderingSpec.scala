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
import zio.{ Task, URLayer, ZIO, ZLayer }
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi, DdbKeyExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.TestAspect

import java.time.Instant

// Instant as a sort key and as an ordinary field, against DynamoDB Local, around a whole-second boundary: the stored
// strings must compare in time order whatever fraction of a second each value has.
object InstantOrderingSpec extends DynamoDBLocalSpec {

  final case class Event(userId: String, createdAt: Instant, updatedAt: Instant)
  object Event extends CompanionOptics[Event] {
    implicit val schema: Schema[Event]  = Schema.derived
    val userId: Lens[Event, String]     = $(_.userId)
    val createdAt: Lens[Event, Instant] = $(_.createdAt)
    val updatedAt: Lens[Event, Instant] = $(_.updatedAt)
  }

  private val midnight              = Instant.parse("2026-01-01T00:00:00Z")
  private val before: List[Instant] =
    List("2025-12-31T23:59:59Z", "2025-12-31T23:59:59.999Z", "2025-12-31T23:59:59.999999999Z").map(Instant.parse)
  private val fromMidnight          =
    midnight :: List(
      "2026-01-01T00:00:00.000000001Z",
      "2026-01-01T00:00:00.000001Z",
      "2026-01-01T00:00:00.500Z",
      "2026-01-01T00:00:01Z"
    ).map(Instant.parse)
  private val ascending             = before ++ fromMidnight

  private val legacyCodec =
    Event.schema.deriving(DynamoDBCodecDeriver.withSchema1InstantCompatibility(Schema1Compat.ReadBothWriteOld)).derive

  private def eventTable(tableName: String): DynamoDBQuery[Any, Unit] =
    DynamoDBQuery.createTable(
      tableName,
      KeySchema("userId", "createdAt"),
      AttributeDefinition.attrDefnString("userId"),
      AttributeDefinition.attrDefnString("createdAt")
    )(BillingMode.PayPerRequest)

  private def withEvents(table: String => DdbExprApi.Table[Event])(
    f: (DdbExprApi.Table[Event], String, Interpreter[Task]) => Task[TestResult]
  ): ZIO[DynamoDBEnv, Throwable, TestResult] =
    ZIO.scoped {
      for {
        name   <- managedTable(eventTable)
        interp <- ZIO.serviceWith[DynamoDBEnv](_.interpreter)
        events = table(name)
        _      <- ZIO.foreachDiscard(ascending.reverse)(i => interp.run(DdbExprApi.put(events, Event("u", i, i))))
        result <- f(events, name, interp)
      } yield result
    }

  private def byKey(table: DdbExprApi.Table[Event], interp: Interpreter[Task])(
    key: DdbKeyExpr[Event]
  ): Task[List[Instant]] =
    interp
      .run(DdbExprApi.query(table, 100).whereKey(key).toQuery)
      .map(_.items.collect { case Right(e) => e.createdAt }.toList)

  private def filtered(table: DdbExprApi.Table[Event], interp: Interpreter[Task])(
    filter: DdbExpr[Event, Boolean]
  ): Task[Set[Instant]] =
    interp
      .run(DdbExprApi.scan(table, 100).filter(filter).toQuery)
      .map(_.items.collect { case Right(e) => e.updatedAt }.toSet)

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private val user = Event.userId.partitionKey === "u"

  def spec =
    suite("Instant ordering, against DynamoDB Local")(
      test("a sort key sorts in time order, and its ranges split exactly on a whole second") {
        withEvents(name => DdbExprApi.Table[Event](name)) { (table, _, interp) =>
          val query = byKey(table, interp) _
          for {
            all     <- query(user)
            from    <- query(user && Event.createdAt.sortKey >= midnight)
            until   <- query(user && Event.createdAt.sortKey < midnight)
            between <- query(user && Event.createdAt.sortKey.between(midnight, fromMidnight.last))
          } yield assertTrue(all == ascending, from == fromMidnight, until == before, between == fromMidnight)
        }
      },
      test("filters on an ordinary field split exactly on a whole second") {
        withEvents(name => DdbExprApi.Table[Event](name)) { (table, _, interp) =>
          val scan = filtered(table, interp) _
          for {
            from    <- scan(DdbExpr.Builtin(Event.updatedAt >= midnight))
            until   <- scan(DdbExpr.Builtin(Event.updatedAt < midnight))
            between <- scan(Event.updatedAt.between(midnight, fromMidnight.last))
          } yield assertTrue(from == fromMidnight.toSet, until == before.toSet, between == fromMidnight.toSet)
        }
      },
      test("the Low-Level API finds an item by its Instant key") {
        withEvents(name => DdbExprApi.Table[Event](name)) { (_, name, interp) =>
          interp
            .run(DynamoDBQuery.getItem(name, PrimaryKey("userId" -> "u", "createdAt" -> midnight)))
            .map(item => assertTrue(item.flatMap(_.getOption[Instant]("updatedAt")).contains(midnight)))
        }
      },
      test("with the 2.x format a range misses part of the boundary's second, unless the bound is a nanosecond later") {
        withEvents(name => DdbExprApi.Table(name, legacyCodec)) { (table, _, interp) =>
          val query = byKey(table, interp) _
          for {
            from       <- query(user && Event.createdAt.sortKey >= midnight)
            fromLater  <- query(user && Event.createdAt.sortKey >= midnight.plusNanos(1))
            untilLater <- query(user && Event.createdAt.sortKey < midnight.plusNanos(1))
          } yield assertTrue(
            from.toSet == Set(midnight, fromMidnight.last),
            fromLater.toSet == fromMidnight.toSet,
            untilLater.toSet == before.toSet
          )
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
