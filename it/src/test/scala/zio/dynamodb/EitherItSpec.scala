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
import zio._
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprApi, DdbUpdateExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._

object EitherItSpec extends DynamoDBLocalSpec {

  final case class Result(id: String, outcome: Either[String, Int])
  object Result extends CompanionOptics[Result] {
    implicit val schema: Schema[Result]            = Schema.derived
    val id: Lens[Result, String]                   = $(_.id)
    val outcome: Lens[Result, Either[String, Int]] = $(_.outcome)
    val error: Optional[Result, String]            = $(_.outcome.when[Left[String, Int]].value)
  }

  final case class Sides(id: String, e: Either[Int, List[Int]], a: Either[Address, Int])
  final case class Address(street: String)
  object Address { implicit val schema: Schema[Address] = Schema.derived }
  object Sides extends CompanionOptics[Sides] {
    implicit val schema: Schema[Sides]   = Schema.derived
    val id: Lens[Sides, String]          = $(_.id)
    val count: Optional[Sides, Int]      = $(_.e.when[Left[Int, List[Int]]].value)
    val list: Optional[Sides, List[Int]] = $(_.e.when[Right[Int, List[Int]]].value)
    val street: Optional[Sides, String]  = $(_.a.when[Left[Address, Int]].value.street)
  }

  private def left(s: String): AttributeValue =
    AttributeValue.Map(Map(AttributeValue.String("Left") -> AttributeValue.String(s)))

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec = suite("Either")(
    test("is stored under Left or Right, and matched and updated whole, and matched through a path to its value") {
      withSingleIdKeyTable { (tableName, interp) =>
        val table  = DdbExprApi.Table(tableName, Result.schema.deriving(DynamoDBCodecDeriver).derive)
        val key    = Result.id.partitionKey === "r1"
        val stored =
          interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "r1"))).map(_.flatMap(_.map.get("outcome")))
        for {
          _       <- interp.run(DdbExprApi.put(table, Result("r1", Left("a"))))
          _       <- interp.run(DdbExprApi.put(table, Result("r2", Right(1))))
          written <- stored
          whole   <- interp.run(DdbExprApi.scan(table, 10).filter(Result.outcome === (Left("a"): Either[String, Int])))
          path    <- interp.run(DdbExprApi.scan(table, 10).filter(Result.error === "a"))
          _       <- interp.run(DdbExprApi.update(table)(key)(Result.outcome.set(Left("b"): Either[String, Int])))
          updated <- stored
          read    <- interp.run(DdbExprApi.get(table)(key))
        } yield assertTrue(
          written.contains(left("a")),
          whole.items.size == 1,
          path.items.size == 1,
          updated.contains(left("b")),
          read.contains(Right(Result("r1", Left("b"))))
        )
      }
    },
    test("an update through a path to the side that isn't stored fails and leaves the item as it was") {
      withSingleIdKeyTable { (tableName, interp) =>
        val table                                                  = DdbExprApi.Table(tableName, Sides.schema.deriving(DynamoDBCodecDeriver).derive)
        val key                                                    = Sides.id.partitionKey === "1"
        def unchanged(stored: Sides, update: DdbUpdateExpr[Sides]) =
          for {
            _      <- interp.run(DdbExprApi.put(table, stored))
            result <- interp.run(DdbExprApi.update(table)(key)(update)).either
            read   <- interp.run(DdbExprApi.get(table)(key))
          } yield (result.isLeft, read) == ((true, Some(Right(stored))))
        val holdsLeft                                              = Sides("1", Left(1), Left(Address("High St")))
        val holdsRight                                             = Sides("1", Right(List(1)), Right(1))
        ZIO
          .foreach(
            List(
              holdsRight -> Sides.count.set(5),
              holdsRight -> Sides.count.increment(1),
              holdsRight -> Sides.street.set("Low St"),
              holdsLeft  -> Sides.list.appendList(List(2)),
              holdsLeft  -> Sides.list.prependList(List(2)),
              holdsLeft  -> Sides.list.remove(0),
              holdsLeft  -> Sides.count.remove
            )
          ) { case (stored, update) => unchanged(stored, update) }
          .map(results => assertTrue(results == List.fill(7)(true)))
      }
    }
  ).provideSome[DynamoDbAsyncClient](envLayer)
}
