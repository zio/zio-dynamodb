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
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.ProjectionExpression.$
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.TestAspect

// The Low-Level and High-Level APIs on one table, against DynamoDB Local: each finds and reads what the other stored.
object LowLevelHighLevelInteropSpec extends DynamoDBLocalSpec {

  final case class Reading(id: String, level: Byte, levels: Set[Byte], ratio: Float)
  object Reading extends CompanionOptics[Reading] {
    implicit val schema: Schema[Reading] = Schema.derived
    val level: Lens[Reading, Byte]       = $(_.level)
    val levels: Lens[Reading, Set[Byte]] = $(_.levels)
    val ratio: Lens[Reading, Float]      = $(_.ratio)
  }

  final case class Sensor(id: String, @Modifier.alias("lvl") level: Int)
  object Sensor extends CompanionOptics[Sensor] {
    implicit val schema: Schema[Sensor] = Schema.derived
    val id: Lens[Sensor, String]        = $(_.id)
  }

  private val low  = Reading("low", -1, Set(-1, 1), 0.1f)
  private val high = Reading("high", 5, Set(5), 0.7f)

  private def lowLevelItem(r: Reading): Item =
    Item("id" -> r.id, "level" -> r.level, "levels" -> r.levels, "ratio" -> r.ratio)

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec =
    suite("Low-Level and High-Level APIs on one table, against DynamoDB Local")(
      test("the Low-Level API filters and reads items the High-Level API stored") {
        withSingleIdKeyTable { (name, interp) =>
          def ids(filter: ConditionExpression[Any]): Task[Set[String]] =
            interp
              .run(DynamoDBQuery.scan(name, 10).filter(filter))
              .map(_.items.flatMap(_.get[String]("id").toOption).toSet)
          for {
            _        <-
              ZIO.foreachDiscard(List(low, high))(r => interp.run(DdbExprApi.put(DdbExprApi.Table[Reading](name), r)))
            equal    <- ids($("level") === low.level)
            ordered  <- ids($("level") > 0.toByte)
            contains <- ids($("levels").contains(1.toByte))
            ratio    <- ids($("ratio") === 0.1f)
            item     <- interp.run(DynamoDBQuery.getItem(name, PrimaryKey("id" -> "low")))
          } yield assertTrue(
            equal == Set("low"),
            ordered == Set("high"),
            contains == Set("low"),
            ratio == Set("low"),
            item.flatMap(_.get[Byte]("level").toOption).contains(low.level),
            item.flatMap(_.get[Set[Byte]]("levels").toOption).contains(low.levels)
          )
        }
      },
      test("the High-Level API filters and reads items the Low-Level API stored") {
        withSingleIdKeyTable { (name, interp) =>
          val table                                                        = DdbExprApi.Table[Reading](name)
          def found(filter: DdbExpr[Reading, Boolean]): Task[Set[Reading]] =
            interp
              .run(DdbExprApi.scan(table, 10).filter(filter))
              .map(_.items.collect { case Right(r) => r }.toSet)
          for {
            _        <- ZIO.foreachDiscard(List(low, high))(r => interp.run(DynamoDBQuery.putItem(name, lowLevelItem(r))))
            equal    <- found(DdbExpr.Builtin(Reading.level === low.level))
            ordered  <- found(DdbExpr.Builtin(Reading.level > 0.toByte))
            contains <- found(Reading.levels.containsElement(1.toByte))
            ratio    <- found(DdbExpr.Builtin(Reading.ratio === 0.1f))
          } yield assertTrue(equal == Set(low), ordered == Set(high), contains == Set(low), ratio == Set(low))
        }
      },
      test("the High-Level API reads a field the Low-Level API stored under one of its @alias names") {
        withSingleIdKeyTable { (name, interp) =>
          val table = DdbExprApi.Table[Sensor](name)
          for {
            _      <- interp.run(DynamoDBQuery.putItem(name, Item("id" -> "s1", "lvl" -> 7)))
            sensor <- interp.run(DdbExprApi.get(table)(Sensor.id.partitionKey === "s1"))
          } yield assertTrue(sensor.contains(Right(Sensor("s1", 7))))
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
