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
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._
import zio.test.TestAspect

// A Set[Byte] field under 2.x byte compatibility, against DynamoDB Local: 2.x stored it as a List of single-byte
// Binary values, and an empty set must not be dropped from the item.
object ByteSetCompatibilitySpec extends DynamoDBLocalSpec {

  final case class Device(id: String, levels: Set[Byte])
  object Device extends CompanionOptics[Device] {
    implicit val schema: Schema[Device] = Schema.derived
    val id: Lens[Device, String]        = $(_.id)
  }

  private def table(name: String, mode: Schema1Compat): DdbExprApi.Table[Device] =
    DdbExprApi.Table(name, Device.schema.deriving(DynamoDBCodecDeriver.withSchema1ByteCompatibility(mode)).derive)

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private def storedLevels(tableName: String, interpreter: Interpreter[Task]): Task[Option[AttributeValue]] =
    interpreter
      .run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "d1")))
      .map(_.flatMap(_.map.get("levels")))

  private def legacyBytes(av: Option[AttributeValue]): Option[Set[List[Byte]]] = av match {
    case Some(AttributeValue.List(items)) => Some(items.collect { case AttributeValue.Binary(b) => b.toList }.toSet)
    case _                                => None
  }

  private val legacyList: AttributeValue =
    AttributeValue.List(List(AttributeValue.Binary(Array(1.toByte)), AttributeValue.Binary(Array(2.toByte))))

  def spec =
    suite("Set[Byte] under 2.x byte compatibility, against DynamoDB Local")(
      test("ReadBothWriteOld stores a non-empty Set[Byte] as 2.x's List and reads it back") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val devices = table(tableName, Schema1Compat.ReadBothWriteOld)
          val device  = Device("d1", Set(1.toByte, 2.toByte))
          for {
            _      <- interpreter.run(DdbExprApi.put(devices, device))
            stored <- storedLevels(tableName, interpreter)
            read   <- interpreter.run(DdbExprApi.get(devices)(Device.id.partitionKey === "d1"))
          } yield assert(legacyBytes(stored))(isSome(equalTo(Set(List(1.toByte), List(2.toByte))))) &&
            assertTrue(read.contains(Right(device)))
        }
      },
      test("ReadBothWriteOld stores an empty Set[Byte] as an empty List, so the attribute isn't dropped") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val devices = table(tableName, Schema1Compat.ReadBothWriteOld)
          val device  = Device("d1", Set.empty)
          for {
            _      <- interpreter.run(DdbExprApi.put(devices, device))
            stored <- storedLevels(tableName, interpreter)
            read   <- interpreter.run(DdbExprApi.get(devices)(Device.id.partitionKey === "d1"))
          } yield assert(legacyBytes(stored))(isSome(isEmpty)) && assertTrue(read.contains(Right(device)))
        }
      },
      test("ReadBothWriteNew reads an item stored in 2.x's format") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val devices = table(tableName, Schema1Compat.ReadBothWriteNew)
          for {
            _    <-
              interpreter.run(
                DynamoDBQuery.putItem(tableName, Item(Map("id" -> AttributeValue.String("d1"), "levels" -> legacyList)))
              )
            read <- interpreter.run(DdbExprApi.get(devices)(Device.id.partitionKey === "d1"))
          } yield assertTrue(read.contains(Right(Device("d1", Set(1.toByte, 2.toByte)))))
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
