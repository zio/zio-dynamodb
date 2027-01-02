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
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._

// Items holding the form 2.x writes for a case without fields, {"Cash": NULL}, used with withSchema1EnumCompatibility.
object Schema1EnumItSpec extends DynamoDBLocalSpec {

  sealed trait Payment
  case object Cash                     extends Payment
  final case class Card(last4: String) extends Payment
  object Payment {
    implicit val schema: Schema[Payment] = Schema.derived
  }
  final case class Order(id: String, payment: Payment, paid: Boolean = false)
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order]   = Schema.derived
    val id: Lens[Order, String]          = $(_.id)
    val payment: Lens[Order, Payment]    = $(_.payment)
    val paid: Lens[Order, Boolean]       = $(_.paid)
    val cash: Optional[Order, Cash.type] = $(_.payment.when[Cash.type])
  }

  private def orders(tableName: String, mode: Schema1Compat) =
    DdbExprApi.Table(
      tableName,
      Order.schema.deriving(DynamoDBCodecDeriver.withSchema1EnumCompatibility(mode)).derive
    )

  private val old: AttributeValue         = AttributeValue.Map(Map(AttributeValue.String("Cash") -> AttributeValue.Null))
  private def written2x(id: String): Item =
    new AttrMap(Map("id" -> AttributeValue.String(id), "payment" -> old, "paid" -> AttributeValue.Bool(false)))

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec = suite("withSchema1EnumCompatibility")(
    test("ReadBothWriteOld reads, matches and writes the form 2.x wrote") {
      withSingleIdKeyTable { (tableName, interp) =>
        val table  = orders(tableName, Schema1Compat.ReadBothWriteOld)
        val isCash = Order.payment === (Cash: Payment)
        for {
          _       <- interp.run(DynamoDBQuery.putItem(tableName, written2x("o1")))
          read    <- interp.run(DdbExprApi.get(table)(Order.id.partitionKey === "o1"))
          found   <- interp.run(DdbExprApi.scan(table, 10).filter(isCash)).map(_.items.size)
          _       <- interp.run(DdbExprApi.put(table, Order("o2", Cash)))
          written <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "o2")))
          both    <- interp.run(DdbExprApi.scan(table, 10).filter(isCash)).map(_.items.size)
        } yield assertTrue(
          read.contains(Right(Order("o1", Cash))),
          found == 1,
          written.flatMap(_.map.get("payment")).contains(old),
          both == 2
        )
      }
    },
    test("a path narrowed to the case matches that form, and setting the whole field writes it") {
      withSingleIdKeyTable { (tableName, interp) =>
        val table = orders(tableName, Schema1Compat.ReadBothWriteOld)
        val key   = Order.id.partitionKey === "o1"
        for {
          _       <- interp.run(DynamoDBQuery.putItem(tableName, written2x("o1")))
          found   <- interp.run(DdbExprApi.scan(table, 10).filter(Order.cash === Cash)).map(_.items.size)
          _       <- interp.run(DdbExprApi.update(table)(key)(Order.payment.set(Cash: Payment)))
          written <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "o1")))
        } yield assertTrue(found == 1, written.flatMap(_.map.get("payment")).contains(old))
      }
    },
    test("ReadBothWriteNew reads it, but === matches only items written since") {
      withSingleIdKeyTable { (tableName, interp) =>
        val table = orders(tableName, Schema1Compat.ReadBothWriteNew)
        for {
          _     <- interp.run(DynamoDBQuery.putItem(tableName, written2x("o1")))
          read  <- interp.run(DdbExprApi.get(table)(Order.id.partitionKey === "o1"))
          _     <- interp.run(DdbExprApi.put(table, Order("o2", Cash)))
          found <- interp.run(DdbExprApi.scan(table, 10).filter(Order.payment === (Cash: Payment))).map(_.items.size)
        } yield assertTrue(read.contains(Right(Order("o1", Cash))), found == 1)
      }
    }
  ).provideSome[DynamoDbAsyncClient](envLayer)
}
