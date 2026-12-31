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
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.SchemaExprBoolBridge
import zio.test._

// An item stored while no case of an enum had fields, used by a model where one has.
object EnumStoredFormsItSpec extends DynamoDBLocalSpec {

  object Before {
    sealed trait Payment
    case object Cash extends Payment
    case object Card extends Payment
    object Payment {
      implicit val schema: Schema[Payment] = Schema.derived
    }
    final case class Order(id: String, payment: Payment)
    object Order   {
      implicit val schema: Schema[Order] = Schema.derived
    }
  }

  sealed trait Payment
  case object Cash                      extends Payment
  final case class Card(number: String) extends Payment
  object Payment {
    implicit val schema: Schema[Payment] = Schema.derived
  }
  final case class Order(id: String, payment: Payment)
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order] = Schema.derived
    val id: Lens[Order, String]        = $(_.id)
    val payment: Lens[Order, Payment]  = $(_.payment)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec = suite("An enum that gained its first fields")(
    test("get reads an older item; === matches only once it's rewritten") {
      withSingleIdKeyTable { (tableName, interp) =>
        val orders = DdbExprApi.Table[Order](tableName)
        val cash   = Order("o1", Cash)
        val scan   = DdbExprApi.scan(orders, 10).filter(Order.payment === (Cash: Payment))
        for {
          _         <- interp.run(DdbExprApi.put(DdbExprApi.Table[Before.Order](tableName), Before.Order("o1", Before.Cash)))
          read      <- interp.run(DdbExprApi.get(orders)(Order.id.partitionKey === "o1"))
          older     <- interp.run(scan).map(_.items.size)
          _         <- interp.run(DdbExprApi.put(orders, cash))
          rewritten <- interp.run(scan).map(_.items.size)
        } yield assertTrue(read.contains(Right(cash)), older == 0, rewritten == 1)
      }
    }
  ).provideSome[DynamoDbAsyncClient](envLayer)
}
