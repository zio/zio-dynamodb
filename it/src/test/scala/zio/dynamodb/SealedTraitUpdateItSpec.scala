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
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprApi, DdbUpdateExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.test._

object SealedTraitUpdateItSpec extends DynamoDBLocalSpec {

  sealed trait Payment
  final case class Cash(note: String)   extends Payment
  final case class Card(number: String) extends Payment
  object Payment { implicit val schema: Schema[Payment] = Schema.derived }

  final case class Order(id: String, payment: Payment, count: Int, maybes: List[Option[Int]])
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order]        = Schema.derived
    val id: Lens[Order, String]               = $(_.id)
    val payment: Lens[Order, Payment]         = $(_.payment)
    val cash: Optional[Order, Cash]           = $(_.payment.when[Cash])
    val card: Optional[Order, Card]           = $(_.payment.when[Card])
    val note: Optional[Order, String]         = $(_.payment.when[Cash].note)
    val number: Optional[Order, String]       = $(_.payment.when[Card].number)
    val count: Lens[Order, Int]               = $(_.count)
    def maybeAt(i: Int): Optional[Order, Int] = $(_.maybes.at(i).when[Some[Int]].value)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private val order = Order("o1", Cash("a"), 1, List(None, Some(2)))

  // `check` gets whether the update succeeded, and the order read afterwards.
  private def updated(update: DdbUpdateExpr[Order])(
    check: (Boolean, Option[Either[DynamoDBError.DecodingError, Order]]) => TestResult
  ) =
    withSingleIdKeyTable { (tableName, interp) =>
      val table = DdbExprApi.Table[Order](tableName)
      val key   = Order.id.partitionKey === "o1"
      for {
        _      <- interp.run(DdbExprApi.put(table, order))
        result <- interp.run(DdbExprApi.update(table)(key)(update)).either
        read   <- interp.run(DdbExprApi.get(table)(key))
      } yield check(result.isRight, read)
    }

  private def unchanged(name: String)(update: DdbUpdateExpr[Order]) =
    test(s"$name fails and leaves the item as it was") {
      updated(update)((succeeded, read) => assertTrue(!succeeded, read.contains(Right(order))))
    }

  private def changes(name: String)(update: DdbUpdateExpr[Order], expected: Order) =
    test(s"$name succeeds") {
      updated(update)((succeeded, read) => assertTrue(succeeded, read.contains(Right(expected))))
    }

  def spec = suite("Updates of a sealed trait's case")(
    unchanged("setting another case")(Order.card.set(Card("1"))),
    unchanged("setIfNotExists of another case")(Order.card.setIfNotExists(Card("1"))),
    unchanged("removing the stored case")(Order.cash.remove),
    unchanged("setting a field of another case")(Order.number.set("1")),
    unchanged("copying the value of an optional list element that is None")(Order.count.set(Order.maybeAt(0))),
    changes("setting the whole value")(Order.payment.set(Card("1"): Payment), order.copy(payment = Card("1"))),
    changes("setting a field of the stored case")(Order.note.set("b"), order.copy(payment = Cash("b"))),
    changes("copying one optional list element to another")(
      Order.maybeAt(1).set(Order.maybeAt(0)),
      order.copy(maybes = List(None, None))
    )
  ).provideSome[DynamoDbAsyncClient](envLayer)
}
