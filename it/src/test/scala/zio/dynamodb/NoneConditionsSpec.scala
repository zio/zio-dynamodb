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
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{
  DdbExprBoolSyntax,
  OpticDdbExprOps,
  OpticUpdateOps,
  SchemaExprBoolBridge
}
import zio.test._
import zio.test.TestAspect

// Comparisons with None against DynamoDB Local. A None field is stored in two ways: `put` leaves it out, and
// `set(None)` writes NULL. Every comparison with None must match both.
object NoneConditionsSpec extends DynamoDBLocalSpec {

  final case class Order(id: String, note: Option[String], count: Int)
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order]    = Schema.derived
    val id: Lens[Order, String]           = $(_.id)
    val note: Lens[Order, Option[String]] = $(_.note)
    val count: Lens[Order, Int]           = $(_.count)
  }

  final case class Product(id: String, category: Option[String])
  object Product extends CompanionOptics[Product] {
    implicit val schema: Schema[Product]        = Schema.derived
    val id: Lens[Product, String]               = $(_.id)
    val category: Lens[Product, Option[String]] = $(_.category)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private val key = Order.id.partitionKey === "o1"

  // The note stored three ways: left out by put, NULL from set(None), and a value.
  private sealed trait Stored
  private case object Missing extends Stored
  private case object Null    extends Stored
  private case object Present extends Stored

  private def store(orders: DdbExprApi.Table[Order], interp: Interpreter[Task], stored: Stored): Task[Unit] =
    stored match {
      case Missing => interp.run(DdbExprApi.put(orders, Order("o1", None, 0)))
      case Null    =>
        interp.run(DdbExprApi.put(orders, Order("o1", Some("x"), 0))) *>
          interp.run(DdbExprApi.update(orders)(key)(Order.note.set(None)))
      case Present => interp.run(DdbExprApi.put(orders, Order("o1", Some("x"), 0)))
    }

  // Whether a conditional update with this condition goes through.
  private def holds(orders: DdbExprApi.Table[Order], interp: Interpreter[Task])(
    condition: DdbExpr[Order, Boolean]
  ): Task[Boolean] =
    interp
      .run(DdbExprApi.update(orders)(key)(Order.count.set(1)).where(condition))
      .as(true)
      .catchSome { case _: DynamoDBError.ConditionFailed => ZIO.succeed(false) }

  private def matches(stored: Stored, condition: DdbExpr[Order, Boolean], expected: Boolean) =
    withSingleIdKeyTable { (tableName, interp) =>
      val orders = DdbExprApi.Table[Order](tableName)
      for {
        _        <- store(orders, interp, stored)
        asWhere  <- holds(orders, interp)(condition)
        filtered <- interp.run(DdbExprApi.scan(orders, 10).filter(condition)).map(_.items.size)
      } yield assertTrue(asWhere == expected, filtered == (if (expected) 1 else 0))
    }

  def spec =
    suite("Comparisons with None, against DynamoDB Local")(
      suite("=== None")(
        test("matches a None that put left out")(matches(Missing, Order.note === None, expected = true)),
        test("matches a None that set(None) stored as NULL")(matches(Null, Order.note === None, expected = true)),
        test("doesn't match a value")(matches(Present, Order.note === None, expected = false))
      ),
      suite("!= None")(
        test("doesn't match a None that put left out")(matches(Missing, Order.note != None, expected = false)),
        test("doesn't match a None stored as NULL")(matches(Null, Order.note != None, expected = false)),
        test("matches a value")(matches(Present, Order.note != None, expected = true))
      ),
      suite("in with None")(
        test("matches a None that put left out")(matches(Missing, Order.note.in(None, Some("y")), expected = true)),
        test("matches a None stored as NULL")(matches(Null, Order.note.in(None, Some("y")), expected = true)),
        test("matches one of the other values")(matches(Present, Order.note.in(None, Some("x")), expected = true)),
        test("doesn't match a value it doesn't list")(
          matches(Present, Order.note.in(None, Some("y")), expected = false)
        )
      ),
      test("an index keyed on an Option field: put leaves a None out of the index, set(None) is rejected") {
        withGsiTable { (tableName, interp) =>
          val products = DdbExprApi.Table[Product](tableName)
          for {
            _        <- interp.run(DdbExprApi.put(products, Product("p1", None)))
            _        <- interp.run(DdbExprApi.put(products, Product("p2", Some("books"))))
            indexed  <- interp.run(DdbExprApi.scan(products, 10).indexName("category-index")).map(_.items.size)
            setNone  <- interp
                          .run(DdbExprApi.update(products)(Product.id.partitionKey === "p2")(Product.category.set(None)))
                          .either
            removed  <-
              interp.run(DdbExprApi.update(products)(Product.id.partitionKey === "p2")(Product.category.remove))
            afterRem <- interp.run(DdbExprApi.scan(products, 10).indexName("category-index")).map(_.items.size)
          } yield assertTrue(
            indexed == 1,
            setNone.left.exists(_.getMessage.contains("Invalid attribute value type")),
            afterRem == 0
          )
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
