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

package zio.dynamodb.blocks.schema

import zio.blocks.schema.json.DiscriminatorKind
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.Item
import zio.test.Assertion._
import zio.test._

object PerTypeNoDiscriminatorSpec extends ZIOSpecDefault {

  sealed trait Payment
  object Payment {
    final case class Card(number: String)     extends Payment
    final case class Invoice(company: String) extends Payment
    implicit val schema: Schema[Payment] = Schema.derived
  }

  sealed trait Address
  object Address {
    final case class Uk(postcode: String)   extends Address
    final case class Us(zip: String)        extends Address
    final case class Billed(payer: Payment) extends Address
    implicit val schema: Schema[Address] = Schema.derived
  }

  final case class Order(id: String, address: Address, previous: List[Address], payment: Payment)
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order] = Schema.derived
    val address: Lens[Order, Address]  = $(_.address)
  }

  private val none = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)

  private val bareAddress: DynamoDBCodec[Address] =
    Address.schema.deriving(none).derive

  private val bareAddressWrappedPayment: DynamoDBCodec[Address] =
    Address.schema
      .deriving(none)
      .instance(Payment.schema.reflect.typeId, Payment.schema.deriving(DynamoDBCodecDeriver).derive)
      .derive

  private def byType(addressCodec: DynamoDBCodec[Address]): DynamoDBCodec[Order] =
    Order.schema.deriving(DynamoDBCodecDeriver).instance(Address.schema.reflect.typeId, addressCodec).derive

  private val byField: DynamoDBCodec[Order] =
    Order.schema.deriving(DynamoDBCodecDeriver).instance(Order.address, bareAddress).derive

  private val wrappedCard = Item("Card" -> Item("number" -> "42"))

  private val order     = Order("o1", Address.Us("90210"), List(Address.Uk("N1")), Payment.Card("42"))
  private val orderItem = Item(
    "id"       -> "o1",
    "address"  -> Item("zip" -> "90210"),
    "previous" -> List(Item("postcode" -> "N1")),
    "payment"  -> wrappedCard
  )

  private val billed     = order.copy(address = Address.Billed(Payment.Card("42")))
  private val billedItem = Item(
    "id"       -> "o1",
    "address"  -> Item("payer" -> wrappedCard),
    "previous" -> List(Item("postcode" -> "N1")),
    "payment"  -> wrappedCard
  )

  def spec: Spec[Any, Any] =
    suite("a model with one sealed trait stored without a discriminator and another stored under its case name")(
      test("can't be read with one DiscriminatorKind for the whole codec") {
        assert(Order.schema.deriving(DynamoDBCodecDeriver).derive.fromItem(orderItem))(isLeft(anything)) &&
        assert(Order.schema.deriving(none).derive.fromItem(orderItem))(isLeft(anything))
      },
      test("is read and written with an instance for the trait's type, wherever the trait is used") {
        val codec = byType(bareAddress)
        assert(codec.fromItem(orderItem))(isRight(equalTo(order))) &&
        assert(codec.toItem(order))(equalTo(orderItem))
      },
      test("an instance for one field leaves the trait's other uses under their case name") {
        val stored = byField.toItem(order)
        assert(stored.map.get("address"))(isSome(equalTo(Item("zip" -> "90210").toAttributeValue))) &&
        assert(stored.map.get("previous"))(
          isSome(equalTo(Item("p" -> List(Item("Uk" -> Item("postcode" -> "N1")))).map("p")))
        )
      },
      test("a trait nested inside the one without a discriminator needs its own instance there") {
        val codec = byType(bareAddressWrappedPayment)
        assert(byType(bareAddress).fromItem(billedItem))(isLeft(anything)) &&
        assert(codec.fromItem(billedItem))(isRight(equalTo(billed))) &&
        assert(codec.toItem(billed))(equalTo(billedItem))
      }
    )
}
