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

import zio.blocks.chunk.Chunk
import zio.dynamodb.DynamoDBError.DecodingError
import zio.test._
import zio.test.Assertion.{ anything, isSubtype }

import scala.collection.immutable.ArraySeq

object FromAttributeValueCollectionsSpec extends ZIOSpecDefault {

  // Writes a value with ToAttributeValue, then reads it back with FromAttributeValue.
  private def roundTrip[A: ToAttributeValue: FromAttributeValue](value: A) = {
    val stored = ToAttributeValue[A].toAttributeValue(value)
    (stored, FromAttributeValue[A].fromAttributeValue(stored))
  }

  private def message[A](result: Either[DecodingError, A]): Option[String] = result.left.toOption.map(_.message)

  private final case class Order(id: String)
  private object Order {
    implicit val fromAttributeValue: FromAttributeValue[Order] =
      FromAttributeValue.fromItem(_.get[String]("id").map(Order(_)))
  }

  def spec = suite("FromAttributeValue collections")(
    suite("instance priority")(
      // Each type below matches the low-priority generic collection instance as well as a more specific one; each
      // must still resolve to exactly one instance (an ambiguity would be a Left naming the type).
      test("every type that could match two instances resolves") {
        for {
          setOfInts          <- typeCheck("implicitly[FromAttributeValue[Set[Int]]]")
          setOfStrings       <- typeCheck("implicitly[FromAttributeValue[Set[String]]]")
          setOfBytes         <- typeCheck("implicitly[FromAttributeValue[Set[Byte]]]")
          iterableOfBytes    <- typeCheck("implicitly[FromAttributeValue[Iterable[Byte]]]")
          listOfBytes        <- typeCheck("implicitly[FromAttributeValue[List[Byte]]]")
          chunkOfBytes       <- typeCheck("implicitly[FromAttributeValue[Chunk[Byte]]]")
          iterableOfBinaries <- typeCheck("implicitly[FromAttributeValue[Iterable[Iterable[Byte]]]]")
          setOfBinaries      <- typeCheck("implicitly[FromAttributeValue[Set[Chunk[Byte]]]]")
          listOfBinaries     <- typeCheck("implicitly[FromAttributeValue[List[Chunk[Byte]]]]")
          listOfInts         <- typeCheck("implicitly[FromAttributeValue[List[Int]]]")
          iterableOfInts     <- typeCheck("implicitly[FromAttributeValue[Iterable[Int]]]")
        } yield assertTrue(
          setOfInts.isRight,
          setOfStrings.isRight,
          setOfBytes.isRight,
          iterableOfBytes.isRight,
          listOfBytes.isRight,
          chunkOfBytes.isRight,
          iterableOfBinaries.isRight,
          setOfBinaries.isRight,
          listOfBinaries.isRight,
          listOfInts.isRight,
          iterableOfInts.isRight
        )
      },
      test("the native-set and zero-copy byte instances win over the generic ones") {
        assertTrue(
          implicitly[FromAttributeValue[Set[Int]]] eq FromAttributeValue.intSetFromAttributeValue,
          implicitly[FromAttributeValue[Set[Byte]]] eq FromAttributeValue.byteSetFromAttributeValue,
          implicitly[FromAttributeValue[Iterable[Byte]]] eq FromAttributeValue.binaryFromAttributeValue
        )
      }
    ),
    suite("round trips, stored as a List")(
      test("List, Vector, Seq, Iterable, ArraySeq and Chunk") {
        assertTrue(
          roundTrip(List(1, 2))._2 == Right(List(1, 2)),
          roundTrip(Vector("a", "b"))._2 == Right(Vector("a", "b")),
          roundTrip(Seq(1, 2))._2 == Right(Seq(1, 2)),
          roundTrip(Iterable(1, 2))._2.map(_.toList) == Right(List(1, 2)),
          roundTrip(ArraySeq(1, 2))._2 == Right(ArraySeq(1, 2)),
          roundTrip(Chunk(1, 2))._2 == Right(Chunk(1, 2))
        ) && assert(roundTrip(List(1, 2))._1)(isSubtype[AttributeValue.List](anything))
      },
      test("nested collections and options") {
        assertTrue(
          roundTrip(List(List(1), List(2, 3)))._2 == Right(List(List(1), List(2, 3))),
          roundTrip(List(Option(1), None))._2 == Right(List(Some(1), None)),
          roundTrip(Map("k" -> List(1, 2)))._2 == Right(Map("k" -> List(1, 2)))
        )
      }
    ),
    suite("round trips of bytes and sets keep their DynamoDB form")(
      test("a collection of bytes is stored and read as a Binary") {
        val bytes = Chunk[Byte](1, 2, 3)
        assertTrue(
          roundTrip(List[Byte](1, 2, 3))._2 == Right(List[Byte](1, 2, 3)),
          roundTrip(Vector[Byte](1, 2, 3))._2 == Right(Vector[Byte](1, 2, 3)),
          roundTrip(bytes)._2 == Right(bytes),
          roundTrip(bytes: Iterable[Byte])._2.map(_.toList) == Right(List[Byte](1, 2, 3))
        ) && assert(roundTrip(List[Byte](1, 2, 3))._1)(isSubtype[AttributeValue.Binary](anything))
      },
      test("sets are stored and read as native sets") {
        assertTrue(
          roundTrip(Set(1, 2))._2 == Right(Set(1, 2)),
          roundTrip(Set("a", "b"))._2 == Right(Set("a", "b")),
          roundTrip(Set[Byte](1, 2))._2 == Right(Set[Byte](1, 2))
        ) && assert(roundTrip(Set(1, 2))._1)(isSubtype[AttributeValue.NumberSet](anything))
      },
      test("a collection of byte collections is stored and read as a BinarySet") {
        val bytes = Chunk[Byte](1, 2, 3)
        assertTrue(
          roundTrip(Set(bytes))._2 == Right(Set(bytes)),
          roundTrip(List(bytes, Chunk[Byte](9)))._2 == Right(List(bytes, Chunk[Byte](9)))
        ) && assert(roundTrip(List(bytes))._1)(isSubtype[AttributeValue.BinarySet](anything))
      }
    ),
    suite("through the getters")(
      test("get, find and getOrElse read any collection") {
        val item = Item("ids" -> List(1, 2), "orders" -> List(Item("id" -> "o1")))
        assertTrue(
          item.get[List[Int]]("ids") == Right(List(1, 2)),
          item.get[Vector[Order]]("orders") == Right(Vector(Order("o1"))),
          item.find[Chunk[Int]]("ids") == Right(Some(Chunk(1, 2))),
          item.find[List[Int]]("missing") == Right(None),
          item.getOrElse("missing", List.empty[Int]) == Right(Nil)
        )
      }
    ),
    suite("errors")(
      test("a field that isn't a List says so") {
        val item = Item("tags" -> Set("a"))
        assertTrue(message(item.get[List[String]]("tags")).contains("field 'tags': expected List, found StringSet"))
      },
      test("a bad element is reported with its index") {
        val item = Item("orders" -> List(Item("id" -> "o1"), Item("id" -> 2)))
        assertTrue(
          message(item.get[List[Order]]("orders")).contains("field 'orders[1].id': expected String, found Number")
        )
      },
      test("every bad element is reported, not just the first") {
        val item = Item(
          "ids" -> List[AttributeValue](
            AttributeValue.String("x"),
            AttributeValue.Number(1),
            AttributeValue.String("y")
          )
        )
        assertTrue(
          message(item.get[List[Int]]("ids")).contains(
            "field 'ids[0]': expected Number, found String; field 'ids[2]': expected Number, found String"
          )
        )
      },
      test("every bad map entry is reported, with its key") {
        val item = Item("scores" -> Map("a" -> "x", "b" -> "1", "c" -> "y")) // all three are strings
        val msg  = message(item.get[Map[String, Int]]("scores"))
        assertTrue(
          msg.exists(_.contains("field 'scores.a': expected Number, found String")),
          msg.exists(_.contains("field 'scores.c': expected Number, found String")),
          msg.exists(_.contains("field 'scores.b': expected Number, found String"))
        )
      },
      test("an untyped Nil default still gets the hint to give it a type") {
        for {
          untypedNil <- typeCheck("""Item("n" -> 1).getOrElse("tags", Nil)""")
        } yield assertTrue(untypedNil.left.exists(_.contains("give the default a type")))
      }
    )
  )
}
