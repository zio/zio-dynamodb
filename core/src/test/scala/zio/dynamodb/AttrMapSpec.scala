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

import zio.dynamodb.DynamoDBError.DecodingError
import zio.test._
import zio.test.Assertion.{ equalTo, hasField, isSome, isSubtype }

object AttrMapSpec extends ZIOSpecDefault {

  def spec = suite("AttrMap")(
    toAttributeValueSuite,
    readFieldSuite,
    fromItemSuite,
    readWithFunctionSuite,
    addSuite,
    jMapViewSuite,
    avMapJMapViewSuite
  )

  private val toAttributeValueSuite = suite("toAttributeValue")(
    test("converts AttrMap to AttributeValue.Map") {
      val m = Item("id" -> "1")
      assert(m.toAttributeValue)(
        isSubtype[AttributeValue.Map](
          hasField[AttributeValue.Map, Option[AttributeValue]](
            "value",
            _.value.get(AttributeValue.String("id")),
            isSome(equalTo(AttributeValue.String("1")))
          )
        )
      )
    }
  )

  private val wrongType = "field 'n': expected Number, found String"

  private def message[A](result: Either[DecodingError, A]): Option[String] = result.left.toOption.map(_.message)

  // get, find and getOrElse differ only in what a missing (or NULL) field gives
  private val readFieldSuite = suite("get / find / getOrElse")(
    test("a present field decodes with all three") {
      val m = Item("n" -> 42)
      assertTrue(m.get[Int]("n") == Right(42), m.find[Int]("n") == Right(Some(42)), m.getOrElse("n", 7) == Right(42))
    },
    test("a missing field is a Left from get, None from find and the default from getOrElse") {
      val m = Item("id" -> "1")
      assertTrue(
        message(m.get[Int]("n")).contains("missing field 'n'"),
        m.find[Int]("n") == Right(None),
        m.getOrElse("n", 7) == Right(7)
      )
    },
    test("a field stored as NULL is a Left from get, None from find and the default from getOrElse") {
      val m = Item("n" -> (AttributeValue.Null: AttributeValue))
      assertTrue(m.get[Int]("n").isLeft, m.find[Int]("n") == Right(None), m.getOrElse("n", 7) == Right(7))
    },
    test("get fails on a field stored as NULL even when asked for an Option") {
      val m = Item("n" -> (AttributeValue.Null: AttributeValue))
      assertTrue(message(m.get[Option[Int]]("n")).contains("field 'n': stored as NULL"))
    },
    test("a present field of the wrong type is a Left from all three") {
      val m = Item("n" -> "x")
      assertTrue(
        message(m.get[Int]("n")).contains(wrongType),
        message(m.find[Int]("n")).contains(wrongType),
        message(m.getOrElse("n", 7)).contains(wrongType)
      )
    },
    test("getOrElse evaluates its default only when the field is missing") {
      val m = Item("n" -> 42)
      assertTrue(m.getOrElse[Int]("n", throw new IllegalStateException("default evaluated")) == Right(42))
    },
    test("a type with no FromAttributeValue fails to compile with a message saying how to give it one") {
      for {
        untypedNone  <- typeCheck("""Item("n" -> 1).getOrElse("n", None)""")
        untypedNil   <- typeCheck("""Item("n" -> 1).getOrElse("tags", Nil)""")
        typedDefault <- typeCheck("""Item("n" -> 1).getOrElse("tags", Set.empty[String])""")
        ownType      <- typeCheck("""Item("n" -> 1).find[java.util.UUID]("id")""")
      } yield assertTrue(
        untypedNone.left.exists(_.contains("give the default a type")),
        untypedNil.left.exists(_.contains("give the default a type")),
        typedDefault.isRight,
        ownType.left.exists(_.contains("FromAttributeValue.fromItem"))
      )
    },
    test("get(...).toOption reads a field ignoring any error") {
      val m = Item("n" -> 42, "s" -> "x")
      assertTrue(m.get[Int]("n").toOption.contains(42), m.get[Int]("s").toOption.isEmpty)
    }
  )

  private final case class Address(street: String, city: String)
  private object Address {
    def fromItem(item: AttrMap): Either[DecodingError, Address] =
      for {
        street <- item.get[String]("street")
        city   <- item.get[String]("city")
      } yield Address(street, city)

    implicit val fromAttributeValue: FromAttributeValue[Address] = FromAttributeValue.fromItem(fromItem)
  }

  private val address    = Address("1 Main St", "London")
  private val addressMap = Item("street" -> "1 Main St", "city" -> "London")
  private val notAMap    = "field 'address': expected Map, found String"

  private val fromItemSuite = suite("FromAttributeValue.fromItem")(
    test("reads a nested map as a required or optional field") {
      val m = Item("address" -> addressMap)
      assertTrue(
        m.get[Address]("address") == Right(address),
        m.find[Address]("address") == Right(Some(address)),
        m.find[Address]("missing") == Right(None)
      )
    },
    test("reads nested maps in a list and in a map") {
      val m = Item("list" -> List(addressMap, addressMap), "map" -> Map("home" -> addressMap))
      assertTrue(
        m.get[Iterable[Address]]("list").map(_.toList) == Right(List(address, address)),
        m.get[Map[String, Address]]("map") == Right(Map("home" -> address))
      )
    },
    test("a present field that isn't a map is a Left from find, not None (#1153)") {
      val m = Item("address" -> "1 Main St")
      assertTrue(message(m.find[Address]("address")).contains(notAMap))
    },
    test("an error says where the problem is: a nested field, a map key, a field read by as") {
      val badCity = Item("address" -> Item("street" -> "1 Main St", "city" -> 1))
      val badTag  = Item("tags" -> Map("a" -> "x"))
      val badAge  = Item("id" -> "1", "age" -> "x")
      assertTrue(
        message(badCity.find[Address]("address")).contains("field 'address.city': expected String, found Number"),
        message(badTag.get[Map[String, Int]]("tags")).contains("field 'tags.a': expected Number, found String"),
        message(badAge.as("id", "age")((id: String, age: Int) => (id, age)))
          .contains("field 'age': expected Number, found String")
      )
    },
    test("as reports every bad field, not just the first") {
      val m = Item("id" -> "1", "age" -> "x")
      assertTrue(
        message(m.as("id", "age", "name")((id: String, age: Int, name: String) => (id, age, name))).contains(
          "field 'age': expected Number, found String; missing field 'name'"
        )
      )
    },
    test("a failure inside the function comes back as that Left") {
      val m = Item("address" -> Item("street" -> "1 Main St"))
      assertTrue(message(m.get[Address]("address")).contains("missing field 'address.city'"))
    }
  )

  private val readWithFunctionSuite = suite("get / find with a function")(
    test("reads a nested map with a method reference") {
      val m = Item("address" -> addressMap)
      assertTrue(
        m.get("address", Address.fromItem) == Right(address),
        m.find("address", Address.fromItem) == Right(Some(address))
      )
    },
    test("reads a nested map with an inline function") {
      val m = Item("address" -> addressMap)
      assertTrue(
        m.get("address", item => item.get[String]("city")) == Right("London"),
        m.find("address", item => item.get[String]("city")) == Right(Some("London"))
      )
    },
    test("a missing field is a Left from get and None from find") {
      val m = Item("id" -> "1")
      assertTrue(m.get("address", Address.fromItem).isLeft, m.find("address", Address.fromItem) == Right(None))
    },
    test("a field that isn't a map, or a failure inside the function, is a Left from both") {
      val notMap  = Item("address" -> "1 Main St")
      val badCity = Item("address" -> Item("street" -> "1 Main St"))
      assertTrue(
        message(notMap.get("address", Address.fromItem)).contains(notAMap),
        message(notMap.find("address", Address.fromItem)).contains(notAMap),
        message(badCity.find("address", Address.fromItem)).contains("missing field 'address.city'")
      )
    }
  )

  private val addSuite = suite("+")(
    test("adds a new field to the map") {
      val m  = Item("id" -> "1")
      val m2 = m + ("name" -> AttributeValue.String("alice"))
      assertTrue(m2.map.get("name").contains(AttributeValue.String("alice")))
    }
  )

  private val jMapViewSuite = suite("JMapView")(
    test("fromJavaMap wraps a java HashMap without copying") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("k", AttributeValue.String("v"))
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.get("k").contains(AttributeValue.String("v")))
    },
    test("JMapView.get returns Some for existing key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("x", AttributeValue.Bool(true))
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.get("x").contains(AttributeValue.Bool(true)))
    },
    test("JMapView.get returns None for missing key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.get("nope").isEmpty)
    },
    test("JMapView.size returns correct size") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("a", AttributeValue.Null)
      jm.put("b", AttributeValue.Null)
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.size == 2)
    },
    test("JMapView.isEmpty is false for non-empty map") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("k", AttributeValue.Null)
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(!m.map.isEmpty)
    },
    test("JMapView.isEmpty is true for empty map") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.isEmpty)
    },
    test("JMapView.contains returns true for existing key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("id", AttributeValue.String("1"))
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(m.map.contains("id"))
    },
    test("JMapView.contains returns false for missing key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      val m  = AttrMap.fromJavaMap(jm)
      assertTrue(!m.map.contains("missing"))
    },
    test("JMapView.iterator iterates all entries") {
      val jm    = new java.util.HashMap[String, AttributeValue]()
      jm.put("a", AttributeValue.String("1"))
      jm.put("b", AttributeValue.String("2"))
      val m     = AttrMap.fromJavaMap(jm)
      val pairs = m.map.iterator.toList
      assertTrue(pairs.size == 2)
    },
    test("JMapView.updated with AttributeValue returns new map with added key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("a", AttributeValue.String("1"))
      val m  = AttrMap.fromJavaMap(jm)
      val m2 = m.map.updated("b", AttributeValue.String("2"))
      assertTrue(m2.get("b").contains(AttributeValue.String("2")) && m.map.get("b").isEmpty)
    },
    test("JMapView.removed returns new map without the key") {
      val jm = new java.util.HashMap[String, AttributeValue]()
      jm.put("a", AttributeValue.String("1"))
      jm.put("b", AttributeValue.String("2"))
      val m  = AttrMap.fromJavaMap(jm)
      val m2 = m.map.removed("a")
      assertTrue(m2.get("a").isEmpty && m2.get("b").contains(AttributeValue.String("2")))
    },
    test("JMapView.hash.builder accumulates entries and produces correct map") {
      val builder = JMapView.hash.builder[String, AttributeValue]
      builder.addOne("k1", AttributeValue.String("v1"))
      builder.addOne("k2", AttributeValue.Number(BigDecimal(2)))
      val map     = builder.result
      assertTrue(
        map.get("k1").contains(AttributeValue.String("v1")) &&
          map.get("k2").contains(AttributeValue.Number(BigDecimal(2)))
      )
    },
    test("JMapView.hash.builder.++= adds multiple entries") {
      val builder = JMapView.hash.builder[String, AttributeValue]
      builder ++= List("x" -> AttributeValue.String("a"), "y" -> AttributeValue.Bool(false))
      val map     = builder.result
      assertTrue(map.get("x").contains(AttributeValue.String("a")))
    },
    test("JMapView.hash.builder.clear empties the builder") {
      val builder = JMapView.hash.builder[String, AttributeValue]
      builder.addOne("k", AttributeValue.Null)
      builder.clear()
      val map     = builder.result
      assertTrue(map.isEmpty)
    },
    test("JMapView.hash.single creates a single-entry map") {
      val map = JMapView.hash.single("k", AttributeValue.String("v"))
      assertTrue(map.get("k").contains(AttributeValue.String("v")) && map.size == 1)
    },
    test("JMapView.linked.builder accumulates entries") {
      val builder = JMapView.linked.builder[String, AttributeValue]
      builder.addOne("k1", AttributeValue.String("v1"))
      val map     = builder.result
      assertTrue(map.get("k1").contains(AttributeValue.String("v1")))
    },
    test("JMapView.linked.single creates a single-entry map") {
      val map = JMapView.linked.single("k", AttributeValue.Number(BigDecimal(1)))
      assertTrue(map.get("k").contains(AttributeValue.Number(BigDecimal(1))) && map.size == 1)
    },
    test("JMapView.hash.builder clone function invoked on updated") {
      val builder = JMapView.hash.builder[String, AttributeValue]
      builder.addOne("a", AttributeValue.String("1"))
      val map     = builder.result
      val map2    = map.updated("b", AttributeValue.String("2"))
      assertTrue(map2.get("b").contains(AttributeValue.String("2")))
    },
    test("JMapView.linked.builder clone function invoked on updated") {
      val builder = JMapView.linked.builder[String, AttributeValue]
      builder.addOne("a", AttributeValue.String("1"))
      val map     = builder.result
      val map2    = map.updated("b", AttributeValue.String("2"))
      assertTrue(map2.get("b").contains(AttributeValue.String("2")))
    },
    test("JMapView.linked.single clone function invoked on updated") {
      val map  = JMapView.linked.single("k", AttributeValue.String("v"))
      val map2 = map.updated("k2", AttributeValue.String("v2"))
      assertTrue(map2.get("k2").contains(AttributeValue.String("v2")))
    },
    test("foreachEntry iterates via JMapView path") {
      val jm    = new java.util.HashMap[String, AttributeValue]()
      jm.put("a", AttributeValue.String("1"))
      val m     = AttrMap.fromJavaMap(jm)
      var found = false
      m.foreachEntry { (k, _) => if (k == "a") found = true }
      assertTrue(found)
    },
    test("foreachEntry iterates via regular Scala map path") {
      val m     = AttrMap(Map("a" -> AttributeValue.String("1")))
      var found = false
      m.foreachEntry { (k, _) => if (k == "a") found = true }
      assertTrue(found)
    }
  )

  private val avMapJMapViewSuite = suite("AttributeValue.Map.JMapView")(
    test("hash.builder addOne stores AttributeValue.String keys") {
      val map = JMapView.hash
        .builder[AttributeValue.String, AttributeValue]
        .addOne(AttributeValue.String("k"), AttributeValue.String("v"))
        .result
      assertTrue(map.get(AttributeValue.String("k")).contains(AttributeValue.String("v")))
    },
    test("hash.single creates single-entry map with AttributeValue.String key") {
      val map = JMapView.hash.single(AttributeValue.String("k"), AttributeValue.Number(BigDecimal(1)))
      assertTrue(
        map.get(AttributeValue.String("k")).contains(AttributeValue.Number(BigDecimal(1))) &&
          map.size == 1
      )
    },
    test("linked.builder addOne stores AttributeValue.String keys") {
      val map = JMapView.linked
        .builder[AttributeValue.String, AttributeValue]
        .addOne(AttributeValue.String("x"), AttributeValue.Bool(true))
        .result
      assertTrue(map.get(AttributeValue.String("x")).contains(AttributeValue.Bool(true)))
    },
    test("linked.single creates single-entry map with AttributeValue.String key") {
      val map = JMapView.linked.single(AttributeValue.String("y"), AttributeValue.Null)
      assertTrue(map.get(AttributeValue.String("y")).contains(AttributeValue.Null))
    },
    test("getNullable returns value for existing key") {
      val map  = JMapView.hash
        .builder[AttributeValue.String, AttributeValue]
        .addOne(AttributeValue.String("k"), AttributeValue.String("v"))
        .result
      val jmap = map.asInstanceOf[JMapView[AttributeValue.String, AttributeValue]]
      assertTrue(jmap.getNullable(AttributeValue.String("k")) == AttributeValue.String("v"))
    },
    test("getNullable returns null for missing key") {
      val map  = JMapView.hash.builder[AttributeValue.String, AttributeValue].result
      val jmap = map.asInstanceOf[JMapView[AttributeValue.String, AttributeValue]]
      assertTrue(jmap.getNullable(AttributeValue.String("missing")) == null)
    },
    test("updated with AttributeValue value produces new map with added entry") {
      val map  = JMapView.hash
        .builder[AttributeValue.String, AttributeValue]
        .addOne(AttributeValue.String("a"), AttributeValue.String("1"))
        .result
      val map2 = map.updated(AttributeValue.String("b"), AttributeValue.String("2"))
      assertTrue(
        map2.get(AttributeValue.String("b")).contains(AttributeValue.String("2")) &&
          map.get(AttributeValue.String("b")).isEmpty
      )
    },
    test("removed returns new map without the key") {
      val map  = JMapView.hash
        .builder[AttributeValue.String, AttributeValue]
        .addOne(AttributeValue.String("a"), AttributeValue.String("1"))
        .addOne(AttributeValue.String("b"), AttributeValue.String("2"))
        .result
      val map2 = map.removed(AttributeValue.String("a"))
      assertTrue(
        map2.get(AttributeValue.String("a")).isEmpty &&
          map2.get(AttributeValue.String("b")).contains(AttributeValue.String("2"))
      )
    },
    test("builder.++= adds multiple entries") {
      val builder = JMapView.hash.builder[AttributeValue.String, AttributeValue]
      builder ++= List(
        AttributeValue.String("x") -> AttributeValue.Bool(true),
        AttributeValue.String("y") -> AttributeValue.Null
      )
      val map     = builder.result
      assertTrue(
        map.get(AttributeValue.String("x")).contains(AttributeValue.Bool(true)) &&
          map.get(AttributeValue.String("y")).contains(AttributeValue.Null)
      )
    },
    test("builder.clear empties the builder") {
      val builder = JMapView.hash.builder[AttributeValue.String, AttributeValue]
      builder.addOne(AttributeValue.String("k"), AttributeValue.Null)
      builder.clear()
      assertTrue(builder.result.isEmpty)
    }
  )
}
