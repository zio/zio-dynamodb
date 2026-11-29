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
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter, DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.prelude.Newtype
import zio.test._
import zio.test.Assertion._

import java.time.Instant
import java.util.UUID

object DdbExprListAndSizeProofsSpec extends ZIOSpecDefault {

  final case class Inner(n: Int)
  object Inner { implicit val schema: Schema[Inner] = Schema.derived }

  final case class Outer(inner: Inner)
  object Outer { implicit val schema: Schema[Outer] = Schema.derived }

  object Tag extends Newtype[String] {
    implicit val schema: Schema[Tag.Type] = Schema[String].transform(Tag.wrap, Tag.unwrap)
  }

  final case class Shapes(
    outers: List[Outer],
    maps: List[Map[String, Int]],
    uuids: List[UUID],
    instants: List[Instant],
    options: List[Option[Int]],
    tags: List[Tag.Type],
    outerVector: Vector[Outer],
    intArray: Array[Int],
    intChunk: Chunk[Int],
    outerMap: Map[String, Outer],
    byteList: List[Byte],
    byteVector: Vector[Byte],
    byteArray: Array[Byte],
    byteChunk: Chunk[Byte],
    names: Set[String],
    name: String,
    count: Int
  )
  object Shapes extends CompanionOptics[Shapes] {
    implicit val schema: Schema[Shapes]            = Schema.derived
    val outers: Lens[Shapes, List[Outer]]          = $(_.outers)
    val maps: Lens[Shapes, List[Map[String, Int]]] = $(_.maps)
    val uuids: Lens[Shapes, List[UUID]]            = $(_.uuids)
    val instants: Lens[Shapes, List[Instant]]      = $(_.instants)
    val options: Lens[Shapes, List[Option[Int]]]   = $(_.options)
    val tags: Lens[Shapes, List[Tag.Type]]         = $(_.tags)
    val outerVector: Lens[Shapes, Vector[Outer]]   = $(_.outerVector)
    val intArray: Lens[Shapes, Array[Int]]         = $(_.intArray)
    val intChunk: Lens[Shapes, Chunk[Int]]         = $(_.intChunk)
    val outerMap: Lens[Shapes, Map[String, Outer]] = $(_.outerMap)
    val byteList: Lens[Shapes, List[Byte]]         = $(_.byteList)
    val byteVector: Lens[Shapes, Vector[Byte]]     = $(_.byteVector)
    val byteArray: Lens[Shapes, Array[Byte]]       = $(_.byteArray)
    val byteChunk: Lens[Shapes, Chunk[Byte]]       = $(_.byteChunk)
    val names: Lens[Shapes, Set[String]]           = $(_.names)
    val name: Lens[Shapes, String]                 = $(_.name)
    val count: Lens[Shapes, Int]                   = $(_.count)
  }

  private val codec = Shapes.schema.deriving(DynamoDBCodecDeriver).derive

  private val sample: Shapes = Shapes(
    outers = List(Outer(Inner(1))),
    maps = List(Map("a" -> 1)),
    uuids = List(new UUID(0L, 1L)),
    instants = List(Instant.EPOCH),
    options = List(Some(1)),
    tags = List(Tag("t")),
    outerVector = Vector(Outer(Inner(1))),
    intArray = Array(1),
    intChunk = Chunk(1),
    outerMap = Map("k" -> Outer(Inner(1))),
    byteList = List(1.toByte),
    byteVector = Vector(1.toByte),
    byteArray = Array(1.toByte),
    byteChunk = Chunk(1.toByte),
    names = Set("a"),
    name = "n",
    count = 1
  )

  private def render(u: DdbUpdateExpr[Shapes]): String = DdbUpdateExprInterpreter.toAction(u, codec).render.execute._2

  private def stored(field: String): Option[AttributeValue] =
    codec.encoder(sample) match {
      case AttributeValue.Map(m) => m.get(AttributeValue.String(field))
      case _                     => None
    }

  private val notAList: Assertion[Either[String, Unit]] = isLeft(containsString("is not a list field"))

  def spec = suite("DdbExpr - IsList and HasSize proofs for list operations and size")(
    suite("list operations accept any list, whatever its elements")(
      test("appendList, prependList and remove(index) render on nested and non-scalar elements") {
        val updates: List[DdbUpdateExpr[Shapes]] = List(
          Shapes.outers.appendList(Seq(Outer(Inner(2)))),
          Shapes.maps.appendList(Seq(Map("b" -> 2))),
          Shapes.uuids.appendList(Seq(new UUID(0L, 2L))),
          Shapes.instants.appendList(Seq(Instant.EPOCH)),
          Shapes.options.appendList(Seq(Option(2))),
          Shapes.tags.appendList(Seq(Tag("u"))),
          Shapes.outerVector.prependList(Seq(Outer(Inner(2)))),
          Shapes.intArray.appendList(Seq(2)),
          Shapes.intChunk.prependList(Seq(2))
        )
        assert(updates.map(render))(forall(containsString("list_append"))) &&
        assert(render(Shapes.outers.remove(0)))(startsWithString("remove"))
      }
    ),
    suite("list operations reject fields that aren't stored as a list")(
      test("byte sequences, which are stored as a Binary") {
        for {
          list   <- typeCheck("Shapes.byteList.appendList(Seq(1.toByte))")
          vector <- typeCheck("Shapes.byteVector.prependList(Seq(1.toByte))")
          array  <- typeCheck("Shapes.byteArray.appendList(Seq(1.toByte))")
          chunk  <- typeCheck("Shapes.byteChunk.remove(0)")
        } yield assert(list)(notAList) && assert(vector)(notAList) && assert(array)(notAList) &&
          assert(chunk)(notAList)
      },
      test("sets, strings and numbers") {
        for {
          set    <- typeCheck("""Shapes.names.appendList(Seq("b"))""")
          string <- typeCheck("""Shapes.name.appendList(Seq("b"))""")
          number <- typeCheck("Shapes.count.remove(0)")
        } yield assert(set)(notAList) && assert(string)(notAList) && assert(number)(notAList)
      }
    ),
    suite("size")(
      test("applies to lists and maps with nested elements, byte sequences, sets and strings") {
        val expr: DdbExpr[Shapes, Boolean] =
          Shapes.outers.size > 0 && Shapes.outerMap.size > 0 && Shapes.byteList.size > 0 &&
            Shapes.byteChunk.size > 0 && Shapes.names.size > 0 && Shapes.name.size > 0
        assert(DdbExprInterpreter.toConditionExpression(expr, codec))(isRight(anything))
      },
      test("doesn't compile on a number field") {
        assertZIO(typeCheck("Shapes.count.size > 0"))(isLeft(containsString("has no DynamoDB size")))
      }
    ),
    suite("IsList's collection types match what the codec stores")(
      test("non-byte List, Vector, Array and Chunk fields are stored as a DynamoDB list") {
        val listFields =
          List("outers", "maps", "uuids", "instants", "options", "tags", "outerVector", "intArray", "intChunk")
        assert(listFields.map(stored))(forall(isSome(isSubtype[AttributeValue.List](anything))))
      },
      test("byte sequences are stored as a Binary") {
        val byteFields = List("byteList", "byteVector", "byteArray", "byteChunk")
        assert(byteFields.map(stored))(forall(isSome(isSubtype[AttributeValue.Binary](anything))))
      }
    )
  )
}
