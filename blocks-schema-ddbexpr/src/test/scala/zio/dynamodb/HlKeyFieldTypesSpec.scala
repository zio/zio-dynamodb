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
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ UnencodableValue, UnsupportedOperation }
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._

import java.time.Instant
import java.util.UUID
import scala.util.Try

object HlKeyFieldTypesSpec extends ZIOSpecDefault {

  // Key fields DynamoDB can't take: it accepts only a string, number or binary.
  final case class Odd(map: Map[String, String], list: List[String], flag: Boolean, opt: Option[String])
  object Odd extends CompanionOptics[Odd] {
    implicit val schema: Schema[Odd]        = Schema.derived
    val map: Lens[Odd, Map[String, String]] = $(_.map)
    val list: Lens[Odd, List[String]]       = $(_.list)
    val flag: Lens[Odd, Boolean]            = $(_.flag)
    val opt: Lens[Odd, Option[String]]      = $(_.opt)
  }

  sealed trait Colour
  object Colour {
    case object Red  extends Colour
    case object Blue extends Colour
    implicit val schema: Schema[Colour] = Schema.derived
  }

  // Key fields stored as a string, number or binary - including types a fixed list of key types tends to miss.
  final case class Fine(
    s: String,
    i: Int,
    l: Long,
    bd: BigDecimal,
    bytes: Chunk[Byte],
    at: Instant,
    uuid: UUID,
    colour: Colour,
    opt: Option[String]
  )
  object Fine extends CompanionOptics[Fine] {
    implicit val schema: Schema[Fine]   = Schema.derived
    val s: Lens[Fine, String]           = $(_.s)
    val i: Lens[Fine, Int]              = $(_.i)
    val l: Lens[Fine, Long]             = $(_.l)
    val bd: Lens[Fine, BigDecimal]      = $(_.bd)
    val bytes: Lens[Fine, Chunk[Byte]]  = $(_.bytes)
    val at: Lens[Fine, Instant]         = $(_.at)
    val uuid: Lens[Fine, UUID]          = $(_.uuid)
    val colour: Lens[Fine, Colour]      = $(_.colour)
    val opt: Lens[Fine, Option[String]] = $(_.opt)
  }

  private val odds  = DdbExprApi.Table[Odd]("odds")
  private val fines = DdbExprApi.Table[Fine]("fines")

  // A broken hand-written field codec that returns null rather than an AttributeValue.
  private val nulling: DynamoDBCodec[String] = new DynamoDBCodec[String] {
    def encoder: Encoder[String] = _ => null
    def decoder: Decoder[String] = av => FromAttributeValue[String].fromAttributeValue(av)
  }
  private val nullKeys                       =
    DdbExprApi.Table("fines", Fine.schema.deriving(DynamoDBCodecDeriver).instance(Fine.s, nulling).derive)

  private def run[A](q: DynamoDBQuery[_, A]): Either[Throwable, A] = Try(DummyIOInterpreter.run(q).unsafeRun()).toEither

  private def failsAsKeyType(key: String, storedAs: String): Assertion[Either[Throwable, Any]] =
    isLeft(
      hasProblemKinds(classOf[UnsupportedOperation]) &&
        hasProblem[UnsupportedOperation](
          hasField("message", _.message, containsString(s"key '$key' is stored as $storedAs"))
        )
    )

  def spec = suite("High-Level key fields")(
    test("a key on a field stored as a map, list, boolean or null fails in F before sending, naming the field") {
      assert(run(get(odds)(Odd.map.partitionKey === Map("a" -> "b"))))(failsAsKeyType("map", "a map")) &&
      assert(run(get(odds)(Odd.list.partitionKey === List("a"))))(failsAsKeyType("list", "a list")) &&
      assert(run(get(odds)(Odd.flag.partitionKey === true)))(failsAsKeyType("flag", "a boolean")) &&
      assert(run(get(odds)(Odd.opt.partitionKey === None)))(failsAsKeyType("opt", "null"))
    },
    suite("a key on a field stored as a string, number or binary runs")(
      // One named test per type, so a regression says which type broke and shows its error.
      List[(String, DynamoDBQuery[Fine, Any])](
        "String"      -> get(fines)(Fine.s.partitionKey === "a"),
        "Int"         -> get(fines)(Fine.i.partitionKey === 1),
        "Long"        -> get(fines)(Fine.l.partitionKey === 1L),
        "BigDecimal"  -> get(fines)(Fine.bd.partitionKey === BigDecimal("1.5")),
        "Chunk[Byte]" -> get(fines)(Fine.bytes.partitionKey === Chunk[Byte](1, 2)),
        "Instant"     -> get(fines)(Fine.at.partitionKey === Instant.parse("2026-12-16T10:15:30.123456789Z")),
        "UUID"        -> get(fines)(Fine.uuid.partitionKey === UUID.fromString("00000000-0000-0000-0000-000000000001")),
        "enum"        -> get(fines)(Fine.colour.partitionKey === Colour.Red),
        "Some"        -> get(fines)(Fine.opt.partitionKey === Some("a"))
      ).map { case (name, q) => test(s"$name key runs")(assert(run(q))(isRight(anything))) }: _*
    ),
    test("a partition key and a sort key that both can't be keys report two problems") {
      val q = get(odds)(Odd.map.partitionKey === Map("a" -> "b") && Odd.list.sortKey === List("c"))
      assert(run(q))(isLeft(hasProblemKinds(classOf[UnsupportedOperation], classOf[UnsupportedOperation])))
    },
    test("a sort-key range on a field stored as a list fails too, and between reports both bounds") {
      // Range operators on a key aren't limited to ordered types at compile time, so a list sort key compiles.
      val gt      = query(odds, 10).whereKey(Odd.opt.partitionKey === Some("p") && Odd.list.sortKey > List("a"))
      val between =
        query(odds, 10).whereKey(Odd.opt.partitionKey === Some("p") && Odd.list.sortKey.between(List("a"), List("b")))
      assert(run(gt))(failsAsKeyType("list", "a list")) &&
      assert(run(between))(isLeft(hasProblemKinds(classOf[UnsupportedOperation], classOf[UnsupportedOperation])))
    },
    test("a codec that returns null for a key value fails in F with UnencodableValue, not a NullPointerException") {
      assert(run(get(nullKeys)(Fine.s.partitionKey === "a")))(
        isLeft(
          hasProblemKinds(classOf[UnencodableValue]) &&
            hasProblem[UnencodableValue](hasField("message", _.message, containsString("its codec returned null")))
        )
      )
    },
    test("query's whereKey and batchGet check their keys the same way") {
      val q = query(odds, 10).whereKey(Odd.flag.partitionKey === true)
      val b = batchGet(odds)(List(Map("a" -> "b")))(m => Odd.map.partitionKey === m)
      assert(run(q))(failsAsKeyType("flag", "a boolean")) && assert(run(b))(failsAsKeyType("map", "a map"))
    }
  )
}
