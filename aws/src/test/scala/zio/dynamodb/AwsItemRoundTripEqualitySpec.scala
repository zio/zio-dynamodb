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

import software.amazon.awssdk.services.dynamodb.model.{ AttributeValue => AwsAttrValue }
import zio.blocks.chunk.Chunk
import zio.test._

import java.util.{ HashMap => JHashMap }
import scala.collection.immutable.ArraySeq

// An item AWS hands back (an unprocessed write, say) is decoded into different collections than the ones the item was
// built with - a List's values come back in a mutable Buffer, a Map's in an immutable Map - yet it must equal, and hash
// like, the item that was sent, so a returned write can be found among the writes a batch sent.
object AwsItemRoundTripEqualitySpec extends ZIOSpecDefault {

  private def roundTrip(item: Item): Item = AwsCodecs.fromAwsItem(AwsCodecs.toAwsItem(item))

  private def bytes(bs: Byte*): Iterable[Byte] = Chunk.fromIterable(bs)

  private val nested: AttributeValue.Map = AttributeValue.Map(
    JMapView.linked
      .builder[AttributeValue.String, AttributeValue]
      .addOne(AttributeValue.String("city"), AttributeValue.String("Leeds"))
      .addOne(AttributeValue.String("tags"), AttributeValue.List(Chunk(AttributeValue.String("a"))))
      .result
  )

  // Every attribute type, built with the collections the library itself builds them with.
  private val everyType: Item = Item(
    Map[String, AttributeValue](
      "string"      -> AttributeValue.String("abc"),
      "int"         -> AttributeValue.Number(BigDecimal(42)),
      "decimal"     -> AttributeValue.Number(BigDecimal("1.50")),
      "large"       -> AttributeValue.Number(BigDecimal("12345678901234567890123456789012345678")),
      "bool"        -> AttributeValue.Bool(true),
      "null"        -> AttributeValue.Null,
      "binary"      -> AttributeValue.Binary(Array[Byte](1, 2, 3)),
      "binarySet"   -> AttributeValue.BinarySet(Set(bytes(1, 2), bytes(3))),
      "stringSet"   -> AttributeValue.StringSet(Set("x", "y")),
      "numberSet"   -> AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal("2.5"))),
      "chunkList"   -> AttributeValue.List(Chunk(AttributeValue.Number(BigDecimal(1)), AttributeValue.String("two"))),
      "arraySeq"    -> AttributeValue.List(ArraySeq(AttributeValue.Bool(false), AttributeValue.Null)),
      "scalaList"   -> AttributeValue.List(List(AttributeValue.String("p"))),
      "emptyList"   -> AttributeValue.List(Chunk.empty),
      "map"         -> nested,
      "listOfMaps"  -> AttributeValue.List(Chunk(nested, nested)),
      "mapOfLists"  -> AttributeValue.Map(Map(AttributeValue.String("l") -> AttributeValue.List(Chunk(nested)))),
      "emptyMap"    -> AttributeValue.Map.empty,
      "binaryInMap" -> AttributeValue.Map(Map(AttributeValue.String("b") -> AttributeValue.Binary(Array[Byte](9))))
    )
  )

  def spec = suite("An item sent to AWS and decoded back")(
    test("equals and hashes like the item sent, for every attribute type") {
      val back = roundTrip(everyType)
      assertTrue(back == everyType, back.hashCode == everyType.hashCode)
    },
    test("is found among the items sent, as a put's leftover is matched") {
      val other = Item("id" -> "other")
      val sent  = Set[Batch.Write](Batch.Put(everyType), Batch.Put(other), Batch.Delete(PrimaryKey("id" -> "k")))
      assertTrue(
        sent.contains(Batch.Put(roundTrip(everyType))),
        sent.contains(Batch.Delete(roundTrip(PrimaryKey("id" -> "k"))))
      )
    },
    test("a number AWS writes in another form still equals and hashes like the one sent") {
      def fromAws(n: String): AttributeValue = {
        val jm = new JHashMap[String, AwsAttrValue]()
        jm.put("n", AwsAttrValue.builder().n(n).build())
        AwsCodecs.fromAwsItem(jm).map("n")
      }
      val hundred                            = AttributeValue.Number(BigDecimal(100))
      val decimal                            = AttributeValue.Number(BigDecimal("1.50"))
      assertTrue(
        fromAws("1E+2") == hundred,
        fromAws("1E+2").hashCode == hundred.hashCode,
        fromAws("1.5") == decimal,
        fromAws("1.5").hashCode == decimal.hashCode
      )
    },
    test(
      "leaves out an empty set, at the top level and inside a List or Map, yet a batchWrite leftover still matches"
    ) {
      val withEmptySets = Item(
        Map[String, AttributeValue](
          "id"   -> AttributeValue.String("c1"),
          "tags" -> AttributeValue.StringSet(Set.empty),
          "list" -> AttributeValue.List(Chunk(AttributeValue.NumberSet(Set.empty), AttributeValue.String("kept"))),
          "map"  -> AttributeValue.Map(Map(AttributeValue.String("bytes") -> AttributeValue.BinarySet(Set.empty)))
        )
      )
      val asSent        = Item(
        Map[String, AttributeValue](
          "id"   -> AttributeValue.String("c1"),
          "list" -> AttributeValue.List(Chunk(AttributeValue.String("kept"))),
          "map"  -> AttributeValue.Map.empty
        )
      )
      val interp        = new CannedItemInterpreter(
        None,
        batchWrites =
          List(CannedItemInterpreter.batchWriteReply(Map("t" -> Chunk(Batch.Put(roundTrip(withEmptySets))))))
      )
      val result        = interp
        .run(
          DynamoDBQuery
            .batchWrite(List("c1"))(_ => DynamoDBQuery.putItem("t", withEmptySets))
            .withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry)
        )
        .unsafeRun()
      assertTrue(
        roundTrip(withEmptySets) == asSent,
        result.outcome == Batch.BatchOutcome.Incomplete(Chunk("c1"))
      )
    }
  )
}
