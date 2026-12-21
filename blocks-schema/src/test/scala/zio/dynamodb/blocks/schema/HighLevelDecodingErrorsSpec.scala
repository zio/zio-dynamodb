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

import zio.blocks.schema.Schema
import zio.dynamodb.AttributeValue
import zio.test._

import java.time.{ LocalDate, Year }

object HighLevelDecodingErrorsSpec extends ZIOSpecDefault {

  private def message[A: Schema](stored: AttributeValue, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive.decoder(stored).left.toOption.map(_.message)

  def spec = suite("High-Level decoding errors")(
    suite("values only the High-Level API reads")(
      test("BigInt") {
        assertTrue(message[BigInt](AttributeValue.String("1")).contains("expected Number, found String"))
      },
      test("Char") {
        assertTrue(
          message[Char](AttributeValue.Number(1)).contains("expected String, found Number"),
          message[Char](AttributeValue.String("ab")).contains("a Char is stored as a String of one character, found 2")
        )
      },
      test("Unit") {
        assertTrue(
          message[Unit](AttributeValue.String("x")).contains("expected Map, found String"),
          message[Unit](AttributeValue.Map(Map(AttributeValue.String("a") -> AttributeValue.Null)))
            .contains("a Unit is stored as an empty Map, found a Map with entries")
        )
      },
      test("a value stored as text names its Scala type when it doesn't parse") {
        assertTrue(
          message[LocalDate](AttributeValue.String("someday")).contains("'someday' isn't a valid LocalDate"),
          message[LocalDate](AttributeValue.Number(1)).contains("expected String, found Number")
        )
      }
    ),
    suite("values read differently in the 2.x-compatible modes")(
      test("Byte") {
        val compatible = DynamoDBCodecDeriver.withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          message[Byte](AttributeValue.String("1")).contains("expected Number, found String"),
          message[Byte](AttributeValue.String("1"), compatible).contains("expected Number or Binary, found String"),
          message[Byte](AttributeValue.Binary(Array[Byte](1, 2)), compatible)
            .contains("a Byte stored as a Binary needs exactly one byte, found 2")
        )
      },
      test("Year") {
        val compatible = DynamoDBCodecDeriver.withSchema1YearCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          message[Year](AttributeValue.String("2026")).contains("expected Number, found String"),
          message[Year](AttributeValue.Bool(true), compatible).contains("expected Number or String, found Boolean"),
          message[Year](AttributeValue.String("soon"), compatible).contains("'soon' isn't a valid Year")
        )
      }
    )
  )
}
