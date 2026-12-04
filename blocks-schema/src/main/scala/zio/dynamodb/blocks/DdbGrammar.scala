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

package zio.dynamodb.blocks

object DdbGrammar {
  import zio.blocks.schema.comptime.Allows
  import Allows._
  import zio.dynamodb.compat.||

  // scalars
  // The numeric types, all stored as a Number by default (and a Set of one as a NumberSet). Under
  // withSchema1ByteCompatibility(ReadBothWriteOld) a standalone Byte is a 1-byte Binary and a Set[Byte] isn't a
  // NumberSet of its elements, so numeric and set operations on them don't work in that mode.
  type N    =
    Primitive.Int || Primitive.Long || Primitive.Float || Primitive.Double || Primitive.Short || Primitive.Byte ||
      Primitive.BigInt || Primitive.BigDecimal || Wrapped[Self]
  type S    = Primitive.String || Wrapped[Self]
  type BOOL = Primitive.Boolean
  type B    = Sequence[Primitive.Byte] || Wrapped[Self]
  // I think we can ignore NULL for incoming Scala types

  type NS = Sequence.Set[N || Wrapped[N]]
  type SS = Sequence.Set[S || Wrapped[S]]
  type BS = Sequence.Set[B]

  // Field types whose stored form DynamoDB orders the same way as the values, for `between`: numbers, strings, byte
  // sequences, and the date / time types whose ISO strings sort in time order (for 4-digit years). Offset and zoned
  // date-times aren't included: their strings carry an offset and vary in width, so they don't sort in time order.
  type Sortable = N || S || B || Primitive.Instant || Primitive.LocalDate || Primitive.LocalDateTime ||
    Primitive.LocalTime || Primitive.YearMonth || Primitive.MonthDay || Primitive.Year

}
