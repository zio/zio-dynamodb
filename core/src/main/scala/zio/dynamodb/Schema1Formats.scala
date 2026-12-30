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

import java.time.Instant

/**
 * [[ToAttributeValue]] instances that store `Byte`, `Set[Byte]` and `Instant` the way zio-dynamodb 2.x did, for the
 * Low-Level API on a table that holds items written by 2.x. Import them where you build items, keys and conditions:
 *
 * {{{
 * import zio.dynamodb.Schema1Formats._
 * }}}
 *
 * An imported instance is chosen over the default one (don't also import `ToAttributeValue._`, which makes them
 * ambiguous), so `Item(...)`, `PrimaryKey(...)`, key conditions, conditions and update actions in that scope all write
 * the 2.x form, and keys and `===` match items written by 2.x. In this form an `Instant` doesn't sort in time order
 * within a second, so a range (`>`, `between`, a sort-key range) can include or miss values in its bound's second. The
 * other built-in instances store values the same way 2.x did. Reading needs no import: the default instances read both
 * forms.
 */
object Schema1Formats {

  implicit val schema1ByteToAttributeValue: ToAttributeValue[Byte] = (a: Byte) => AttributeValue.Binary(Array(a))

  implicit val schema1ByteSetToAttributeValue: ToAttributeValue[Set[Byte]] = (a: Set[Byte]) => AttributeValue.Binary(a)

  // `toString` writes 0, 3, 6 or 9 fraction digits, as few as the value needs.
  implicit val schema1InstantToAttributeValue: ToAttributeValue[Instant] = (a: Instant) =>
    AttributeValue.String(a.toString)
}
