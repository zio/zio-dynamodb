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

/**
 * Controls how the codec handles the format difference between the legacy
 * `zio-dynamodb` schema1 codec and the new `DynamoDBCodecDeriver` codec.
 *
 * The 2.x formats are supported for the whole 3.x line, so a table can stay on
 * `ReadBothWriteOld` for good: rewriting a table to the new format costs a read
 * and a write per item. `ReadBothWriteNew` writes the new format while still
 * reading old items, and `ReadNewWriteNew` reads and writes only the new one.
 */
sealed abstract class Schema1Compat

object Schema1Compat {

  /** Write and read only the new format. Default for new deployments. */
  case object ReadNewWriteNew extends Schema1Compat

  /**
   * Write old (schema1) format; decode both old and new. Safe alongside
   * services still on 2.x, and can be kept permanently.
   */
  case object ReadBothWriteOld extends Schema1Compat

  /**
   * Write new format; decode both old and new, so items written by 2.x still
   * decode and take the new form when next written.
   */
  case object ReadBothWriteNew extends Schema1Compat
}
