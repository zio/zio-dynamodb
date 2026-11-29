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

package zio.dynamodb.blocks.schema.ddbexpr.proofs

// Scala 2 has no NotGiven, so "not Byte" is the ambiguity trick: notByte matches every type, and for Byte
// the two identical, more specific instances below tie, so the search finds no NotByte[Byte]. On Scala 2
// that failure only drops the enclosing candidate (e.g. HasSize.list), letting the search try the others.
private[ddbexpr] trait NotByteVersionSpecific {
  implicit def notByte[X]: IsList.NotByte[X] = IsList.NotByte.is
  implicit def byte1: IsList.NotByte[Byte]   = IsList.NotByte.is
  implicit def byte2: IsList.NotByte[Byte]   = IsList.NotByte.is
}
