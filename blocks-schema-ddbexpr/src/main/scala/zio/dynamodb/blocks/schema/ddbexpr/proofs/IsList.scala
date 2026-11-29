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

import zio.blocks.chunk.Chunk

import scala.annotation.{ implicitNotFound, unused }

/**
 * Evidence that a field is stored as a DynamoDB list: a `List`, `Vector`, `Array` or `Chunk` whose
 * element type isn't `Byte` (a byte sequence is stored as a Binary). Only the collection is checked:
 * the table's codec encodes the elements, whatever their type.
 */
@implicitNotFound(
  "${A} is not a list field: this operation needs a List, Vector, Array or Chunk whose element type isn't Byte"
)
sealed trait IsList[A]

object IsList {
  private[this] val instance: IsList[Any] = new IsList[Any] {}
  private def is[A]: IsList[A]            = instance.asInstanceOf[IsList[A]]

  implicit def list[X](implicit @unused ev: NotByte[X]): IsList[List[X]]     = is
  implicit def vector[X](implicit @unused ev: NotByte[X]): IsList[Vector[X]] = is
  implicit def array[X](implicit @unused ev: NotByte[X]): IsList[Array[X]]   = is
  implicit def chunk[X](implicit @unused ev: NotByte[X]): IsList[Chunk[X]]   = is

  /** Found for every type but `Byte`. */
  sealed trait NotByte[X]

  object NotByte extends NotByteVersionSpecific {
    private[this] val instance: NotByte[Any] = new NotByte[Any] {}
    private[ddbexpr] def is[X]: NotByte[X]   = instance.asInstanceOf[NotByte[X]]
  }
}
