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

import zio.blocks.schema.comptime.Allows
import zio.dynamodb.blocks.DdbGrammar
import zio.dynamodb.compat.||

import scala.annotation.{ implicitNotFound, unused }

/** Evidence that DynamoDB's `size(path)` applies to a field: a string, binary, list, map or set. */
@implicitNotFound("${A} has no DynamoDB size: size applies to string, binary, list, map and set fields")
sealed trait HasSize[A]

object HasSize extends HasSizeLowPriority {
  implicit def list[A](implicit @unused ev: IsList[A]): HasSize[A]   = is
  implicit def map[M <: scala.collection.Map[String, _]]: HasSize[M] = is
}

private[ddbexpr] trait HasSizeLowPriority {
  private[this] val instance: HasSize[Any] = new HasSize[Any] {}
  protected def is[A]: HasSize[A]          = instance.asInstanceOf[HasSize[A]]

  implicit def scalarOrSet[A](implicit
    @unused ev: Allows[A, DdbGrammar.S || DdbGrammar.B || DdbGrammar.NS || DdbGrammar.SS || DdbGrammar.BS]
  ): HasSize[A] = is
}
