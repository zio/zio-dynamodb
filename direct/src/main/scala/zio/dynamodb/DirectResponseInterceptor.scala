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

import java.util.concurrent.atomic.AtomicReference
import zio.blocks.chunk.Chunk
import zio.dynamodb.DirectInterpreter.Id

object DirectResponseInterceptor {

  /** Returned by [[accumulating]]. */
  final case class Accumulating(
    interceptor: ResponseInterceptor[Id],
    results: () => Chunk[DynamoDBResponseMetadata]
  )

  /**
   * Creates a [[ResponseInterceptor]] that accumulates metadata in call order. `results` returns
   * a snapshot of the entries collected so far. Every thread that uses the same interceptor
   * appends to the same list, so create one per logical request to collect its metadata alone.
   */
  def accumulating(): Accumulating = {
    val ref         = new AtomicReference(List.empty[DynamoDBResponseMetadata])
    val interceptor = new ResponseInterceptor[Id] {
      def onResponse(meta: DynamoDBResponseMetadata): Unit = {
        ref.updateAndGet(meta :: _)
        ()
      }
    }
    Accumulating(interceptor, () => Chunk.fromIterable(ref.get.reverse))
  }
}
