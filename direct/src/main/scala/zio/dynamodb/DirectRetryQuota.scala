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

import java.util.concurrent.atomic.AtomicInteger
import zio.dynamodb.DirectInterpreter.Id

object DirectRetryQuota {

  private final class AtomicBacked(capacity: Int) extends RetryQuota[Id] {
    private val balance = new AtomicInteger(capacity)

    def tryConsume(cost: Int): Boolean = {
      def loop(): Boolean = {
        val current = balance.get()
        if (current < cost) false
        else if (balance.compareAndSet(current, current - cost)) true
        else loop()
      }
      loop()
    }

    def credit(amount: Int): Unit = {
      def loop(): Unit = {
        val current = balance.get()
        val next    = math.min(capacity, current + amount)
        if (!balance.compareAndSet(current, next)) loop()
      }
      loop()
    }
  }

  /**
   * AWS's own token-bucket shape: starts at `capacity` (500, matching AWS's own default),
   * debited per retry attempt via `tryConsume`, credited back on success via `credit`, capped
   * at `capacity` so a long healthy streak can't accumulate more than the starting balance.
   */
  def standard(capacity: Int = 500): RetryQuota[Id] = {
    require(capacity >= 0, s"capacity must be >= 0, got $capacity")
    new AtomicBacked(capacity)
  }
}
