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

import scala.concurrent.duration.FiniteDuration
import zio.dynamodb.DirectInterpreter.Id

object DirectRetryPolicies {

  /**
   * A stateful curve keyed by an arbitrary state type `S` (e.g. `Long` for decorrelated
   * jitter's "previous delay"). `next` computes the new state and the delay for this attempt
   * from the current state; returning `None` stops retrying.
   */
  def statefulCustom[S](initial: S)(next: (S, Int) => (S, Option[FiniteDuration])): EffectfulRetryPolicy[Id] =
    new EffectfulRetryPolicy[Id] {
      def newAttempt(): EffectfulRetryPolicy.Attempt[Id] = {
        var state = initial
        new EffectfulRetryPolicy.Attempt[Id] {
          def nextDelay(attempt: Int): Option[FiniteDuration] = {
            val (newState, delay) = next(state, attempt)
            state = newState
            delay
          }
        }
      }
    }

  /** Full-jitter exponential backoff - see `RetryPolicy.fullJitter` for the formula and where its defaults come from. */
  def fullJitter(
    maxRetries: Int = 8,
    baseDelay: FiniteDuration = FiniteDuration(25, "milliseconds"),
    maxDelay: FiniteDuration = FiniteDuration(20, "seconds")
  ): EffectfulRetryPolicy[Id] = {
    val pureAttempt   = RetryPolicy.fullJitter(maxRetries, baseDelay, maxDelay).newAttempt()
    val sharedAttempt = new EffectfulRetryPolicy.Attempt[Id] {
      def nextDelay(attempt: Int): Option[FiniteDuration] = pureAttempt.nextDelay(attempt)
    }
    new EffectfulRetryPolicy[Id] {
      def newAttempt(): EffectfulRetryPolicy.Attempt[Id] = sharedAttempt
    }
  }
}
