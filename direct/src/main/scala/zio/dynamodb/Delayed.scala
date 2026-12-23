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

import java.util.ArrayDeque
import scala.util.control.NonFatal

// The direct interpreter's F: a trampolined description of blocking work, run by `Delayed.run`. A plain `() => A`
// would run each flatMap's continuation inside the previous step's frames, so a long retry loop would overflow the
// stack; `run` keeps the continuations on the heap instead. Only `Attempt` (catching errors) and `zipPar` recurse, as
// deep as the query nests them, not as deep as it retries.
private[dynamodb] sealed abstract class Delayed[+A]

private[dynamodb] object Delayed {
  final class Pure[A](val value: A)                                     extends Delayed[A]
  final class Suspend[A](val thunk: () => A)                            extends Delayed[A]
  final class Fail(val error: Throwable)                                extends Delayed[Nothing]
  final class Attempt[A](val fa: Delayed[A])                            extends Delayed[Either[Throwable, A]]
  final class Map[A, B](val fa: Delayed[A], val f: A => B)              extends Delayed[B]
  final class FlatMap[A, B](val fa: Delayed[A], val f: A => Delayed[B]) extends Delayed[B]

  def run[A](delayed: Delayed[A]): A = {
    var current: Delayed[Any]           = delayed
    var waiting: ArrayDeque[Delayed[_]] = null // Map / FlatMap nodes waiting for the value of their `fa`
    var result: Any                     = null
    var done                            = false
    while (!done) {
      var value: Any         = null
      var hasValue           = false
      while (!hasValue) current match {
        case p: Pure[_]        =>
          value = p.value
          hasValue = true
        case s: Suspend[_]     =>
          value = s.thunk()
          hasValue = true
        case f: Fail           => throw f.error
        case a: Attempt[_]     =>
          value =
            try Right(run(a.fa))
            catch { case NonFatal(t) => Left(t) }
          hasValue = true
        case m: Map[_, _]      =>
          if (waiting eq null) waiting = new ArrayDeque[Delayed[_]]()
          waiting.push(m)
          current = m.fa
        case fm: FlatMap[_, _] =>
          if (waiting eq null) waiting = new ArrayDeque[Delayed[_]]()
          waiting.push(fm)
          current = fm.fa
      }
      var next: Delayed[Any] = null
      while ((next eq null) && !done)
        if ((waiting eq null) || waiting.isEmpty) {
          result = value
          done = true
        } else
          waiting.pop() match {
            case m: Map[_, _]      => value = m.f.asInstanceOf[Any => Any](value)
            case fm: FlatMap[_, _] => next = fm.f.asInstanceOf[Any => Delayed[Any]](value)
            case other             => throw new IllegalStateException(s"Bug in zio-dynamodb: $other waiting for a value")
          }
      if (!done) current = next
    }
    result.asInstanceOf[A]
  }
}
