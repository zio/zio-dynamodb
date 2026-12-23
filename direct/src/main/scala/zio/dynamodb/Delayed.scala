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
  final class Pure[A](val value: A)                                 extends Delayed[A]
  final class Suspend[A](val thunk: () => A)                        extends Delayed[A]
  final class Fail(val error: Throwable)                            extends Delayed[Nothing]
  final class Attempt[A](val fa: Delayed[A])                        extends Delayed[Either[Throwable, A]]
  // A step waiting for the value of `fa`.
  sealed abstract class Waiting[A, B](val fa: Delayed[A])           extends Delayed[B]
  final class Map[A, B](fa: Delayed[A], val f: A => B)              extends Waiting[A, B](fa)
  final class FlatMap[A, B](fa: Delayed[A], val f: A => Delayed[B]) extends Waiting[A, B](fa)

  // The Waiting nodes (Map / FlatMap) form a stack: the newest is held in `top`, and older ones go into
  // `below`, created only once two are waiting. Most runs never need it. Written out inline rather than with local
  // helper methods, which would box the `var`s they capture.
  def run[A](delayed: Delayed[A]): A = {
    var current: Delayed[Any]         = delayed
    var top: Delayed[_]               = null
    var below: ArrayDeque[Delayed[_]] = null
    var result: Any                   = null
    var done                          = false
    while (!done) {
      var value: Any         = null
      var hasValue           = false
      while (!hasValue) current match {
        case p: Pure[_]       =>
          value = p.value
          hasValue = true
        case s: Suspend[_]    =>
          value = s.thunk()
          hasValue = true
        case f: Fail          => throw f.error
        case a: Attempt[_]    =>
          value =
            try Right(run(a.fa))
            catch { case NonFatal(t) => Left(t) }
          hasValue = true
        case w: Waiting[_, _] =>
          if (top ne null) {
            if (below eq null) below = new ArrayDeque[Delayed[_]](4)
            below.push(top)
          }
          top = w
          current = w.fa
      }
      var next: Delayed[Any] = null
      while ((next eq null) && !done)
        if (top eq null) {
          result = value
          done = true
        } else {
          val waiting = top
          top = if (below eq null) null else below.poll()
          waiting match {
            case m: Map[_, _]      => value = m.f.asInstanceOf[Any => Any](value)
            case fm: FlatMap[_, _] => next = fm.f.asInstanceOf[Any => Delayed[Any]](value)
            case other             => throw new IllegalStateException(s"Bug in zio-dynamodb: $other waiting for a value")
          }
        }
      if (!done) current = next
    }
    result.asInstanceOf[A]
  }
}
