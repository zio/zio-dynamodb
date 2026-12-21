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

import zio.dynamodb.DynamoDBError.DecodingError

private[dynamodb] trait GeneratedFromAttributeValueAs { this: AttrMap =>

  // Every field is read before any is checked, so a Left reports every bad field, not just the first.
  private def valueOf[X](result: Either[DecodingError, X]): X =
    result match {
      case Right(x) => x
      case Left(_)  => throw new IllegalStateException("valueOf called on a Left - a bug in zio-dynamodb")
    }

  private def errorsOf(results: Either[DecodingError, Any]*): DecodingError =
    results.collect { case Left(error) => error }.reduce(_ ++ _)

  def as[A: FromAttributeValue, B: FromAttributeValue, C](field1: String, field2: String)(
    fn: (A, B) => C
  ): Either[DecodingError, C] = {
    val a = get[A](field1)
    val b = get[B](field2)
    if (a.isRight && b.isRight) Right(fn(valueOf(a), valueOf(b)))
    else Left(errorsOf(a, b))
  }

  def as[A: FromAttributeValue, B: FromAttributeValue, C: FromAttributeValue, D](
    field1: String,
    field2: String,
    field3: String
  )(fn: (A, B, C) => D): Either[DecodingError, D] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    if (a.isRight && b.isRight && c.isRight) Right(fn(valueOf(a), valueOf(b), valueOf(c)))
    else Left(errorsOf(a, b, c))
  }

  def as[A: FromAttributeValue, B: FromAttributeValue, C: FromAttributeValue, D: FromAttributeValue, E](
    field1: String,
    field2: String,
    field3: String,
    field4: String
  )(fn: (A, B, C, D) => E): Either[DecodingError, E] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    if (a.isRight && b.isRight && c.isRight && d.isRight) Right(fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d)))
    else Left(errorsOf(a, b, c, d))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F
  ](field1: String, field2: String, field3: String, field4: String, field5: String)(
    fn: (A, B, C, D, E) => F
  ): Either[DecodingError, F] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    if (a.isRight && b.isRight && c.isRight && d.isRight && e.isRight)
      Right(fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d), valueOf(e)))
    else Left(errorsOf(a, b, c, d, e))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G
  ](field1: String, field2: String, field3: String, field4: String, field5: String, field6: String)(
    fn: (A, B, C, D, E, F) => G
  ): Either[DecodingError, G] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    if (a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight)
      Right(fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d), valueOf(e), valueOf(f)))
    else Left(errorsOf(a, b, c, d, e, f))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H
  ](field1: String, field2: String, field3: String, field4: String, field5: String, field6: String, field7: String)(
    fn: (A, B, C, D, E, F, G) => H
  ): Either[DecodingError, H] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    if (a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight)
      Right(fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d), valueOf(e), valueOf(f), valueOf(g)))
    else Left(errorsOf(a, b, c, d, e, f, g))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String
  )(fn: (A, B, C, D, E, F, G, H) => I): Either[DecodingError, I] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    if (a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight)
      Right(fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d), valueOf(e), valueOf(f), valueOf(g), valueOf(h)))
    else Left(errorsOf(a, b, c, d, e, f, g, h))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String
  )(fn: (A, B, C, D, E, F, G, H, I) => J): Either[DecodingError, J] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight
    )
      Right(
        fn(valueOf(a), valueOf(b), valueOf(c), valueOf(d), valueOf(e), valueOf(f), valueOf(g), valueOf(h), valueOf(i))
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String
  )(fn: (A, B, C, D, E, F, G, H, I, J) => K): Either[DecodingError, K] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K) => L): Either[DecodingError, L] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L) => M): Either[DecodingError, M] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M) => N): Either[DecodingError, N] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N) => O): Either[DecodingError, O] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O) => P): Either[DecodingError, P] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P) => Q): Either[DecodingError, Q] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q) => R): Either[DecodingError, R] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R: FromAttributeValue,
    S
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String,
    field18: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R) => S): Either[DecodingError, S] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    val r = get[R](field18)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight && r.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q),
          valueOf(r)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R: FromAttributeValue,
    S: FromAttributeValue,
    T
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String,
    field18: String,
    field19: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S) => T): Either[DecodingError, T] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    val r = get[R](field18)
    val s = get[S](field19)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight && r.isRight && s.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q),
          valueOf(r),
          valueOf(s)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R: FromAttributeValue,
    S: FromAttributeValue,
    T: FromAttributeValue,
    U
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String,
    field18: String,
    field19: String,
    field20: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T) => U): Either[DecodingError, U] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    val r = get[R](field18)
    val s = get[S](field19)
    val t = get[T](field20)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight && r.isRight && s.isRight && t.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q),
          valueOf(r),
          valueOf(s),
          valueOf(t)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R: FromAttributeValue,
    S: FromAttributeValue,
    T: FromAttributeValue,
    U: FromAttributeValue,
    V
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String,
    field18: String,
    field19: String,
    field20: String,
    field21: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U) => V): Either[DecodingError, V] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    val r = get[R](field18)
    val s = get[S](field19)
    val t = get[T](field20)
    val u = get[U](field21)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight && r.isRight && s.isRight && t.isRight && u.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q),
          valueOf(r),
          valueOf(s),
          valueOf(t),
          valueOf(u)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t, u))
  }

  def as[
    A: FromAttributeValue,
    B: FromAttributeValue,
    C: FromAttributeValue,
    D: FromAttributeValue,
    E: FromAttributeValue,
    F: FromAttributeValue,
    G: FromAttributeValue,
    H: FromAttributeValue,
    I: FromAttributeValue,
    J: FromAttributeValue,
    K: FromAttributeValue,
    L: FromAttributeValue,
    M: FromAttributeValue,
    N: FromAttributeValue,
    O: FromAttributeValue,
    P: FromAttributeValue,
    Q: FromAttributeValue,
    R: FromAttributeValue,
    S: FromAttributeValue,
    T: FromAttributeValue,
    U: FromAttributeValue,
    V: FromAttributeValue,
    W
  ](
    field1: String,
    field2: String,
    field3: String,
    field4: String,
    field5: String,
    field6: String,
    field7: String,
    field8: String,
    field9: String,
    field10: String,
    field11: String,
    field12: String,
    field13: String,
    field14: String,
    field15: String,
    field16: String,
    field17: String,
    field18: String,
    field19: String,
    field20: String,
    field21: String,
    field22: String
  )(fn: (A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V) => W): Either[DecodingError, W] = {
    val a = get[A](field1)
    val b = get[B](field2)
    val c = get[C](field3)
    val d = get[D](field4)
    val e = get[E](field5)
    val f = get[F](field6)
    val g = get[G](field7)
    val h = get[H](field8)
    val i = get[I](field9)
    val j = get[J](field10)
    val k = get[K](field11)
    val l = get[L](field12)
    val m = get[M](field13)
    val n = get[N](field14)
    val o = get[O](field15)
    val p = get[P](field16)
    val q = get[Q](field17)
    val r = get[R](field18)
    val s = get[S](field19)
    val t = get[T](field20)
    val u = get[U](field21)
    val v = get[V](field22)
    if (
      a.isRight && b.isRight && c.isRight && d.isRight && e.isRight && f.isRight && g.isRight && h.isRight && i.isRight && j.isRight && k.isRight && l.isRight && m.isRight && n.isRight && o.isRight && p.isRight && q.isRight && r.isRight && s.isRight && t.isRight && u.isRight && v.isRight
    )
      Right(
        fn(
          valueOf(a),
          valueOf(b),
          valueOf(c),
          valueOf(d),
          valueOf(e),
          valueOf(f),
          valueOf(g),
          valueOf(h),
          valueOf(i),
          valueOf(j),
          valueOf(k),
          valueOf(l),
          valueOf(m),
          valueOf(n),
          valueOf(o),
          valueOf(p),
          valueOf(q),
          valueOf(r),
          valueOf(s),
          valueOf(t),
          valueOf(u),
          valueOf(v)
        )
      )
    else Left(errorsOf(a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t, u, v))
  }
}
