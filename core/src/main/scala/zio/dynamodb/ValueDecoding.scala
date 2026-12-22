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

// Decoders for the single values both APIs read the same way, so the Low-Level instances and the High-Level codecs
// give the same result and the same error for the same stored value.
private[dynamodb] object ValueDecoding {

  def string(av: AttributeValue): Either[DecodingError, String] =
    av match {
      case AttributeValue.String(s) => Right(s)
      case _                        => Left(DecodingError.typeMismatch("String", av.typeName))
    }

  def boolean(av: AttributeValue): Either[DecodingError, Boolean] =
    av match {
      case AttributeValue.Bool(b) => Right(b)
      case _                      => Left(DecodingError.typeMismatch("Boolean", av.typeName))
    }

  def short(av: AttributeValue): Either[DecodingError, Short] =
    av match {
      case AttributeValue.Number(bd) =>
        if (fitsIn(bd, Short.MinValue, Short.MaxValue)) Right(bd.shortValue) else Left(doesNotFit(bd, "Short"))
      case _                         => Left(notANumber(av))
    }

  def int(av: AttributeValue): Either[DecodingError, Int] =
    av match {
      case AttributeValue.Number(bd) =>
        if (fitsIn(bd, Int.MinValue, Int.MaxValue)) Right(bd.intValue) else Left(doesNotFit(bd, "Int"))
      case _                         => Left(notANumber(av))
    }

  def long(av: AttributeValue): Either[DecodingError, Long] =
    av match {
      case AttributeValue.Number(bd) =>
        if (fitsIn(bd, Long.MinValue, Long.MaxValue)) Right(bd.longValue) else Left(doesNotFit(bd, "Long"))
      case _                         => Left(notANumber(av))
    }

  // Integer types read a Number only when it's a whole number in range: Scala's own conversions would silently drop
  // the fraction or wrap around. The usual Number, a whole number of at most 18 digits, is checked with a Long
  // comparison; anything else takes the much slower exact BigDecimal comparison.
  def fitsIn(bd: BigDecimal, min: Long, max: Long): Boolean = {
    val j = bd.bigDecimal
    if (j.scale == 0 && j.precision <= 18) {
      val l = j.longValue
      l >= min && l <= max
    } else bd.isWhole && bd >= BigDecimal(min) && bd <= BigDecimal(max)
  }

  def doesNotFit(bd: BigDecimal, scalaType: String): DecodingError =
    if (bd.isWhole) DecodingError.failure(s"$bd doesn't fit in $scalaType")
    else DecodingError.failure(s"$bd isn't a whole number, so can't be read as $scalaType")

  // Every element is checked, and every one that doesn't fit is reported; a set element has no position to name.
  def integerSet[A](numbers: Set[BigDecimal], scalaType: String, min: Long, max: Long)(
    convert: BigDecimal => A
  ): Either[DecodingError, Set[A]] = {
    val builder                         = Set.newBuilder[A]
    var errors: DecodingError.Collector = null
    val it                              = numbers.iterator
    while (it.hasNext) {
      val bd = it.next()
      if (fitsIn(bd, min, max)) { if (errors eq null) builder += convert(bd) }
      else {
        if (errors eq null) errors = new DecodingError.Collector
        errors.add(doesNotFit(bd, scalaType))
      }
    }
    if (errors eq null) Right(builder.result()) else Left(errors.result())
  }

  def float(av: AttributeValue): Either[DecodingError, Float] =
    av match {
      case AttributeValue.Number(bd) => Right(bd.floatValue)
      case _                         => Left(notANumber(av))
    }

  def double(av: AttributeValue): Either[DecodingError, Double] =
    av match {
      case AttributeValue.Number(bd) => Right(bd.doubleValue)
      case _                         => Left(notANumber(av))
    }

  def bigInt(av: AttributeValue): Either[DecodingError, BigInt] =
    av match {
      case AttributeValue.Number(bd) => if (bd.isWhole) Right(bd.toBigInt) else Left(doesNotFit(bd, "BigInt"))
      case _                         => Left(notANumber(av))
    }

  def bigDecimal(av: AttributeValue): Either[DecodingError, BigDecimal] =
    av match {
      case AttributeValue.Number(bd) => Right(bd)
      case _                         => Left(notANumber(av))
    }

  // A value stored as text, such as an Instant or a LocalDate; `typeName` names the Scala type in the error.
  def parsed[A](av: AttributeValue, typeName: String, parse: String => A): Either[DecodingError, A] =
    av match {
      case AttributeValue.String(s) =>
        try Right(parse(s))
        catch { case _: Exception => Left(DecodingError.failure(s"'$s' isn't a valid $typeName")) }
      case _                        => Left(DecodingError.typeMismatch("String", av.typeName))
    }

  private def notANumber(av: AttributeValue): DecodingError = DecodingError.typeMismatch("Number", av.typeName)
}
