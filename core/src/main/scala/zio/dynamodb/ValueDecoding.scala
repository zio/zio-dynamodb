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
      case AttributeValue.Number(bd) => Right(bd.shortValue)
      case _                         => Left(notANumber(av))
    }

  def int(av: AttributeValue): Either[DecodingError, Int] =
    av match {
      case AttributeValue.Number(bd) => Right(bd.intValue)
      case _                         => Left(notANumber(av))
    }

  def long(av: AttributeValue): Either[DecodingError, Long] =
    av match {
      case AttributeValue.Number(bd) => Right(bd.longValue)
      case _                         => Left(notANumber(av))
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
      case AttributeValue.Number(bd) => Right(bd.toBigInt)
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
