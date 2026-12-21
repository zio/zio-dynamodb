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

import java.util.{ HashMap => JHashMap }

/**
 * A DynamoDB item or key - attribute name to [[AttributeValue]] - aliased as `Item` and
 * `PrimaryKey`. Build one with `Item("id" -> 1, "name" -> "John")`.
 */
final case class AttrMap(map: Map[String, AttributeValue]) extends GeneratedFromAttributeValueAs { self =>

  def toAttributeValue: AttributeValue =
    ToAttributeValue.attrMapToAttributeValue.toAttributeValue(self)

  private[dynamodb] def foreachEntry(f: (String, AttributeValue) => Unit): Unit =
    map match {
      case jmap: JMapView[_, _] =>
        val it = jmap.underlying.entrySet().iterator()
        while (it.hasNext) {
          val e = it.next(); f(e.getKey.asInstanceOf[String], e.getValue.asInstanceOf[AttributeValue])
        }
      case m                    =>
        m.foreach { case (k, v) => f(k, v) }
    }

  def +(t: (String, AttributeValue)): AttrMap = AttrMap(map + t)

  /**
   * Reads a required field as `A`: `Left` when it's missing, stored as `NULL` (whatever `A` is), or doesn't decode as
   * `A`. For an optional field use [[find]] or [[getOrElse]]; `get(field).toOption` reads a field ignoring any error.
   */
  def get[A](field: String)(implicit ev: FromAttributeValue[A]): Either[DecodingError, A] =
    map.get(field) match {
      case Some(AttributeValue.Null) => Left(DecodingError.failure("stored as NULL").atName(field))
      case Some(av)                  => inField(field, ev.fromAttributeValue(av))
      case None                      => Left(DecodingError.missingField(field))
    }

  /** Reads a required field holding a map with `f`, without a [[FromAttributeValue]] instance for `A`. */
  def get[A](field: String, f: AttrMap => Either[DecodingError, A]): Either[DecodingError, A] =
    get[AttrMap](field) match {
      case Right(item) => inField(field, f(item))
      case Left(error) => Left(error)
    }

  /**
   * Reads an optional field as `A`: `Right(None)` when it's missing or stored as `NULL`, `Left` when it's present but
   * doesn't decode as `A`.
   */
  def find[A](field: String)(implicit ev: FromAttributeValue[A]): Either[DecodingError, Option[A]] =
    map.get(field) match {
      case None | Some(AttributeValue.Null) => Right(None)
      case Some(av)                         => inField(field, ev.fromAttributeValue(av)).map(Some(_))
    }

  /** Reads an optional field holding a map with `f`, without a [[FromAttributeValue]] instance for `A`. */
  def find[A](field: String, f: AttrMap => Either[DecodingError, A]): Either[DecodingError, Option[A]] =
    find[AttrMap](field) match {
      case Right(Some(item)) => inField(field, f(item)).map(Some(_))
      case Right(None)       => Right(None)
      case Left(error)       => Left(error)
    }

  /**
   * Reads an optional field as `A`: `default` when it's missing or stored as `NULL`, `Left` when it's present but
   * doesn't decode as `A`.
   */
  def getOrElse[A](field: String, default: => A)(implicit ev: FromAttributeValue[A]): Either[DecodingError, A] =
    map.get(field) match {
      case None | Some(AttributeValue.Null) => Right(default)
      case Some(av)                         => inField(field, ev.fromAttributeValue(av))
    }

  // Names the field in a failed result's path; a successful result passes through untouched.
  private def inField[A](field: String, result: Either[DecodingError, A]): Either[DecodingError, A] =
    result match {
      case Left(error) => Left(error.atName(field))
      case right       => right
    }
}

object AttrMap extends GeneratedAttrMapApplies {

  val empty: AttrMap = new AttrMap(Map.empty[String, AttributeValue])

  // Wraps a pre-built Java HashMap without copying it into a Scala HashMap.
  // Used by AwsCodecs to avoid the toMap allocation on the decode hot-path.
  private[dynamodb] def fromJavaMap(jm: JHashMap[String, AttributeValue]): AttrMap =
    AttrMap(new zio.dynamodb.JMapView[String, AttributeValue](jm, m => new JHashMap[String, AttributeValue](m)))

}
