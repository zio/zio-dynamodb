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

package zio.dynamodb.blocks.schema

import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ DynamicOptic, DynamicValue, PrimitiveValue }
import zio.dynamodb.DynamoDBError.DecodingError
import zio.dynamodb.{ AttributeValue, Decoder, EmptySets, Encoder, FromAttributeValue, Item, ToAttributeValue }

/**
 * Encodes/decodes between `A` and [[zio.dynamodb.AttributeValue]] — produced by
 * `Schema[A].deriving(DynamoDBCodecDeriver).derive` for a model with a zio-blocks `Schema`,
 * or written by hand for a type that can't derive one. `toItem`/`fromItem` are the bridge to
 * the Low-Level API's `Item`-shaped operations; the High-Level API (`DdbExprApi`/`dsl`)
 * derives and caches one of these per model type automatically.
 */
abstract class DynamoDBCodec[A] {

  private[dynamodb] val valueType: Int = DynamoDBCodec.objectType

  /**
   * Whether this codec writes a number as a `Binary` (a `Byte` under 2.x byte compatibility). DynamoDB orders `Binary`
   * as unsigned bytes, so ordering comparisons on such a field would be wrong. Wrapper and `Option` codecs delegate.
   */
  private[dynamodb] def storesNumberAsBinary: Boolean = false

  // False only for a codec that always writes some other type, so the encoders around it can skip the empty-set check.
  private[dynamodb] def mayWriteEmptySet: Boolean = true

  // The empty set that NULL stands for where leaving one out would lose an element: null unless this codec writes a set
  // and NULL means nothing else to it, as it does to an `Option`.
  private[dynamodb] def emptySetForNull: AttributeValue = null

  // True for an `Option`, which reads NULL as `None`.
  private[dynamodb] def nullIsNone: Boolean = false

  def encoder: Encoder[A]
  def decoder: Decoder[A]

  /**
   * The codec at one optic node inside the value this codec encodes, with the attribute-path segment
   * that node adds. Lets the library resolve an optic against the codec that actually
   * writes the item, rather than restating its naming rules. A codec that doesn't override it (for
   * example a hand-written one) can't be navigated.
   */
  private[dynamodb] def codecAt(node: DynamicOptic.Node): Either[String, DynamoDBCodec.CodecAtSegment] =
    DynamoDBCodec.notNavigable(node)

  private[dynamodb] val recordFieldNames: Chunk[String] = Chunk.empty

  /**
   * Scala field name -> DynamoDB attribute name, for a record-shaped codec. Lets callers
   * resolve an optic's raw field name to the wire name this codec's configuration produced
   * (field-name mapper, `@Modifier.rename`, …). Empty for non-record codecs.
   */
  private[dynamodb] val recordFieldNameMap: Map[String, String] = Map.empty

  /**
   * Encodes `a` directly to an [[Item]] — the bridge between this codec and the LL API's
   *  `DynamoDBQuery.putItem`/`getItem`/etc., which speak `Item`, not `AttributeValue`
   *  directly. Only meaningful for a record-shaped codec (`A` encoding to a top-level
   *  map, i.e. a model used as a whole table item) — throws for a scalar/primitive codec,
   *  which was never going to be a valid whole item anyway.
   */
  def toItem(a: A): Item =
    FromAttributeValue[Item]
      .fromAttributeValue(encoder(a))
      .fold(
        err => throw new IllegalArgumentException(s"codec did not encode to a record/map: ${err.message}"),
        identity
      )

  /**
   * The other direction of [[toItem]]: decodes an [[Item]] (as returned by
   *  `DynamoDBQuery.getItem`/`scan`/`query`) back into `A`.
   */
  def fromItem(item: Item): Either[DecodingError, A] =
    decoder(ToAttributeValue[Item].toAttributeValue(item))

}

// Every codec `DynamoDBCodecDeriver` builds, so a `Table` can tell a derived codec, which can be navigated,
// from a hand-written one, which can't.
private[dynamodb] abstract class DerivedCodec[A] extends DynamoDBCodec[A]

// A derived codec that never writes an empty set: a scalar, record, tuple, list or map.
private[dynamodb] abstract class NonSetCodec[A] extends DerivedCodec[A] {
  override private[dynamodb] def mayWriteEmptySet: Boolean = false
}

private[dynamodb] abstract class SetCodec[A](emptySet: AttributeValue) extends DerivedCodec[A] {
  override private[dynamodb] def emptySetForNull: AttributeValue = emptySet
}

// A set inside a list, map, tuple or `Either`: DynamoDB can't store an empty one, so it's stored as NULL.
private[dynamodb] final class NestedSetCodec[A](underlying: DynamoDBCodec[A]) extends NonSetCodec[A] {
  override private[dynamodb] val valueType: Int                  = underlying.valueType
  override private[dynamodb] val emptySetForNull: AttributeValue = underlying.emptySetForNull

  override private[dynamodb] def codecAt(node: DynamicOptic.Node): Either[String, DynamoDBCodec.CodecAtSegment] =
    underlying.codecAt(node)

  override def encoder: Encoder[A] = { a =>
    val av = underlying.encoder(a)
    if (DynamoDBCodec.isEmptySet(av)) AttributeValue.Null else av
  }

  override def decoder: Decoder[A] =
    av => underlying.decoder(if (av eq AttributeValue.Null) emptySetForNull else av)
}

/** `valueType` tag constants used internally to dispatch on a field's primitive register type without boxing. */
object DynamoDBCodec {
  private[dynamodb] val objectType  = 0
  private[dynamodb] val intType     = 1
  private[dynamodb] val booleanType = 2
  private[dynamodb] val longType    = 3
  private[dynamodb] val byteType    = 4
  private[dynamodb] val charType    = 5
  private[dynamodb] val shortType   = 6
  private[dynamodb] val floatType   = 7
  private[dynamodb] val doubleType  = 8
  private[dynamodb] val unitType    = 9

  // For a record field: `missingIsEmpty`, a missing attribute reads back as an empty collection (or as `None`, for an
  // optional one), so an empty set can be left out; `missingIsNone`, it reads back as `None` (an optional field with no
  // default, or a default of `None`); `omitsNone`, an update setting it to `None` removes the attribute, as `put`
  // leaves it out; `aliases`, the older names (`@Modifier.alias`) the field is also read from. For a sealed trait's case
  // stored under its name, or a side of an `Either`: `oneOfCases`, its parent map holds exactly one such entry.
  private[dynamodb] final class CodecAtSegment(
    val segment: Segment,
    val codec: DynamoDBCodec[Any],
    val missingIsEmpty: Boolean,
    val omitsNone: Boolean,
    val missingIsNone: Boolean,
    val nullSentinel: Boolean,
    val aliases: List[String],
    val oneOfCases: Boolean = false
  )

  private[dynamodb] sealed trait Segment
  private[dynamodb] object Segment {
    case object Transparent             extends Segment
    final case class Name(name: String) extends Segment
    final case class Index(index: Int)  extends Segment
  }

  // The empty value of an optional field, as `put` decides it: an absent `Maybe` for a `Maybe` field (whose present
  // value isn't wrapped, so a `Present(None)` is just `None`), otherwise `None`.
  private[dynamodb] def isEmptyOptional(value: Any, nullSentinel: Boolean): Boolean =
    if (nullSentinel) MaybeSupport.isAbsent(value.asInstanceOf[AnyRef]) else value == None

  // DynamoDB can't store an empty set: a record field holding one is left out of the item instead.
  private[dynamodb] def isEmptySet(av: AttributeValue): Boolean =
    EmptySets.isEmptySet(av)

  private[dynamodb] def nested[A](codec: DynamoDBCodec[A]): DynamoDBCodec[A] =
    if (codec.emptySetForNull eq null) codec else new NestedSetCodec(codec)

  // Also true under a setting that writes 2.x's List form of a set: NULL may come from a codec without that setting.
  private[dynamodb] def mayStoreEmptySetAsNull(codec: DynamoDBCodec[_]): Boolean = codec.isInstanceOf[NestedSetCodec[_]]

  // For a value inside a list, map, tuple or `Either` whose codec isn't a `NestedSetCodec`: an `Option`, or a hand-written one.
  private[dynamodb] def notEmptySet(av: AttributeValue): AttributeValue =
    if (isEmptySet(av))
      throw new IllegalArgumentException(
        "DynamoDB can't store an empty set, and this one can't be stored as NULL, which an Option reads as None: put the " +
          "set in a record of its own"
      )
    else av

  private[dynamodb] def wrongSetElement(expected: String, av: AttributeValue): Nothing =
    throw new IllegalArgumentException(
      s"a DynamoDB ${expected}Set can only hold ${expected}s, but its element codec wrote a ${av.typeName}"
    )

  private[dynamodb] def codecAtSegment(
    segment: Segment,
    codec: DynamoDBCodec[_],
    oneOfCases: Boolean = false
  ): Either[String, CodecAtSegment] =
    Right(
      new CodecAtSegment(
        segment,
        codec.asInstanceOf[DynamoDBCodec[Any]],
        missingIsEmpty = false,
        omitsNone = false,
        missingIsNone = false,
        nullSentinel = false,
        aliases = Nil,
        oneOfCases = oneOfCases
      )
    )

  private[dynamodb] def fieldCodecAt(
    name: String,
    codec: DynamoDBCodec[_],
    missingIsEmpty: Boolean,
    omitsNone: Boolean,
    missingIsNone: Boolean,
    nullSentinel: Boolean,
    aliases: List[String]
  ): Either[String, CodecAtSegment] =
    Right(
      new CodecAtSegment(
        Segment.Name(name),
        codec.asInstanceOf[DynamoDBCodec[Any]],
        missingIsEmpty,
        omitsNone,
        missingIsNone,
        nullSentinel,
        aliases
      )
    )

  private[dynamodb] def notNavigable(node: DynamicOptic.Node): Either[String, CodecAtSegment] =
    node match {
      case DynamicOptic.Node.Field(name)                                                  =>
        Left(s"path segment '$name' is not a record field")
      case DynamicOptic.Node.Case(name)                                                   =>
        Left(s"path segment 'case $name' is not a variant")
      case DynamicOptic.Node.AtIndex(index)                                               =>
        Left(s"'$index' is not a sequence index")
      case DynamicOptic.Node.AtMapKey(DynamicValue.Primitive(PrimitiveValue.String(key))) =>
        Left(s"'$key' is not a map key")
      case DynamicOptic.Node.AtMapKey(key)                                                =>
        Left(s"found map key '$key' — only String keys are supported in DDB")
      case other                                                                          =>
        Left(s"unexpected optic node: $other")
    }
}
