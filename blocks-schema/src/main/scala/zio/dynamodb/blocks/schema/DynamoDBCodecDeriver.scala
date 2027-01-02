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

import scala.util.control.NonFatal
import zio.blocks.chunk.{ Chunk, ChunkBuilder }
import zio.blocks.docs.Doc
import zio.blocks.schema._
import zio.blocks.schema.binding.RegisterOffset.RegisterOffset
import zio.blocks.schema.binding._
import zio.blocks.schema.derive.{ BindingInstance, Deriver, InstanceOverride, InstanceOverrideByType }
import zio.blocks.schema.NameMapper
import zio.blocks.schema.json.{ DiscriminatorKind, Json }
import zio.blocks.typeid.{ Owner, TypeId }
import zio.dynamodb.{ AttributeValue, Decoder, Encoder, JMapView, SortableInstant, ValueDecoding }
import zio.dynamodb.DynamoDBError.DecodingError
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver.{ dynamicValueCodec, jsonAVCodec }

import java.time._
import java.time.format.{ DateTimeFormatterBuilder, SignStyle }
import java.time.temporal.ChronoField
import java.util.{ Currency, UUID }

import scala.annotation.tailrec
import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

/**
 * borrows heavily from Andriy Plokhotnyuk's zio-blocks JSON codec https://github.com/zio/zio-blocks
 */
object DynamoDBCodecDeriver
    extends DynamoDBCodecDeriver(
      schema1TupleCompat = Schema1Compat.ReadNewWriteNew,
      schema1ByteSequenceCompat = Schema1Compat.ReadNewWriteNew,
      schema1ByteCompat = Schema1Compat.ReadNewWriteNew,
      schema1YearCompat = Schema1Compat.ReadNewWriteNew,
      schema1InstantCompat = Schema1Compat.ReadNewWriteNew,
      schema1NoneCompat = Schema1Compat.ReadNewWriteNew,
      schema1EnumCompat = Schema1Compat.ReadNewWriteNew,
      discriminatorKind = DiscriminatorKind.Key,
      enumValuesAsStrings = true,
      fieldNameMapper = NameMapper.Identity,
      caseNameMapper = NameMapper.Identity,
      transientNone = true,
      requireOptionFields = false,
      requireCollectionFields = false,
      requireDefaultValueFields = false,
      rejectExtraFields = false
    ) {

  /**
   * Codec for `DynamicValue` stored as native DynamoDB `AttributeValue` types.
   *
   * Wire conventions:
   *   - `DynamicValue.Null`     → `AttributeValue.Null`
   *   - `DynamicValue.unit`     → `AttributeValue.Map` (empty)
   *   - `DynamicValue.Record`   → `AttributeValue.Map` (non-empty)
   *   - `DynamicValue.Sequence` → `AttributeValue.List`
   *   - `DynamicValue.Map`      → `AttributeValue.Map` when every key is a string, otherwise an
   *     `AttributeValue.List` of `{"key": ..., "value": ...}` maps. A non-empty map decodes as a
   *     `Record` or `Sequence`, not a `DynamicValue.Map`; an empty map encodes as
   *     `AttributeValue.Map.empty` and so decodes as `DynamicValue.unit`.
   *   - `DynamicValue.boolean`  → `AttributeValue.Bool`
   *   - Numeric primitives      → `AttributeValue.Number`
   *   - String-like primitives  → `AttributeValue.String`
   *
   * `DynamicValue.Null` and `DynamicValue.unit` use distinct wire types, so they are
   * unambiguous on both encode and decode.
   *
   * '''Known limitation''' — do not use `Option[DynamicValue]` as a field type when
   * the inner value may be `DynamicValue.Null`. The `Option` codec encodes `None` as
   * `AttributeValue.Null`, which is indistinguishable on decode from
   * `Some(DynamicValue.Null)`. Use `DynamicValue` directly instead: `DynamicValue.Null`
   * already carries the null semantic without needing an `Option` wrapper.
   */
  // An encoder returns a plain AttributeValue, so it can only throw; the High-Level API catches this and
  // fails the query in F. BigDecimal's own exception for NaN doesn't say what's wrong.
  private[schema] def finiteDouble(d: Double): BigDecimal =
    if (java.lang.Double.isFinite(d)) BigDecimal.valueOf(d)
    else throw new IllegalArgumentException(s"DynamoDB numbers can't be NaN or infinite; got $d")

  private[schema] def finiteFloat(f: Float): BigDecimal =
    if (java.lang.Float.isFinite(f)) BigDecimal.decimal(f)
    else throw new IllegalArgumentException(s"DynamoDB numbers can't be NaN or infinite; got $f")

  val dynamicValueCodec: DynamoDBCodec[DynamicValue] =
    new DerivedCodec[DynamicValue] {

      override def encoder: Encoder[DynamicValue] =
        (dv: DynamicValue) =>
          dv match {
            case primitive: DynamicValue.Primitive =>
              primitive.value match {
                case _: PrimitiveValue.Unit.type      => AttributeValue.Map.empty
                case v: PrimitiveValue.String         => AttributeValue.String(v.value)
                case v: PrimitiveValue.Boolean        => AttributeValue.Bool(v.value)
                case v: PrimitiveValue.Byte           => AttributeValue.Number(BigDecimal.valueOf(v.value.toLong))
                case v: PrimitiveValue.Short          => AttributeValue.Number(BigDecimal.valueOf(v.value.toLong))
                case v: PrimitiveValue.Int            => AttributeValue.Number(BigDecimal.valueOf(v.value.toLong))
                case v: PrimitiveValue.Long           => AttributeValue.Number(BigDecimal.valueOf(v.value))
                case v: PrimitiveValue.Float          => AttributeValue.Number(finiteFloat(v.value))
                case v: PrimitiveValue.Double         => AttributeValue.Number(finiteDouble(v.value))
                case v: PrimitiveValue.Char           => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.BigInt         => AttributeValue.Number(BigDecimal(v.value))
                case v: PrimitiveValue.BigDecimal     => AttributeValue.Number(BigDecimal(v.value.bigDecimal))
                case v: PrimitiveValue.UUID           => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.Currency       => AttributeValue.String(v.value.getCurrencyCode)
                case v: PrimitiveValue.DayOfWeek      => AttributeValue.String(v.value.name)
                case v: PrimitiveValue.Month          => AttributeValue.String(v.value.name)
                case v: PrimitiveValue.Year           => AttributeValue.Number(BigDecimal.valueOf(v.value.getValue.toLong))
                case v: PrimitiveValue.YearMonth      => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.MonthDay       => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.Duration       => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.Instant        => AttributeValue.String(SortableInstant.format(v.value))
                case v: PrimitiveValue.LocalDate      => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.LocalTime      => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.LocalDateTime  => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.OffsetTime     => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.OffsetDateTime => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.ZonedDateTime  => AttributeValue.String(v.value.toString)
                case v: PrimitiveValue.ZoneId         => AttributeValue.String(v.value.getId)
                case v: PrimitiveValue.ZoneOffset     => AttributeValue.String(v.value.getId)
                case v: PrimitiveValue.Period         => AttributeValue.String(v.value.toString)
              }
            case DynamicValue.Null                 => AttributeValue.Null
            case v: DynamicValue.Variant           =>
              v.value match {
                case record: DynamicValue.Record =>
                  // Key discriminator: {"CaseName": {fields}} — mirrors the default sealed-trait
                  // encoding. Schema.toDynamicValue always produces a Record inner value (empty for
                  // no-field cases), so this branch handles all cases derived from Schema.
                  val builder = JMapView.linked.builder[AttributeValue.String, AttributeValue]
                  builder.addOne(AttributeValue.String(v.caseNameValue), encoder(record))
                  AttributeValue.Map(builder.result)
                case _                           =>
                  AttributeValue.String(v.caseNameValue)
              }
            case sequence: DynamicValue.Sequence   =>
              val builder = ChunkBuilder.make[AttributeValue]()
              val it      = sequence.elements.iterator
              while (it.hasNext) {
                val item = it.next()
                val enc  = encoder(item)
                builder.addOne(enc)
              }
              AttributeValue.List(builder.result())
            case record: DynamicValue.Record       =>
              val builder = JMapView.linked.builder[AttributeValue.String, AttributeValue]
              val fields  = record.fields
              val it      = fields.iterator
              while (it.hasNext) {
                val kv  = it.next()
                val enc = encoder(kv._2)
                builder.addOne(AttributeValue.String(kv._1), enc)
              }
              AttributeValue.Map(builder.result)
            case map: DynamicValue.Map             =>
              val entries       = map.entries
              val keys          = entries.iterator
              var allStringKeys = true
              while (allStringKeys && keys.hasNext) allStringKeys = stringKeyOrNull(keys.next()._1) ne null
              if (allStringKeys) {
                val builder = JMapView.linked.builder[AttributeValue.String, AttributeValue]
                val it      = entries.iterator
                while (it.hasNext) {
                  val kv = it.next()
                  builder.addOne(AttributeValue.String(stringKeyOrNull(kv._1)), encoder(kv._2))
                }
                AttributeValue.Map(builder.result)
              } else {
                val list = ChunkBuilder.make[AttributeValue]()
                val all  = entries.iterator
                while (all.hasNext) {
                  val kv    = all.next()
                  val entry = JMapView.linked.builder[AttributeValue.String, AttributeValue]
                  entry.addOne(AttributeValue.String("key"), encoder(kv._1))
                  entry.addOne(AttributeValue.String("value"), encoder(kv._2))
                  list.addOne(AttributeValue.Map(entry.result))
                }
                AttributeValue.List(list.result())
              }
          }

      private def stringKeyOrNull(key: DynamicValue): String =
        key match {
          case DynamicValue.Primitive(k: PrimitiveValue.String) => k.value
          case _                                                => null
        }

      override def decoder: Decoder[DynamicValue] = {
        case m: AttributeValue.Map if m.value.isEmpty => Right(DynamicValue.unit)
        case AttributeValue.Null                      => Right(DynamicValue.Null)
        case av: AttributeValue.String                => Right(DynamicValue.string(av.value))
        case av: AttributeValue.Number                =>
          val bd: BigDecimal = av.value
          val longValue      = bd.bigDecimal.longValue
          // Start with BigDecimal and attempt to narrow down to the smallest numeric type
          val dv             = if (bd == BigDecimal(longValue)) {
            val intValue = longValue.toInt
            if (longValue == intValue) DynamicValue.int(intValue)
            else DynamicValue.long(longValue)
          } else DynamicValue.bigDecimal(bd)
          Right(dv)
        case av: AttributeValue.List                  =>
          val builder                         = ChunkBuilder.make[DynamicValue]()
          val it                              = av.value.iterator
          var errors: DecodingError.Collector = null
          var index                           = 0
          while (it.hasNext) {
            decoder(it.next()) match {
              case Right(dv) => if (errors eq null) builder.addOne(dv)
              case Left(err) =>
                if (errors eq null) errors = new DecodingError.Collector
                errors.addAtIndex(err, index)
            }
            index += 1
          }
          if (errors eq null) Right(new DynamicValue.Sequence(builder.result()))
          else Left(errors.result())
        case av: AttributeValue.Bool                  =>
          Right(DynamicValue.boolean(av.value))
        case av: AttributeValue.Map                   =>
          val builder                         = ChunkBuilder.make[(String, DynamicValue)]()
          val it                              = av.value.iterator
          var errors: DecodingError.Collector = null
          while (it.hasNext) {
            val kv = it.next()
            decoder(kv._2) match {
              case Right(dv) => if (errors eq null) builder.addOne((kv._1.value, dv))
              case Left(err) =>
                if (errors eq null) errors = new DecodingError.Collector
                errors.addAtName(err, kv._1.value)
            }
          }
          if (errors eq null) Right(new DynamicValue.Record(builder.result()))
          else Left(errors.result())
        case av                                       =>
          Left(DecodingError.failure(s"a ${av.typeName} can't be read as a DynamicValue"))
      }

    }

  /**
   * Codec for ZIO Blocks `Json`, stored as native attribute values: an object as a `Map`, an array as
   * a `List`, and strings, numbers, booleans and `null` as their DynamoDB counterparts. A set doesn't
   * decode.
   */
  val jsonAVCodec: DynamoDBCodec[Json] =
    new DerivedCodec[Json] {

      override def encoder: Encoder[Json] = {
        case obj: Json.Object  =>
          val b  = JMapView.linked.builder[AttributeValue.String, AttributeValue]
          val it = obj.value.iterator
          while (it.hasNext) { val kv = it.next(); b.addOne(AttributeValue.String(kv._1), encoder(kv._2)) }
          AttributeValue.Map(b.result)
        case arr: Json.Array   =>
          val len = arr.value.size
          val avs = new Array[AttributeValue](len)
          var idx = 0
          val it  = arr.value.iterator
          while (it.hasNext) { avs(idx) = encoder(it.next()); idx += 1 }
          AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
        case str: Json.String  => AttributeValue.String(str.value)
        case num: Json.Number  => AttributeValue.Number(num.value)
        case boo: Json.Boolean => AttributeValue.Bool(boo.value)
        case Json.Null         => AttributeValue.Null
      }

      override def decoder: Decoder[Json] = {
        case av: AttributeValue.Map    =>
          var errors: DecodingError.Collector = null
          val b                               = ChunkBuilder.make[(String, Json)]()
          val it                              = av.value.iterator
          while (it.hasNext) {
            val kv = it.next()
            decoder(kv._2) match {
              case Right(j)  => if (errors eq null) b.addOne((kv._1.value, j))
              case Left(err) =>
                if (errors eq null) errors = new DecodingError.Collector
                errors.addAtName(err, kv._1.value)
            }
          }
          if (errors eq null) Right(new Json.Object(b.result())) else Left(errors.result())
        case av: AttributeValue.List   =>
          var errors: DecodingError.Collector = null
          val b                               = ChunkBuilder.make[Json]()
          val it                              = av.value.iterator
          var index                           = 0
          while (it.hasNext) {
            decoder(it.next()) match {
              case Right(j)  => if (errors eq null) b.addOne(j)
              case Left(err) =>
                if (errors eq null) errors = new DecodingError.Collector
                errors.addAtIndex(err, index)
            }
            index += 1
          }
          if (errors eq null) Right(new Json.Array(b.result())) else Left(errors.result())
        case av: AttributeValue.String => Right(new Json.String(av.value))
        case av: AttributeValue.Number => Right(Json.Number(av.value))
        case av: AttributeValue.Bool   => Right(Json.Boolean(av.value))
        case AttributeValue.Null       => Right(Json.Null)
        case av                        => Left(DecodingError.failure(s"a ${av.typeName} can't be read as Json"))
      }
    }
}

/**
 * Derives a [[DynamoDBCodec]] from a ZIO Blocks `Schema`: `Schema[A].deriving(DynamoDBCodecDeriver).derive`.
 * Immutable - each `withXxx` returns a new deriver. In the setting names, "transient" leaves a value
 * out of the encoded item and "require" makes a missing key a decode error; every setting and its
 * default is listed in the codec reference (`docs/reference/codec.md`). A High-Level `Table` takes
 * a codec derived this way: `Table(name, codec)`.
 */
class DynamoDBCodecDeriver private (
  schema1TupleCompat: Schema1Compat,
  schema1ByteSequenceCompat: Schema1Compat,
  schema1ByteCompat: Schema1Compat,
  schema1YearCompat: Schema1Compat,
  schema1InstantCompat: Schema1Compat,
  schema1NoneCompat: Schema1Compat,
  schema1EnumCompat: Schema1Compat,
  discriminatorKind: DiscriminatorKind,
  enumValuesAsStrings: Boolean,
  fieldNameMapper: NameMapper,
  caseNameMapper: NameMapper,
  transientNone: Boolean,
  requireOptionFields: Boolean,
  requireCollectionFields: Boolean, // Schema1 codecs assumes this is false
  requireDefaultValueFields: Boolean,
  rejectExtraFields: Boolean
) extends Deriver[DynamoDBCodec] { self =>

  def withSchema1TupleCompatibility(v: Schema1Compat): DynamoDBCodecDeriver                   =
    copy(schema1TupleCompat = v)
  def withSchema1ByteSequenceCompatibility(v: Schema1Compat): DynamoDBCodecDeriver            =
    copy(schema1ByteSequenceCompat = v)
  def withSchema1ByteCompatibility(v: Schema1Compat): DynamoDBCodecDeriver                    =
    copy(schema1ByteCompat = v)
  def withSchema1YearCompatibility(v: Schema1Compat): DynamoDBCodecDeriver                    =
    copy(schema1YearCompat = v)
  def withEnumValuesAsStrings(enumValuesAsStrings: Boolean): DynamoDBCodecDeriver             =
    copy(enumValuesAsStrings = enumValuesAsStrings)
  def withFieldNameMapper(fieldNameMapper: NameMapper): DynamoDBCodecDeriver                  = copy(fieldNameMapper = fieldNameMapper)
  def withCaseNameMapper(caseNameMapper: NameMapper): DynamoDBCodecDeriver                    = copy(caseNameMapper = caseNameMapper)
  def withTransientNone(transientNone: Boolean): DynamoDBCodecDeriver                         = copy(transientNone = transientNone)
  def withDiscriminatorKind(discriminatorKind: DiscriminatorKind): DynamoDBCodecDeriver       =
    copy(discriminatorKind = discriminatorKind)
  def withRequiredCollectionFields(requireCollectionFields: Boolean): DynamoDBCodecDeriver    =
    copy(requireCollectionFields = requireCollectionFields)
  def withRequireDefaultValueFields(requireDefaultValueFields: Boolean): DynamoDBCodecDeriver =
    copy(requireDefaultValueFields = requireDefaultValueFields)
  def withRejectExtraFields(rejectExtraFields: Boolean): DynamoDBCodecDeriver                 =
    copy(rejectExtraFields = rejectExtraFields)

  def withRequireOptionFields(requireOptionFields: Boolean): DynamoDBCodecDeriver =
    copy(requireOptionFields = requireOptionFields)

  /**
   * An `Instant` is written with nine fraction digits, so that DynamoDB orders it in time (for years 0000 to 9999). 2.x
   * wrote a variable number, so an existing item's `Instant` key no longer matches: use `ReadBothWriteOld` for a table
   * that has one. Both formats are read in every mode.
   */
  def withSchema1InstantCompatibility(v: Schema1Compat): DynamoDBCodecDeriver =
    copy(schema1InstantCompat = v)

  /**
   * How a High-Level update stores an `Option` field set to `None`. By default it removes the attribute, as `put` leaves
   * a `None` field out. 2.x wrote `NULL` instead: use `ReadBothWriteOld` while services on 2.x share the table. Both
   * forms are read in every mode, and only fields `put` leaves out are affected (see `withTransientNone`).
   */
  def withSchema1NoneCompatibility(v: Schema1Compat): DynamoDBCodecDeriver =
    copy(schema1NoneCompat = v)

  /**
   * How a case without fields is stored when other cases of its sealed trait have some: `{"Cash": {}}`, where 2.x wrote
   * `{"Cash": NULL}`. With `DiscriminatorKind.None` it's `{}`, where 2.x wrote `"Cash"`. Conditions match only the form
   * written, so use `ReadBothWriteOld` for a table 2.x wrote. `DiscriminatorKind.Field` stores it as 2.x did.
   *
   * With `DiscriminatorKind.None`, don't move on to `ReadBothWriteNew` if another case can be written as `{}` too, by
   * having no fields or only ones that can be left out: `{}` then reads back as whichever is declared first.
   */
  def withSchema1EnumCompatibility(v: Schema1Compat): DynamoDBCodecDeriver =
    copy(schema1EnumCompat = v)

  private def copy(
    schema1TupleCompat: Schema1Compat = schema1TupleCompat,
    schema1ByteSequenceCompat: Schema1Compat = schema1ByteSequenceCompat,
    schema1ByteCompat: Schema1Compat = schema1ByteCompat,
    schema1YearCompat: Schema1Compat = schema1YearCompat,
    schema1InstantCompat: Schema1Compat = schema1InstantCompat,
    schema1NoneCompat: Schema1Compat = schema1NoneCompat,
    schema1EnumCompat: Schema1Compat = schema1EnumCompat,
    discriminatorKind: DiscriminatorKind = discriminatorKind,
    enumValuesAsStrings: Boolean = enumValuesAsStrings,
    fieldNameMapper: NameMapper = fieldNameMapper,
    caseNameMapper: NameMapper = caseNameMapper,
    transientNone: Boolean = transientNone,
    requireOptionFields: Boolean = requireOptionFields,
    requireCollectionFields: Boolean = requireCollectionFields,
    requireDefaultValueFields: Boolean = requireDefaultValueFields,
    rejectExtraFields: Boolean = rejectExtraFields
  ): DynamoDBCodecDeriver =
    new DynamoDBCodecDeriver(
      schema1TupleCompat,
      schema1ByteSequenceCompat,
      schema1ByteCompat,
      schema1YearCompat,
      schema1InstantCompat,
      schema1NoneCompat,
      schema1EnumCompat,
      discriminatorKind,
      enumValuesAsStrings,
      fieldNameMapper,
      caseNameMapper,
      transientNone,
      requireOptionFields,
      requireCollectionFields,
      requireDefaultValueFields,
      rejectExtraFields
    )

  protected type Elem
  protected type Col[_]
  protected type Key
  protected type Value
  protected type Wrapped
  protected type Map[_, _]
  protected type TC[_]

  // Encodes a tuple as nested right-folded pairs — the schema1 / legacy format.
  // (a, b, c, d) → List(List(List(a, b), c), d)
  private[this] def encodeLegacyTuple(arr: Array[AttributeValue], len: Int): AttributeValue.List =
    if (len == 2)
      AttributeValue.List(scala.collection.immutable.ArraySeq(arr(0), arr(1)))
    else
      AttributeValue.List(scala.collection.immutable.ArraySeq(encodeLegacyTuple(arr, len - 1), arr(len - 1)))

  override def derivePrimitive[A](
    primitiveType: PrimitiveType[A],
    typeId: TypeId[A],
    binding: Binding.Primitive[A],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[A],
    examples: Seq[A]
  ): Lazy[DynamoDBCodec[A]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      Lazy(primitiveType match {
        case _: PrimitiveType.Unit.type      => unitCodec
        case _: PrimitiveType.Boolean        => booleanCodec
        case _: PrimitiveType.Byte           => byteCodec
        case _: PrimitiveType.Short          => shortCodec
        case _: PrimitiveType.Int            => intCodec
        case _: PrimitiveType.Long           => longCodec
        case _: PrimitiveType.Float          => floatCodec
        case _: PrimitiveType.Double         => doubleCodec
        case _: PrimitiveType.Char           => charCodec
        case _: PrimitiveType.String         => stringCodec
        case _: PrimitiveType.BigInt         => bigIntCodec
        case _: PrimitiveType.BigDecimal     => bigDecimalCodec
        case _: PrimitiveType.DayOfWeek      => dayOfWeekCodec
        case _: PrimitiveType.Duration       => durationCodec
        case _: PrimitiveType.Instant        => instantCodec
        case _: PrimitiveType.LocalDate      => localDateCodec
        case _: PrimitiveType.LocalDateTime  => localDateTimeCodec
        case _: PrimitiveType.LocalTime      => localTimeCodec
        case _: PrimitiveType.Month          => monthCodec
        case _: PrimitiveType.MonthDay       => monthDayCodec
        case _: PrimitiveType.OffsetDateTime => offsetDateTimeCodec
        case _: PrimitiveType.OffsetTime     => offsetTimeCodec
        case _: PrimitiveType.Period         => periodCodec
        case _: PrimitiveType.Year           => yearCodec
        case _: PrimitiveType.YearMonth      => yearMonthCodec
        case _: PrimitiveType.ZoneId         => zoneIdCodec
        case _: PrimitiveType.ZoneOffset     => zoneOffsetCodec
        case _: PrimitiveType.ZonedDateTime  => zonedDateTimeCodec
        case _: PrimitiveType.Currency       => currencyCodec
        case _: PrimitiveType.UUID           => uuidCodec
      })
    } else binding.asInstanceOf[BindingInstance[TC, ?, A]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[A]]]

  override def deriveRecord[F[_, _], A](
    fields: IndexedSeq[Term[F, A, _]],
    typeId: TypeId[A],
    binding: Binding.Record[A],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[A],
    examples: Seq[A]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[A]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      val recordBinding = binding.asInstanceOf[Binding.Record[A]]
      if (typeId.isTuple) Lazy {
        var offset                       = 0L
        var fieldInfos: Array[FieldInfo] = null // TODO: investigate recursive cache
        val len                          = fields.length
        val aliasMap                     = new java.util.HashMap[String, FieldInfo](len)
        if (fieldInfos eq null) {
          fieldInfos = new Array[FieldInfo](len)
          val registers = fieldRegisters(fields)
          var idx       = 0
          while (idx < len) {
            val field        = fields(idx)
            val fieldReflect = field.value
            val codec        = D.instance(fieldReflect.metadata).force
            val fieldInfo    = new FieldInfo(
              span = new DynamicOptic.Node.Field(field.name),
              defaultValue = None,
              emptyCollectionConstructor = null,
              offset = offset,
              valueType = registerValueType(registers(idx)),
              isOptional = isOptional(fieldReflect)
            )
            fieldInfo.setCodec(DynamoDBCodec.nested(codec))
            fieldInfos(idx) = fieldInfo
            var name: String = null
            field.modifiers.foreach {
              case m: Modifier.rename    => if (name eq null) name = m.name
              case m: Modifier.alias     => aliasMap.put(m.name, fieldInfo)
              case _: Modifier.transient => fieldInfo.nonTransient = false
              case _                     =>
            }
            if (name eq null) name = fieldNameMapper(field.name)
            aliasMap.put(name, fieldInfo)
            fieldInfo.setName(name)
            offset = RegisterOffset.add(registers(idx).usedRegisters, offset)
            idx += 1
          }
        }
        new NonSetCodec[A] {
          private[this] val deconstructor    = recordBinding.deconstructor
          private[this] val constructor      = recordBinding.constructor
          private[this] val usedRegisters    = offset
          private[this] lazy val fieldCodecs = FieldCodecs.positional(fieldInfos)

          // Encoded as a positional List, so a field is a list index - except in the legacy
          // Schema1 nested-pair format, which has no stable position per field.
          override private[dynamodb] def codecAt(
            node: DynamicOptic.Node
          ): Either[String, DynamoDBCodec.CodecAtSegment] =
            node match {
              case DynamicOptic.Node.Field(n) if schema1TupleCompat == Schema1Compat.ReadBothWriteOld =>
                Left(s"field '$n' is in a tuple stored in the legacy Schema1 format, which has no path")
              case _                                                                                  => FieldCodecs.codecAt(node, fieldCodecs)
            }

          override def encoder: Encoder[A] = { value =>
            val arr: Array[AttributeValue] = new Array[AttributeValue](len)
            val regs                       = Registers(usedRegisters)
            deconstructor.deconstruct(regs, 0, value)
            var idx                        = 0
            while (idx < len) {
              val field  = fieldInfos(idx)
              val offset = field.offset
              val codec  = field.getCodec
              field.getValueType match {
                case DynamoDBCodec.intType     =>
                  val v  = regs.getInt(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Int]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.longType    =>
                  val v  = regs.getLong(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Long]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.booleanType =>
                  val v  = regs.getBoolean(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Boolean]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.byteType    =>
                  val v  = regs.getByte(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Byte]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.charType    =>
                  val v  = regs.getChar(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Char]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.shortType   =>
                  val v  = regs.getShort(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Short]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.floatType   =>
                  val v  = regs.getFloat(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Float]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.doubleType  =>
                  val v  = regs.getDouble(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[Double]].encoder(v)
                  arr(idx) = av
                case DynamoDBCodec.unitType    =>
                  arr(idx) = codec.asInstanceOf[DynamoDBCodec[Unit]].encoder(())
                case DynamoDBCodec.objectType  =>
                  val v  = regs.getObject(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[AnyRef]].encoder(v)
                  arr(idx) = DynamoDBCodec.notEmptySet(av)
                case _                         =>
                  val v  = regs.getObject(offset)
                  val av = codec.asInstanceOf[DynamoDBCodec[AnyRef]].encoder(v)
                  arr(idx) = DynamoDBCodec.notEmptySet(av)
              }
              idx += 1
            }
            if (schema1TupleCompat == Schema1Compat.ReadBothWriteOld) encodeLegacyTuple(arr, len)
            else AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(arr))
          }

          override def decoder: Decoder[A] = { (av: AttributeValue) =>
            val regs                            = Registers(usedRegisters)
            var errors: DecodingError.Collector = null

            def accumulate(e: DecodingError): Unit = {
              if (errors eq null) errors = new DecodingError.Collector
              errors.add(e)
            }

            // `index` is the element's position in the stored List, or -1 in the legacy format, which has none.
            def elementError(e: DecodingError, index: Int): Unit = {
              if (errors eq null) errors = new DecodingError.Collector
              if (index < 0) errors.add(e) else errors.addAtIndex(e, index)
            }

            def setValue(field: FieldInfo, value: AttributeValue, index: Int): Unit =
              field.getValueType match {
                case DynamoDBCodec.intType     =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Int]].decoder(value) match {
                    case Right(v)  => regs.setInt(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.longType    =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Long]].decoder(value) match {
                    case Right(v)  => regs.setLong(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.booleanType =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Boolean]].decoder(value) match {
                    case Right(v)  => regs.setBoolean(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.byteType    =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Byte]].decoder(value) match {
                    case Right(v)  => regs.setByte(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.charType    =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Char]].decoder(value) match {
                    case Right(v)  => regs.setChar(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.shortType   =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Short]].decoder(value) match {
                    case Right(v)  => regs.setShort(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.floatType   =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Float]].decoder(value) match {
                    case Right(v)  => regs.setFloat(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.doubleType  =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[Double]].decoder(value) match {
                    case Right(v)  => regs.setDouble(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
                case DynamoDBCodec.unitType    =>
                  // Unit fields occupy no register. The default codec accepts any value, as before; an
                  // override's decoder still runs so it can reject the attribute.
                  if (field.getCodec ne unitCodec)
                    field.getCodec.asInstanceOf[DynamoDBCodec[Unit]].decoder(value) match {
                      case Left(err) => elementError(err, index)
                      case _         => ()
                    }
                case DynamoDBCodec.objectType  =>
                  field.getCodec.asInstanceOf[DynamoDBCodec[AnyRef]].decoder(value) match {
                    case Right(v)  => regs.setObject(field.offset, v)
                    case Left(err) => elementError(err, index)
                  }
              }

            def decodeLegacy(av: AttributeValue.List): Either[DecodingError, A] = {

              @tailrec
              def setRegisterValueForLastElement(
                avList: Chunk[AttributeValue],
                count: Int
              ): Unit = {
                val len = avList.size
                avList match {
                  case Chunk(avRest, avLastElement) =>
                    val field          = fieldInfos(count)
                    setValue(field, avLastElement, -1)
                    val isNotFinalPair = count > 1
                    avRest match {
                      case l: AttributeValue.List if isNotFinalPair =>
                        setRegisterValueForLastElement(Chunk.fromIterable(l.value), count - 1)
                      case avFirst                                  =>
                        val field = fieldInfos(count - 1) // skip to first element in list
                        setValue(field, avFirst, -1)
                    }
                  case _                            =>
                    accumulate(
                      DecodingError.failure(s"a tuple stored in the 2.x format is a List of 2, found $len elements")
                    )
                }
              }

              setRegisterValueForLastElement(Chunk.fromIterable(av.value), len - 1)

              if (errors eq null) {
                val a = constructor.construct(regs, RegisterOffset.Zero)
                Right(a)
              } else Left(errors.result())

            }

            av match {
              case avList: AttributeValue.List =>
                val size = avList.value.size
                // A 2.x tuple of three or more is a List of 2 whose first element is a List. A pair looks the same
                // in both formats, so it is read as the current one, whose errors carry element indexes.
                if (
                  schema1TupleCompat != Schema1Compat.ReadNewWriteNew && len > 2 && size == 2 &&
                  avList.value.head.isInstanceOf[AttributeValue.List]
                )
                  decodeLegacy(avList)
                else {
                  val it  = avList.value.iterator
                  var idx = 0
                  while (it.hasNext && idx < len) {
                    val field = fieldInfos(idx)
                    val value = it.next()

                    setValue(field, value, idx)
                    idx += 1
                  } // end while
                  if (size != len) accumulate(DecodingError.failure(s"expected a List of $len elements, found $size"))
                  if (errors eq null) {
                    val a = constructor.construct(regs, RegisterOffset.Zero)
                    Right(a)
                  } else
                    Left(errors.result())
                }
              case av: AttributeValue          =>
                Left(DecodingError.typeMismatch("List", av.typeName))
            }
          }
        }
      }
      else
        Lazy { // Vanilla Record
          var offset                               = 0L
          val isRecursive                          = fields.exists(_.value.isInstanceOf[Reflect.Deferred[F, ?]])
          var fieldInfos: Array[FieldInfo]         =
            if (isRecursive) recursiveRecordCache.get.get(typeId)
            else null
          val deriveCodecs                         = fieldInfos eq null
          val len                                  = fields.length
          // @Modifier.fieldNaming overrides the deriver-level fieldNameMapper for this type.
          var effectiveFieldNameMapper: NameMapper = null
          modifiers.foreach {
            case m: Modifier.fieldNaming =>
              if (effectiveFieldNameMapper eq null) effectiveFieldNameMapper = NameMapper.fromString(m.strategy)
            case _                       =>
          }
          if (effectiveFieldNameMapper eq null) effectiveFieldNameMapper = fieldNameMapper
          if (deriveCodecs) {
            fieldInfos = new Array[FieldInfo](len)
            val registers = fieldRegisters(fields)
            var idx       = 0
            while (idx < len) {
              val field        = fields(idx)
              val fieldReflect = field.value
              val fieldInfo    = new FieldInfo(
                span = new DynamicOptic.Node.Field(field.name),
                defaultValue = getDefaultValue(fieldReflect),
                emptyCollectionConstructor = emptyCollectionConstructorFor(fieldReflect),
                offset = offset,
                valueType = registerValueType(registers(idx)),
                isOptional = isOptional(fieldReflect),
                usesNullSentinel = fieldReflect.typeId.isMaybe
              )
              fieldInfos(idx) = fieldInfo
              var name: String = null
              field.modifiers.foreach {
                case m: Modifier.rename          => if (name eq null) name = m.name
                case m: Modifier.alias           => fieldInfo.addAlias(m.name)
                case _: Modifier.transient       =>
                  fieldInfo.nonTransient = false
                  fieldInfo.nonEncodeTransient = false
                case _: Modifier.encodeTransient => fieldInfo.nonEncodeTransient = false
                case _                           =>
              }
              if (name eq null) name = effectiveFieldNameMapper(field.name)
              fieldInfo.setName(name)

              offset = RegisterOffset.add(registers(idx).usedRegisters, offset)
              idx += 1
            }

            if (isRecursive) recursiveRecordCache.get.put(typeId, fieldInfos)
          }
          val aliasMap                             = storedNames(fieldInfos, typeId)
          discriminatorFields.get.headOption.foreach(d => if (d ne null) notStoredUnder(d.name, aliasMap, typeId))
          if (deriveCodecs) {
            discriminatorFields.set(null :: discriminatorFields.get)
            try {
              var idx = 0
              while (idx < len) {
                fieldInfos(idx).setCodec(D.instance(fields(idx).value.metadata).force)
                idx += 1
              }
            } finally discriminatorFields.set(discriminatorFields.get.tail)
          }
          val rejectExtra                          = rejectExtraFields || modifiers.exists(_.isInstanceOf[Modifier.noExtraFields])

          new NonSetCodec[A] {
            override val recordFieldNames: Chunk[String]                                    =
              Chunk.fromArray(fieldInfos.filter(_.nonTransient).flatMap(fi => fi.getName +: fi.aliasNames))
            override val recordFieldNameMap: scala.collection.immutable.Map[String, String] =
              fieldInfos.iterator.map(fi => fi.span.name -> fi.getName).toMap
            private[this] val constructor                                                   = recordBinding.constructor
            private[this] val deconstructor                                                 = recordBinding.deconstructor
            private[this] val usedRegisters                                                 = offset
            private[this] val fields                                                        = fieldInfos
            private[this] lazy val fieldCodecs                                              =
              FieldCodecs.index(
                fields,
                omitsNone = transientNone && schema1NoneCompat != Schema1Compat.ReadBothWriteOld
              )

            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment]                     =
              FieldCodecs.codecAt(node, fieldCodecs)
            private[this] val skipNone                                          = transientNone
            private[this] val discriminatorField                                = discriminatorFields.get.headOption.orNull
            private[this] val discriminatorKey                                  =
              if (discriminatorField eq null) null else AttributeValue.String(discriminatorField.name)
            private[this] val discriminatorValue                                =
              if (discriminatorField eq null) null else AttributeValue.String(discriminatorField.value)
            // Fixed per codec, so a record without aliases never pays for the alias checks below.
            private[this] val anyAliases                                        = fields.exists(_.hasAliases)
            // null when extra-field rejection is off — avoids capturing aliasMap in the default case
            private[this] val knownFields: java.util.HashMap[String, FieldInfo] =
              if (rejectExtra) aliasMap else null

            override def encoder: Encoder[A] = { value =>
              val regs       = Registers(usedRegisters)
              var idx        = 0
              val mapBuilder = JMapView.hash.builder[AttributeValue.String, AttributeValue]
              deconstructor.deconstruct(regs, 0, value)
              val len        = fields.length
              if (discriminatorField ne null) mapBuilder.addOne(discriminatorKey, discriminatorValue)

              while (idx < len) {
                val field = fields(idx)
                if (field.nonTransient && field.nonEncodeTransient) {
                  val avName    = field.getNameKey
                  val offset    = field.offset
                  val codec     = field.getCodec
                  val omitsNone = field.readsMissingAsNone

                  field.getValueType match {
                    case DynamoDBCodec.intType     =>
                      val value = regs.getInt(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Int]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.longType    =>
                      val value = regs.getLong(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Long]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.booleanType =>
                      val value = regs.getBoolean(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Boolean]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.byteType    =>
                      val value = regs.getByte(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Byte]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.charType    =>
                      val value = regs.getChar(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Char]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.shortType   =>
                      val value = regs.getShort(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Short]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.floatType   =>
                      val value = regs.getFloat(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Float]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.doubleType  =>
                      val value = regs.getDouble(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[Double]].encoder(value)
                      mapBuilder.addOne(avName, av)
                    case DynamoDBCodec.unitType    =>
                      mapBuilder.addOne(avName, codec.asInstanceOf[DynamoDBCodec[Unit]].encoder(()))
                    case DynamoDBCodec.objectType  =>
                      val value = regs.getObject(offset)

                      if (
                        omitsNone && skipNone && (if (field.usesNullSentinel) MaybeSupport.isAbsent(value)
                                                  else value == None)
                      )
                        ()
                      else {
                        val av = codec.asInstanceOf[DynamoDBCodec[AnyRef]].encoder(value)
                        if (field.mayBeEmptySet && DynamoDBCodec.isEmptySet(av)) {
                          if (!field.readsMissingAsEmpty) field.failEmptySet()
                        } else mapBuilder.addOne(avName, av)
                      }

                    case _ =>
                      val value = regs.getObject(offset)
                      val av    = codec.asInstanceOf[DynamoDBCodec[AnyRef]].encoder(value)
                      mapBuilder.addOne(avName, av)
                  }
                } // if nonTransient && nonEncodeTransient
                idx += 1
              }
              AttributeValue.Map(mapBuilder.result)
            }

            override def decoder: Decoder[A] = {
              val len = fields.length

              (av: AttributeValue) => {
                var idx                             = 0
                val regs                            = Registers(usedRegisters)
                var errors: DecodingError.Collector = null

                def accumulate(e: DecodingError): Unit = {
                  if (errors eq null) errors = new DecodingError.Collector
                  errors.add(e)
                }

                def fieldError(e: DecodingError, name: String): Unit = {
                  if (errors eq null) errors = new DecodingError.Collector
                  errors.addAtName(e, name)
                }

                // A value read through an alias is reported at that alias, the name it is stored under.
                def valueError(
                  e: DecodingError,
                  field: FieldInfo,
                  values: AttributeValue.Map,
                  stored: AttributeValue,
                  av: AttributeValue
                ): Unit =
                  fieldError(e, if (av eq stored) field.getName else field.nameHolding(values.value, av))

                av match {
                  case avMap: AttributeValue.Map =>
                    if (knownFields ne null) {
                      val mapIt = avMap.value.iterator
                      while (mapIt.hasNext) {
                        val (key, _) = mapIt.next()
                        val keyStr   = key.value
                        if (
                          !knownFields.containsKey(keyStr) &&
                          ((discriminatorField eq null) || discriminatorField.name != keyStr)
                        )
                          fieldError(DecodingError.failure("unknown field"), keyStr)
                      }
                    }
                    while (idx < len) {
                      val field = fields(idx)
                      if (field.nonTransient) {
                        val offset = field.offset
                        val name   = field.getName
                        val stored = avMap.value.getOrElse(field.getNameKey, null)
                        val av     =
                          if (anyAliases && field.hasAliases) field.underAnyName(avMap.value, stored) else stored

                        if (av eq null)
                          field.setMissingValueOrDefault(regs, accumulate)
                        else if (anyAliases && (av eq FieldInfo.UnderSeveralNames))
                          fieldError(DecodingError.failure(field.severalNamesMessage(avMap.value)), name)
                        else
                          field.getValueType match {
                            case DynamoDBCodec.intType     =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Int]].decoder(av) match {
                                case Right(value) => regs.setInt(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.longType    =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Long]].decoder(av) match {
                                case Right(value) => regs.setLong(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.booleanType =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Boolean]].decoder(av) match {
                                case Right(value) => regs.setBoolean(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.byteType    =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Byte]].decoder(av) match {
                                case Right(value) => regs.setByte(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.charType    =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Char]].decoder(av) match {
                                case Right(value) => regs.setChar(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.shortType   =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Short]].decoder(av) match {
                                case Right(value) => regs.setShort(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.floatType   =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Float]].decoder(av) match {
                                case Right(value) => regs.setFloat(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.doubleType  =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[Double]].decoder(av) match {
                                case Right(value) => regs.setDouble(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                            case DynamoDBCodec.unitType    =>
                              // As for tuples: no register, but an override's decoder can reject the value.
                              if (field.getCodec ne unitCodec)
                                field.getCodec.asInstanceOf[DynamoDBCodec[Unit]].decoder(av) match {
                                  case Left(err) => valueError(err, field, avMap, stored, av)
                                  case _         => ()
                                }
                            case DynamoDBCodec.objectType  =>
                              field.getCodec.asInstanceOf[DynamoDBCodec[AnyRef]].decoder(av) match {
                                case Right(value) => regs.setObject(offset, value)
                                case Left(err)    => valueError(err, field, avMap, stored, av)
                              }
                          }
                      } // if nonTransient
                      idx += 1
                    } // end while
                    if (errors eq null) {
                      val a = constructor.construct(regs, RegisterOffset.Zero)
                      Right(a)
                    } else Left(errors.result())

                  case av: AttributeValue =>
                    Left(DecodingError.typeMismatch("Map", av.typeName))
                }
              }
            }
          } // end if else not tuple
        }

    } else binding.asInstanceOf[BindingInstance[TC, ?, A]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[A]]]

  override def deriveVariant[F[_, _], A](
    cases: IndexedSeq[Term[F, A, _]],
    typeId: TypeId[A],
    binding: Binding.Variant[A],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[A],
    examples: Seq[A]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[A]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      if (typeId.isOption) {
        D.instance(cases(1).value.asRecord.get.fields(0).value.metadata).map { codec =>
          new DerivedCodec[Option[Any]] {
            private[this] val valueCodec                                 = codec.asInstanceOf[DynamoDBCodec[Any]]
            override private[dynamodb] def storesNumberAsBinary: Boolean = valueCodec.storesNumberAsBinary

            override private[dynamodb] def nullIsNone: Boolean = true

            // An Option is transparent on the wire: `Some` and its `value` add no path segment.
            private[this] lazy val someCodecAt  = DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, this)
            private[this] lazy val valueCodecAt =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, valueCodec)

            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Case("Some")   => someCodecAt
                case DynamicOptic.Node.Field("value") => valueCodecAt
                case other                            => DynamoDBCodec.notNavigable(other)
              }

            override def encoder: Encoder[Option[Any]] = {
              case Some(value) =>
                valueCodec.encoder(value)
              case None        =>
                AttributeValue.Null
            }

            override def decoder: Decoder[Option[Any]] = {
              case AttributeValue.Null =>
                Right(None)
              case av                  =>
                valueCodec.decoder(av) match {
                  case Right(value) => Right(Some(value))
                  case Left(err)    => Left(err)
                }
            }
          }
        }
      } else if (typeId.isMaybe) {
        D.instance(cases(1).value.asRecord.get.fields(0).value.metadata).map { codec =>
          new DerivedCodec[AnyRef] {
            private[this] val valueCodec                                 = codec.asInstanceOf[DynamoDBCodec[AnyRef]]
            override private[dynamodb] def storesNumberAsBinary: Boolean = valueCodec.storesNumberAsBinary

            override private[dynamodb] def nullIsNone: Boolean = true

            // Like Option, a Maybe is transparent on the wire: `Present` and its `value` add no path segment.
            private[this] lazy val presentCodecAt =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, this)
            private[this] lazy val valueCodecAt   =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, valueCodec)

            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Case("Present") => presentCodecAt
                case DynamicOptic.Node.Field("value")  => valueCodecAt
                case other                             => DynamoDBCodec.notNavigable(other)
              }

            override def encoder: Encoder[AnyRef] = { value =>
              if (MaybeSupport.isAbsent(value)) AttributeValue.Null
              else valueCodec.encoder(MaybeSupport.innerValue(value))
            }

            override def decoder: Decoder[AnyRef] = {
              case AttributeValue.Null =>
                Right(MaybeSupport.absent)
              case av                  =>
                valueCodec.decoder(av) match {
                  case Right(inner) => Right(MaybeSupport.present(inner))
                  case Left(err)    => Left(err)
                }
            }
          }
        }
      } else if (typeId.isEither) Lazy {
        def side(idx: Int): EitherCodec.Side = {
          val value   = cases(idx).value.asRecord.get.fields(0).value
          val codec   = D.instance(value.metadata).force
          val isEmpty =
            value.asRecord.exists(_.fields.isEmpty) || value.asPrimitive.exists(_.primitiveType == PrimitiveType.Unit)
          // 2.x stored a Unit, and a class without fields, as NULL. A class with fields may have gained them since, but for
          // it NULL could also be left from another type, so it's read only for a table said to hold 2.x's data.
          val compat  =
            if (!isEmpty && !(value.isRecord && schema1EnumCompat != Schema1Compat.ReadNewWriteNew)) codec
            else {
              val writesNull = isEmpty && schema1EnumCompat == Schema1Compat.ReadBothWriteOld
              Schema1CaseCodec(codec, if (writesNull) AttributeValue.Null else null)
            }
          new EitherCodec.Side(cases(idx).name, compat.asInstanceOf[DynamoDBCodec[Any]])
        }
        new EitherCodec(side(0), side(1))
      }
      else {
        val discr                                        = binding.asInstanceOf[Binding.Variant[A]].discriminator
        var resolvedCaseNameMapper: NameMapper           = null
        var resolvedDiscriminatorKind: DiscriminatorKind = null
        modifiers.foreach {
          case m: Modifier.caseNaming    =>
            if (resolvedCaseNameMapper eq null) resolvedCaseNameMapper = NameMapper.fromString(m.strategy)
          case m: Modifier.discriminator =>
            if (resolvedDiscriminatorKind eq null) resolvedDiscriminatorKind = DiscriminatorKind.Field(m.name)
          case _                         =>
        }
        if (resolvedCaseNameMapper eq null) resolvedCaseNameMapper = caseNameMapper
        if (resolvedDiscriminatorKind eq null) resolvedDiscriminatorKind = discriminatorKind
        if (isEnumeration(cases)) Lazy {
          val map = new java.util.HashMap[String, Constructor[?]](cases.length)

          def getInfos(cases: IndexedSeq[Term[F, A, ?]]): Array[EnumInfo] = {
            val len   = cases.length
            val infos = new Array[EnumInfo](len)
            var idx   = 0
            while (idx < len) {
              val case_       = cases(idx)
              val caseReflect = case_.value
              infos(idx) =
                if (caseReflect.isVariant)
                  new EnumNodeInfo(
                    discriminator(caseReflect),
                    getInfos(caseReflect.asVariant.get.asInstanceOf[Reflect.Variant[F, A]].cases)
                  )
                else {
                  val constructor  = caseReflect.asRecord.get.recordBinding
                    .asInstanceOf[BindingInstance[TC, ?, ?]]
                    .binding
                    .asInstanceOf[Binding.Record[?]]
                    .constructor
                  var name: String = null
                  case_.modifiers.foreach {
                    case m: Modifier.rename => if (name eq null) name = m.name
                    case m: Modifier.alias  => map.put(m.name, constructor)
                    case _                  =>
                  }
                  if (name eq null) name = resolvedCaseNameMapper(case_.name)
                  map.put(name, constructor)
                  new EnumLeafInfo(name, constructor)
                }
              idx += 1
            }
            infos
          }

          val enumInfos = getInfos(cases)

          new DerivedCodec[A] {
            private[this] val root           = EnumNodeInfo(discr, enumInfos)
            private[this] val constructorMap = map

            override def encoder: Encoder[A] =
              (a: A) => {
                val leafInfo: EnumLeafInfo = root.discriminate(a)
                AttributeValue.String(leafInfo.name)
              }

            private[this] val readsMaps = schema1EnumCompat != Schema1Compat.ReadNewWriteNew

            private[this] def construct(name: String): Either[DecodingError, A] = {
              val constructor = constructorMap.get(name)
              if (constructor eq null)
                Left(DecodingError.failure(s"unknown enum value '$name'"))
              else {
                val a: A = constructor.construct(null, 0).asInstanceOf[A]
                Right(a)
              }
            }

            // The form withEnumValuesAsStrings(false) writes, {"Red": {}} or {"kind": "Red"}.
            private[this] def decodeMap(av: AttributeValue.Map): Either[DecodingError, A] =
              resolvedDiscriminatorKind match {
                case DiscriminatorKind.Field(fieldName)          =>
                  av.value.get(AttributeValue.String(fieldName)) match {
                    case Some(AttributeValue.String(name)) => construct(name)
                    case Some(other)                       => Left(DecodingError.typeMismatch("String", other.typeName).atName(fieldName))
                    case None                              => Left(DecodingError.missingField(fieldName))
                  }
                case DiscriminatorKind.Key if av.value.size == 1 => construct(av.value.head._1.value)
                case _                                           => Left(DecodingError.typeMismatch("String", av.typeName))
              }

            override def decoder: Decoder[A] = {
              case AttributeValue.String(name)         => construct(name)
              case av: AttributeValue.Map if readsMaps => decodeMap(av)
              case av                                  =>
                Left(DecodingError.typeMismatch("String", av.typeName))
            }
          }
        }
        else
          resolvedDiscriminatorKind match {

            case DiscriminatorKind.Field(fieldName) if hasOnlyRecordAndVariantCases(cases) =>
              Lazy {
                val map = new java.util.HashMap[String, CaseLeafInfo](cases.length)

                def getInfos(cases: IndexedSeq[Term[F, A, ?]], spans: List[DynamicOptic.Node.Case]): Array[CaseInfo] = {
                  val len   = cases.length
                  val infos = new Array[CaseInfo](len)
                  var idx   = 0
                  while (idx < len) {
                    val case_       = cases(idx)
                    val caseReflect = case_.value
                    val span        = new DynamicOptic.Node.Case(case_.name)
                    infos(idx) = if (caseReflect.isVariant) {
                      val caseVariant = caseReflect.asVariant.get.asInstanceOf[Reflect.Variant[F, A]]
                      new CaseNodeInfo(discriminator(caseReflect), getInfos(caseVariant.cases, span :: spans))
                    } else {
                      val caseLeafInfo = new CaseLeafInfo(null, span :: spans)
                      var name: String = null
                      case_.modifiers.foreach {
                        case m: Modifier.rename => if (name eq null) name = m.name
                        case m: Modifier.alias  => map.put(m.name, caseLeafInfo)
                        case _                  =>
                      }
                      if (name eq null) name = resolvedCaseNameMapper(case_.name)
                      map.put(name, caseLeafInfo)
                      discriminatorFields.set(new DiscriminatorFieldInfo(fieldName, name) :: discriminatorFields.get)
                      try caseLeafInfo.codec = D.instance(caseReflect.metadata).force
                      finally discriminatorFields.set(discriminatorFields.get.tail)
                      caseLeafInfo
                    }
                    idx += 1
                  }
                  infos
                }

                new DerivedCodec[A] {
                  private[this] val root                   = new CaseNodeInfo(discr, getInfos(cases, Nil))
                  private[this] val caseMap                = map
                  private[this] val discriminatorFieldName = AttributeValue.String(fieldName)
                  private[this] lazy val caseCodecs        =
                    CaseCodecs.index(caseMap, this, _ => DynamoDBCodec.Segment.Transparent)

                  override private[dynamodb] def codecAt(
                    node: DynamicOptic.Node
                  ): Either[String, DynamoDBCodec.CodecAtSegment] =
                    CaseCodecs.codecAt(node, caseCodecs)

                  override def encoder: Encoder[A] =
                    (a: A) => root.discriminate(a).codec.asInstanceOf[DynamoDBCodec[A]].encoder(a)

                  override def decoder: Decoder[A] = { (av: AttributeValue) =>
                    av match {
                      case avm: AttributeValue.Map =>
                        val maybeDiscriminatorValue = avm.value.get(discriminatorFieldName)
                        maybeDiscriminatorValue match {
                          case Some(AttributeValue.String(discriminatorValue)) =>
                            val caseInfo = caseMap.get(discriminatorValue)
                            if (caseInfo ne null)
                              caseInfo.codec.decoder(av)
                            else
                              Left(DecodingError.failure(s"unknown case '$discriminatorValue'").atName(fieldName))
                          case Some(other)                                     =>
                            Left(DecodingError.typeMismatch("String", other.typeName).atName(fieldName))
                          case None                                            =>
                            Left(DecodingError.missingField(fieldName))
                        }

                      case name: AttributeValue.String if readsCaseNames =>
                        CaseCodecs.decodeName(
                          name,
                          caseMap.get(name.value),
                          AttributeValue.Map(JMapView.hash.single(discriminatorFieldName, name))
                        )

                      case av =>
                        Left(DecodingError.typeMismatch("Map", av.typeName))
                    }

                  }.asInstanceOf[Decoder[A]]
                }
              }

            case DiscriminatorKind.None =>
              Lazy {
                val codecs     = Array.newBuilder[DynamoDBCodec[?]]
                val withFields = Array.newBuilder[DynamoDBCodec[?]]
                val map        = new java.util.HashMap[String, CaseLeafInfo](cases.length)

                def getInfos(cases: IndexedSeq[Term[F, A, ?]]): Array[CaseInfo] = {
                  val len   = cases.length
                  val infos = new Array[CaseInfo](len)
                  var idx   = 0
                  while (idx < len) {
                    val case_       = cases(idx)
                    val caseReflect = case_.value
                    infos(idx) = if (caseReflect.isVariant) {
                      val caseVariant = caseReflect.asVariant.get.asInstanceOf[Reflect.Variant[F, A]]
                      new CaseNodeInfo(discriminator(caseReflect), getInfos(caseVariant.cases))
                    } else {
                      val codec        = D.instance(caseReflect.metadata).force
                      codecs.addOne(codec)
                      val caseLeafInfo = new CaseLeafInfo(codec, Nil)
                      var name: String = null
                      case_.modifiers.foreach {
                        case m: Modifier.rename => if (name eq null) name = m.name
                        case m: Modifier.alias  => map.put(m.name, caseLeafInfo)
                        case _                  =>
                      }
                      if (name eq null) name = resolvedCaseNameMapper(case_.name)
                      map.put(name, caseLeafInfo)
                      if (codec.isInstanceOf[DerivedCodec[?]] && caseReflect.asRecord.exists(_.fields.isEmpty)) {
                        caseLeafInfo.withoutFields = true
                        if (schema1EnumCompat == Schema1Compat.ReadBothWriteOld)
                          caseLeafInfo.codec = Schema1CaseCodec(codec, AttributeValue.String(name))
                      } else withFields.addOne(codec)
                      caseLeafInfo
                    }
                    idx += 1
                  }
                  infos
                }

                new DerivedCodec[A] {
                  private[this] val root            = new CaseNodeInfo(discr, getInfos(cases))
                  // A case without fields would read any Map, so it's tried only for an empty one, the form it's written in.
                  // ReadBothWriteOld writes its name instead, so there an empty Map is first tried as a case with fields.
                  private[this] val withFieldCodecs = withFields.result()
                  private[this] val emptyMapCodecs  =
                    if (schema1EnumCompat == Schema1Compat.ReadBothWriteOld) withFieldCodecs ++ codecs.result()
                    else codecs.result()
                  private[this] val namesFirst      = schema1EnumCompat != Schema1Compat.ReadNewWriteNew

                  override private[dynamodb] def codecAt(
                    node: DynamicOptic.Node
                  ): Either[String, DynamoDBCodec.CodecAtSegment] =
                    node match {
                      case DynamicOptic.Node.Case(_) =>
                        Left("cannot build a path through a variant case with DiscriminatorKind.None")
                      case other                     => DynamoDBCodec.notNavigable(other)
                    }

                  override def encoder: Encoder[A] =
                    (a: A) => root.discriminate(a).codec.asInstanceOf[DynamoDBCodec[A]].encoder(a)

                  override def decoder: Decoder[A] =
                    (av: AttributeValue) => {
                      val caseLeafCodecs                 = av match {
                        case m: AttributeValue.Map if m.value.isEmpty => emptyMapCodecs
                        case _                                        => withFieldCodecs
                      }
                      var idx                            = 0
                      var rtrn: Either[DecodingError, A] =
                        // As 2.x did: a case whose own codec reads any String would otherwise take the name.
                        if (namesFirst) av match {
                          case name: AttributeValue.String =>
                            val leaf = map.get(name.value)
                            if ((leaf ne null) && leaf.withoutFields)
                              CaseCodecs.decodeName(name, leaf, AttributeValue.Map.empty)
                            else null
                          case _                           => null
                        }
                        else null
                      while (idx < caseLeafCodecs.length && (rtrn eq null)) {
                        val codec = caseLeafCodecs(idx).asInstanceOf[DynamoDBCodec[A]]
                        val x     = codec.decoder(av)
                        if (x.isRight)
                          rtrn = x
                        idx += 1
                      }

                      if (rtrn ne null) rtrn
                      else
                        av match {
                          case name: AttributeValue.String if readsCaseNames && map.containsKey(name.value) =>
                            CaseCodecs.decodeName(name, map.get(name.value), AttributeValue.Map.empty)
                          case _                                                                            =>
                            Left(DecodingError.failure("matches none of the cases"))
                        }
                    }
                }
              }
            // DiscriminatorKind.Key
            case _                      =>
              Lazy {
                val map = new java.util.HashMap[String, CaseLeafInfo](cases.length)

                def getInfos(cases: IndexedSeq[Term[F, A, ?]], spans: List[DynamicOptic.Node.Case]): Array[CaseInfo] = {
                  val len   = cases.length
                  val infos = new Array[CaseInfo](len)
                  var idx   = 0
                  while (idx < len) {
                    val case_       = cases(idx)
                    val caseReflect = case_.value
                    val span        = new DynamicOptic.Node.Case(case_.name)
                    infos(idx) = if (caseReflect.isVariant) {
                      val caseVariant = caseReflect.asVariant.get.asInstanceOf[Reflect.Variant[F, A]]
                      new CaseNodeInfo(discriminator(caseReflect), getInfos(caseVariant.cases, span :: spans))
                    } else {
                      val caseLeafInfo =
                        new CaseLeafInfo(D.instance(caseReflect.metadata).force, span :: spans) // Stackoverflow (2)
                      var name: String = null
                      case_.modifiers.foreach {
                        case m: Modifier.rename => if (name eq null) name = m.name
                        case m: Modifier.alias  => map.put(m.name, caseLeafInfo)
                        case _                  =>
                      }
                      if (name eq null) name = resolvedCaseNameMapper(case_.name)
                      map.put(name, caseLeafInfo)
                      caseLeafInfo.setName(name)
                      if (schema1EnumCompat != Schema1Compat.ReadNewWriteNew && caseReflect.isRecord)
                        caseLeafInfo.codec = Schema1CaseCodec(
                          caseLeafInfo.codec,
                          if (
                            schema1EnumCompat == Schema1Compat.ReadBothWriteOld &&
                            caseReflect.asRecord.exists(_.fields.isEmpty)
                          ) AttributeValue.Null
                          else null
                        )
                      caseLeafInfo
                    }
                    idx += 1
                  }
                  infos
                }

                new DerivedCodec[A] {
                  private[this] val root            = new CaseNodeInfo(discr, getInfos(cases, Nil)) // Stackoverflow (3)
                  private[this] val caseMap         = map
                  private[this] lazy val caseCodecs =
                    CaseCodecs.index(caseMap, this, leaf => DynamoDBCodec.Segment.Name(leaf.getName))

                  override private[dynamodb] def codecAt(
                    node: DynamicOptic.Node
                  ): Either[String, DynamoDBCodec.CodecAtSegment] =
                    CaseCodecs.codecAt(node, caseCodecs)

                  override def encoder: Encoder[A] =
                    (a: A) => {
                      val caseInfo = root.discriminate(a)
                      val av       = caseInfo.codec.asInstanceOf[DynamoDBCodec[A]].encoder(a)
                      AttributeValue.Map(JMapView.hash.single(caseInfo.getNameKey, av))
                    }

                  override def decoder: Decoder[A] = { (avKeyMap: AttributeValue) =>
                    avKeyMap match {
                      case AttributeValue.Map(m)                         =>
                        if (m.size == 1) {
                          val (key, avInner) = m.head
                          val caseLeafInfo   = caseMap.get(key.value)
                          if (caseLeafInfo ne null)
                            caseLeafInfo.codec.decoder(avInner) match {
                              case Left(e) => Left(e.atName(key.value))
                              case right   => right
                            }
                          else Left(DecodingError.failure(s"unknown case '${key.value}'"))
                        } else if (m.isEmpty)
                          Left(DecodingError.failure("a variant is stored as a Map with one entry, found an empty Map"))
                        else
                          Left(
                            DecodingError.failure(
                              s"a variant is stored as a Map with one entry, found ${m.size} entries"
                            )
                          )
                      case name: AttributeValue.String if readsCaseNames =>
                        CaseCodecs.decodeName(name, caseMap.get(name.value), AttributeValue.Map.empty)
                      case av                                            =>
                        Left(DecodingError.typeMismatch("Map", av.typeName))
                    }
                  }.asInstanceOf[Decoder[A]]
                }
              }

          }
      }
    } else binding.asInstanceOf[BindingInstance[TC, ?, A]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[A]]]

  override def deriveSequence[F[_, _], C[_], A](
    element: Reflect[F, A],
    typeId: TypeId[C[A]],
    binding: Binding.Seq[C, A],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[C[A]],
    examples: Seq[C[A]]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[C[A]]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      val seqBinding = binding.asInstanceOf[Binding.Seq[Col, Elem]]
      D.instance(element.metadata).map { elementCodec =>
        val constructor   = seqBinding.constructor
        val deconstructor = seqBinding.deconstructor
        val elemClassTag  = element.typeId.classTag.asInstanceOf[ClassTag[Elem]]
        val isSet         = typeId.name == "Set" && typeId.owner == TypeId.set.owner

        // Native DynamoDB set types: Set[String] → SS, Set[numeric] → NS, Set[byte-seq] → BS.
        // These branches must come before the byteType/generic-List branches so that e.g.
        // Set[Byte] is encoded as NumberSet rather than being mistaken for a byte-sequence.
        if (
          isSet && element.isPrimitive && element.asPrimitive.exists(_.primitiveType.isInstanceOf[PrimitiveType.String])
        ) {
          // Set[String] → AttributeValue.StringSet
          val codec = elementCodec.asInstanceOf[DynamoDBCodec[Elem]]
          new SetCodec[Col[Elem]](AttributeValue.StringSet(Set.empty)) {
            private[this] lazy val elementsCodecAt          =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, codec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Elements => elementsCodecAt
                case other                      => DynamoDBCodec.notNavigable(other) // a DynamoDB set has no index
              }

            override def encoder: Encoder[Col[Elem]] = { col =>
              val it = deconstructor.deconstruct(col)
              val sb = Set.newBuilder[String]
              while (it.hasNext)
                codec.encoder(it.next()) match {
                  case AttributeValue.String(s) => sb.addOne(s)
                  case other                    => DynamoDBCodec.wrongSetElement("String", other)
                }
              AttributeValue.StringSet(sb.result())
            }

            override def decoder: Decoder[Col[Elem]] = {
              case AttributeValue.StringSet(strings) =>
                val builder                         = constructor.newBuilder[Elem](strings.size)(elemClassTag)
                var errors: DecodingError.Collector = null
                val it                              = strings.iterator
                while (it.hasNext)
                  codec.decoder(AttributeValue.String(it.next())) match {
                    case Right(v)  => if (errors eq null) constructor.add(builder, v.asInstanceOf[Elem])
                    case Left(err) =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.add(err) // a set element has no position to name
                  }
                if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
              case av                                =>
                Left(DecodingError.typeMismatch("StringSet", av.typeName))
            }
          }
        } else if (
          isSet && schema1ByteCompat != Schema1Compat.ReadNewWriteNew && element.isPrimitive &&
          element.asPrimitive.exists(_.primitiveType.isInstanceOf[PrimitiveType.Byte])
        ) {
          // Set[Byte] under 2.x byte compatibility. 2.x had no native Set[Byte]: it wrote a List of single-byte
          // Binary values. ReadBothWriteOld writes that List; both modes read it as well as a NumberSet. The element
          // codec is the compatibility Byte codec, which reads a Number or a single-byte Binary.
          val codec       = elementCodec.asInstanceOf[DynamoDBCodec[Elem]]
          val writeLegacy = schema1ByteCompat == Schema1Compat.ReadBothWriteOld
          new SetCodec[Col[Elem]](AttributeValue.NumberSet(Set.empty)) {
            private[this] lazy val elementsCodecAt          =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, codec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Elements => elementsCodecAt
                case other                      => DynamoDBCodec.notNavigable(other)
              }

            override def encoder: Encoder[Col[Elem]] = { col =>
              val it = deconstructor.deconstruct(col)
              if (writeLegacy) {
                val avs = new Array[AttributeValue](deconstructor.size(col))
                var idx = 0
                while (it.hasNext) {
                  avs(idx) = codec.encoder(it.next())
                  idx += 1
                }
                AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
              } else {
                val sb = Set.newBuilder[BigDecimal]
                while (it.hasNext)
                  codec.encoder(it.next()) match {
                    case AttributeValue.Number(bd) => sb.addOne(bd)
                    case other                     => DynamoDBCodec.wrongSetElement("Number", other)
                  }
                AttributeValue.NumberSet(sb.result())
              }
            }

            // `indexed`: the values come from a List, whose positions an error can name; a set's elements have none.
            private def decodeAll(
              avs: Iterator[AttributeValue],
              size: Int,
              indexed: Boolean
            ): Either[DecodingError, Col[Elem]] = {
              val builder                         = constructor.newBuilder[Elem](size)(elemClassTag)
              var errors: DecodingError.Collector = null
              var index                           = 0
              while (avs.hasNext) {
                codec.decoder(avs.next()) match {
                  case Right(v)  => if (errors eq null) constructor.add(builder, v)
                  case Left(err) =>
                    if (errors eq null) errors = new DecodingError.Collector
                    if (indexed) errors.addAtIndex(err, index) else errors.add(err)
                }
                index += 1
              }
              if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
            }

            override def decoder: Decoder[Col[Elem]] = {
              case AttributeValue.NumberSet(numbers) =>
                decodeAll(numbers.iterator.map(AttributeValue.Number(_)), numbers.size, indexed = false)
              case AttributeValue.List(items)        => decodeAll(items.iterator, items.size, indexed = true)
              case av                                =>
                Left(DecodingError.typeMismatch("NumberSet or List", av.typeName))
            }
          }
        } else if (
          isSet && element.isPrimitive && element.asPrimitive.exists { p =>
            // Set[Byte|Short|Int|Long|Float|Double|BigDecimal|BigInt] → AttributeValue.NumberSet
            val pt = p.primitiveType
            pt.isInstanceOf[PrimitiveType.Byte] ||
            pt.isInstanceOf[PrimitiveType.Short] ||
            pt.isInstanceOf[PrimitiveType.Int] ||
            pt.isInstanceOf[PrimitiveType.Long] ||
            pt.isInstanceOf[PrimitiveType.Float] ||
            pt.isInstanceOf[PrimitiveType.Double] ||
            pt.isInstanceOf[PrimitiveType.BigDecimal] ||
            pt.isInstanceOf[PrimitiveType.BigInt]
          }
        ) {
          val codec = elementCodec.asInstanceOf[DynamoDBCodec[Elem]]
          new SetCodec[Col[Elem]](AttributeValue.NumberSet(Set.empty)) {
            private[this] lazy val elementsCodecAt          =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, codec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Elements => elementsCodecAt
                case other                      => DynamoDBCodec.notNavigable(other) // a DynamoDB set has no index
              }

            override def encoder: Encoder[Col[Elem]] = { col =>
              val it = deconstructor.deconstruct(col)
              val sb = Set.newBuilder[BigDecimal]
              while (it.hasNext)
                codec.encoder(it.next()) match {
                  case AttributeValue.Number(bd) => sb.addOne(bd)
                  case other                     => DynamoDBCodec.wrongSetElement("Number", other)
                }
              AttributeValue.NumberSet(sb.result())
            }

            override def decoder: Decoder[Col[Elem]] = {
              case AttributeValue.NumberSet(numbers) =>
                val builder                         = constructor.newBuilder[Elem](numbers.size)(elemClassTag)
                var errors: DecodingError.Collector = null
                val it                              = numbers.iterator
                while (it.hasNext)
                  codec.decoder(AttributeValue.Number(it.next())) match {
                    case Right(v)  => if (errors eq null) constructor.add(builder, v.asInstanceOf[Elem])
                    case Left(err) =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.add(err) // a set element has no position to name
                  }
                if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
              case av                                =>
                Left(DecodingError.typeMismatch("NumberSet", av.typeName))
            }
          }
        } else if (
          isSet && element.isSequence && element.asSequenceUnknown.exists { u =>
            // Set[C[Byte]] where C is any byte-sequence collection (Chunk, Array, List, …)
            // → AttributeValue.BinarySet
            val inner = u.sequence.element
            inner.isPrimitive && inner.asPrimitive.exists(_.primitiveType.isInstanceOf[PrimitiveType.Byte])
          }
        ) {
          // 2.x had no native set of byte sequences: it wrote a List of them, each in its own legacy form.
          val codec       = elementCodec.asInstanceOf[DynamoDBCodec[Elem]]
          val readLegacy  = schema1ByteSequenceCompat != Schema1Compat.ReadNewWriteNew
          val writeLegacy = schema1ByteSequenceCompat == Schema1Compat.ReadBothWriteOld
          new SetCodec[Col[Elem]](AttributeValue.BinarySet(Nil)) {
            private[this] lazy val elementsCodecAt          =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, codec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.Elements => elementsCodecAt
                case other                      => DynamoDBCodec.notNavigable(other) // a DynamoDB set has no index
              }

            override def encoder: Encoder[Col[Elem]] = { col =>
              val it = deconstructor.deconstruct(col)
              if (writeLegacy) {
                val avs = new Array[AttributeValue](deconstructor.size(col))
                var idx = 0
                while (it.hasNext) {
                  avs(idx) = codec.encoder(it.next())
                  idx += 1
                }
                AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
              } else {
                val buf = new ArrayBuffer[Iterable[Byte]](8)
                while (it.hasNext)
                  codec.encoder(it.next()) match {
                    case AttributeValue.Binary(bytes) =>
                      buf.addOne(scala.collection.immutable.ArraySeq.unsafeWrapArray(bytes))
                    case other                        => DynamoDBCodec.wrongSetElement("Binary", other)
                  }
                AttributeValue.BinarySet(buf)
              }
            }

            override def decoder: Decoder[Col[Elem]] = {
              case AttributeValue.BinarySet(binaryItems)    =>
                val builder                         = constructor.newBuilder[Elem](8)(elemClassTag)
                var errors: DecodingError.Collector = null
                val it                              = binaryItems.iterator
                while (it.hasNext)
                  codec.decoder(AttributeValue.Binary(it.next())) match {
                    case Right(v)  => if (errors eq null) constructor.add(builder, v.asInstanceOf[Elem])
                    case Left(err) =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.add(err) // a set element has no position to name
                  }
                if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
              case AttributeValue.List(items) if readLegacy =>
                val builder                         = constructor.newBuilder[Elem](items.size)(elemClassTag)
                var errors: DecodingError.Collector = null
                val it                              = items.iterator
                var index                           = 0
                while (it.hasNext) {
                  codec.decoder(it.next()) match {
                    case Right(v)  => if (errors eq null) constructor.add(builder, v)
                    case Left(err) =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.addAtIndex(err, index)
                  }
                  index += 1
                }
                if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
              case av                                       =>
                Left(DecodingError.typeMismatch(if (readLegacy) "BinarySet or List" else "BinarySet", av.typeName))
            }
          }
        } else if (elementCodec.valueType == DynamoDBCodec.byteType) {
          // Byte-sequence path. Shape depends on schema1ByteSequenceCompat:
          //   ReadNewWriteNew  — encode Binary,      decode Binary only         (default)
          //   ReadBothWriteNew — encode Binary,      decode Binary or List
          //   ReadBothWriteOld — encode List,        decode both                (schema1 format)
          // The List holds a Binary of one byte for each byte, as 2.x wrote it. Number elements are read too, since
          // 3.x snapshots wrote those.
          val elemClassTag      = element.typeId.classTag.asInstanceOf[ClassTag[Byte]]
          // TypeId[Array[_]].name == "Array"; used to take the zero-copy return path for Array[Byte].
          val isArrayByteTarget = typeId.name == "Array"

          def encodeBinary(col: Col[Elem]): AttributeValue =
            col match {
              case arr: Array[Byte] => AttributeValue.Binary(arr) // zero copy
              case _                =>
                val len = deconstructor.size(col)
                val arr = new Array[Byte](len)
                val it  = deconstructor.deconstruct(col).asInstanceOf[Iterator[Byte]]
                var i   = 0
                while (it.hasNext) { arr(i) = it.next(); i += 1 }
                AttributeValue.Binary(arr)
            }

          def decodeBinary(bytes: Array[Byte]): Either[DecodingError, Col[Elem]] =
            if (isArrayByteTarget)
              Right(bytes.asInstanceOf[Col[Elem]]) // zero copy — return stored byte[] directly
            else {
              val builder = constructor.newBuilder[Elem](bytes.length)(elemClassTag.asInstanceOf[ClassTag[Elem]])
              var i       = 0
              while (i < bytes.length) {
                constructor.addByte(builder.asInstanceOf[constructor.Builder[Byte]], bytes(i))
                i += 1
              }
              Right(constructor.result[Elem](builder))
            }

          def decodeList(items: Iterable[AttributeValue]): Either[DecodingError, Col[Elem]] = {
            val builder                         = constructor.newBuilder[Elem](8)(elemClassTag.asInstanceOf[ClassTag[Elem]])
            var errors: DecodingError.Collector = null
            val it                              = items.iterator
            var index                           = 0
            while (it.hasNext) {
              it.next() match {
                case AttributeValue.Binary(bytes) if bytes.length == 1 =>
                  if (errors eq null) constructor.addByte(builder.asInstanceOf[constructor.Builder[Byte]], bytes(0))
                case av                                                =>
                  legacyByteCodec.decoder(av) match {
                    case Right(b)  =>
                      if (errors eq null) constructor.addByte(builder.asInstanceOf[constructor.Builder[Byte]], b)
                    case Left(err) =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.addAtIndex(err, index)
                  }
              }
              index += 1
            }
            if (errors eq null) Right(constructor.result[Elem](builder)) else Left(errors.result())
          }

          schema1ByteSequenceCompat match {
            case Schema1Compat.ReadNewWriteNew  =>
              new DerivedCodec[Col[Elem]] {
                override def encoder: Encoder[Col[Elem]] = encodeBinary(_)
                override def decoder: Decoder[Col[Elem]] = {
                  case AttributeValue.Binary(bytes) => decodeBinary(bytes)
                  case av                           => Left(DecodingError.typeMismatch("Binary", av.typeName))
                }
              }
            case Schema1Compat.ReadBothWriteNew =>
              new DerivedCodec[Col[Elem]] {
                override def encoder: Encoder[Col[Elem]] = encodeBinary(_)
                override def decoder: Decoder[Col[Elem]] = {
                  case AttributeValue.Binary(bytes) => decodeBinary(bytes)
                  case AttributeValue.List(items)   => decodeList(items)
                  case av                           => Left(DecodingError.typeMismatch("Binary or List", av.typeName))
                }
              }
            case Schema1Compat.ReadBothWriteOld =>
              new DerivedCodec[Col[Elem]] {
                // Written as a List, so - unlike the Binary formats - its bytes have index paths.
                private[this] lazy val elementsCodecAt          =
                  DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, legacyByteCodec)
                override private[dynamodb] def codecAt(
                  node: DynamicOptic.Node
                ): Either[String, DynamoDBCodec.CodecAtSegment] =
                  node match {
                    case DynamicOptic.Node.AtIndex(i) =>
                      DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Index(i), legacyByteCodec)
                    case DynamicOptic.Node.Elements   => elementsCodecAt
                    case other                        => DynamoDBCodec.notNavigable(other)
                  }

                override def encoder: Encoder[Col[Elem]] = { (col: Col[Elem]) =>
                  val len = deconstructor.size(col)
                  val avs = new Array[AttributeValue](len)
                  var idx = 0
                  val it  = deconstructor.deconstruct(col).asInstanceOf[Iterator[Byte]]
                  while (it.hasNext) {
                    avs(idx) = AttributeValue.Binary(Array(it.next()))
                    idx += 1
                  }
                  AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
                }
                override def decoder: Decoder[Col[Elem]] = {
                  case AttributeValue.List(items)   => decodeList(items)
                  case AttributeValue.Binary(bytes) => decodeBinary(bytes)
                  case av                           => Left(DecodingError.typeMismatch("List or Binary", av.typeName))
                }
              }
          }
        } else {
          val nestedCodec = DynamoDBCodec.nested(elementCodec.asInstanceOf[DynamoDBCodec[Elem]])
          new NonSetCodec[Col[Elem]] {
            private[this] val checkElements                 = nestedCodec.mayWriteEmptySet
            private[this] lazy val elementsCodecAt          =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, nestedCodec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.AtIndex(i) =>
                  DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Index(i), nestedCodec)
                case DynamicOptic.Node.Elements   => elementsCodecAt
                case other                        => DynamoDBCodec.notNavigable(other)
              }

            override def encoder: Encoder[Col[Elem]] = { (col: Col[Elem]) =>
              val len = deconstructor.size(col)
              val avs = new Array[AttributeValue](len)
              var idx = 0
              val it  = deconstructor.deconstruct(col)
              while (it.hasNext) {
                val el = it.next()
                val av = nestedCodec.encoder(el)
                avs(idx) = if (checkElements) DynamoDBCodec.notEmptySet(av) else av
                idx += 1
              }
              AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
            }

            private[this] val elemClassTag = element.typeId.classTag.asInstanceOf[ClassTag[Elem]]

            override def decoder: Decoder[Col[Elem]] = { (av: AttributeValue) =>
              av match {
                case AttributeValue.List(items) =>
                  val builder                         = constructor.newBuilder[Elem](8)(elemClassTag)
                  var errors: DecodingError.Collector = null
                  val it                              = items.iterator
                  var index                           = 0
                  while (it.hasNext) {
                    nestedCodec.decoder(it.next()) match {
                      case Right(a)  => if (errors eq null) constructor.add(builder, a.asInstanceOf[Elem])
                      case Left(err) =>
                        if (errors eq null) errors = new DecodingError.Collector
                        errors.addAtIndex(err, index)
                    }
                    index += 1
                  }
                  if (errors eq null) {
                    val xs: Col[Elem] = constructor.result[Elem](builder)
                    Right(xs)
                  } else Left(errors.result())
                case _                          =>
                  Left(DecodingError.typeMismatch("List", av.typeName))
              }
            }
          }
        }
      }
    } else binding.asInstanceOf[BindingInstance[TC, ?, A]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[C[A]]]]

  override def deriveMap[F[_, _], M[_, _], K, V](
    key: Reflect[F, K],
    value: Reflect[F, V],
    typeId: TypeId[M[K, V]],
    binding: Binding.Map[M, K, V],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[M[K, V]],
    examples: Seq[M[K, V]]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[M[K, V]]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      val mapBinding = binding.asInstanceOf[Binding.Map[Map, Key, Value]]
      D.instance(key.metadata).zip(D.instance(value.metadata)).map { case (codec1, codec2) =>
        val constructor   = mapBinding.constructor
        val deconstructor = mapBinding.deconstructor
        val keyCodec      = DynamoDBCodec.nested(codec1.asInstanceOf[DynamoDBCodec[Key]])
        val keyEncoder    = keyCodec.encoder
        val keyDecoder    = keyCodec.decoder.asInstanceOf[Any => Either[DecodingError, Key]]
        val valueCodec    = DynamoDBCodec.nested(codec2.asInstanceOf[DynamoDBCodec[Value]])
        val valueEncoder  = valueCodec.encoder
        val valueDecoder  = valueCodec.decoder
        val isNativeMap   =
          if (key.isPrimitive)
            key.asPrimitive.get.typeId.name == "String"
          else
            false

        if (isNativeMap)
          new NonSetCodec[Map[Key, Value]]  {
            private[this] val checkValues                   = valueCodec.mayWriteEmptySet
            private[this] lazy val valuesCodecAt            =
              DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, valueCodec)
            override private[dynamodb] def codecAt(
              node: DynamicOptic.Node
            ): Either[String, DynamoDBCodec.CodecAtSegment] =
              node match {
                case DynamicOptic.Node.AtMapKey(DynamicValue.Primitive(PrimitiveValue.String(k))) =>
                  // The key on the wire is what the encoder writes: the key codec's output, not the raw key.
                  if (keyCodec eq stringCodec) DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Name(k), valueCodec)
                  else
                    keyEncoder.asInstanceOf[Any => AttributeValue](k) match {
                      case AttributeValue.String(wire) =>
                        DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Name(wire), valueCodec)
                      case other                       =>
                        Left(s"map key '$k' encodes as ${other.showType}, not a String, so it can't be a path segment")
                    }
                case DynamicOptic.Node.MapValues                                                  =>
                  valuesCodecAt
                case other                                                                        => DynamoDBCodec.notNavigable(other)
              }

            override def encoder: Encoder[Map[Key, Value]] =
              (m: Map[Key, Value]) => {
                val mapBuilder = JMapView.hash.builder[AttributeValue.String, AttributeValue]
                val it         = deconstructor.deconstruct(m)
                while (it.hasNext) {
                  val kv           = it.next()
                  val key          = deconstructor.getKey(kv)
                  val value: Value = deconstructor.getValue(kv)
                  val keyVal       = keyEncoder.asInstanceOf[Key => AttributeValue.String](key)
                  val av           = valueEncoder(value)
                  mapBuilder.addOne(keyVal, if (checkValues) DynamoDBCodec.notEmptySet(av) else av)
                }
                AttributeValue.Map(mapBuilder.result)
              }

            override def decoder: Decoder[Map[Key, Value]] =
              (av: AttributeValue) =>
                if (!av.isInstanceOf[AttributeValue.Map])
                  Left(DecodingError.typeMismatch("Map", if (av == null) "null" else av.typeName))
                else {
                  var errors: DecodingError.Collector = null
                  val map                             = av.asInstanceOf[AttributeValue.Map]
                  val builder                         = constructor.newObjectBuilder[Key, Value](8)
                  val it                              = map.value.iterator
                  while (it.hasNext) {
                    val entry = it.next()
                    val key   = keyDecoder(entry._1)
                    val value = valueDecoder(entry._2)
                    (key, value) match {
                      case (Right(k), Right(v)) => if (errors eq null) constructor.addObject(builder, k, v)
                      case _                    =>
                        if (errors eq null) errors = new DecodingError.Collector
                        key match { case Left(e) => errors.addAtName(e, entry._1.value); case _ => () }
                        value match { case Left(e) => errors.addAtName(e, entry._1.value); case _ => () }
                    }
                  }
                  if (errors eq null) {
                    val m = constructor.resultObject[Key, Value](builder)
                    Right(m)
                  } else Left(errors.result())
                }
          }
        else // non native Map encoding - Sequence of tuple2
          new DerivedCodec[Map[Key, Value]] {
            def encoder: Encoder[Map[Key, Value]] =
              (m: Map[Key, Value]) => {
                val len = deconstructor.size(m)
                val avs = new Array[AttributeValue](len)
                var idx = 0
                val it  = deconstructor.deconstruct(m)
                while (it.hasNext) {
                  val kv      = it.next()
                  val keyAv   = DynamoDBCodec.notEmptySet(keyEncoder(deconstructor.getKey(kv)))
                  val valueAv = DynamoDBCodec.notEmptySet(valueEncoder(deconstructor.getValue(kv)))
                  val tupleAv = AttributeValue.List(
                    scala.collection.immutable.ArraySeq(keyAv, valueAv)
                  )
                  avs(idx) = tupleAv
                  idx += 1
                }
                AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
              }

            def decoder: Decoder[Map[Key, Value]] = {
              case AttributeValue.List(value) =>
                val it                              = value.iterator
                var errors: DecodingError.Collector = null
                val builder                         = constructor.newObjectBuilder[Key, Value](8)
                var index                           = 0

                // Each entry is stored as a List of [key, value], so a bad key is at [index][0] and a bad value
                // at [index][1].
                while (it.hasNext) {
                  it.next() match {
                    case AttributeValue.List(kvItems) if kvItems.size == 2 =>
                      val kvIt  = kvItems.iterator
                      val key   = keyDecoder(kvIt.next())
                      val value = valueDecoder(kvIt.next())
                      (key, value) match {
                        case (Right(k), Right(v)) => if (errors eq null) constructor.addObject(builder, k, v)
                        case _                    =>
                          if (errors eq null) errors = new DecodingError.Collector
                          key match { case Left(e) => errors.addAtIndex(e.atIndex(0), index); case _ => () }
                          value match { case Left(e) => errors.addAtIndex(e.atIndex(1), index); case _ => () }
                      }
                    case other                                             =>
                      if (errors eq null) errors = new DecodingError.Collector
                      errors.addAtIndex(
                        DecodingError.failure(s"a Map entry is stored as a List of 2, found ${other.typeName}"),
                        index
                      )
                  }
                  index += 1
                }

                if (errors eq null) {
                  val m = constructor.resultObject[Key, Value](builder)
                  Right(m)
                } else Left(errors.result())

              case av => Left(DecodingError.typeMismatch("List", av.typeName))

            }

          }
      }
    } else binding.asInstanceOf[BindingInstance[TC, ?, ?]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[M[K, V]]]]

  override def deriveDynamic[F[_, _]](
    binding: Binding.Dynamic,
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[DynamicValue],
    examples: Seq[DynamicValue]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[DynamicValue]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) Lazy(dynamicValueCodec)
    else binding.asInstanceOf[BindingInstance[TC, ?, ?]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[DynamicValue]]]

  override def deriveWrapper[F[_, _], A, B](
    wrapped: Reflect[F, B],
    typeId: TypeId[A],
    binding: Binding.Wrapper[A, B],
    doc: Doc,
    modifiers: Seq[Modifier.Reflect],
    defaultValue: Option[A],
    examples: Seq[A]
  )(implicit F: HasBinding[F], D: HasInstance[F]): Lazy[DynamoDBCodec[A]] = {
    if (binding.isInstanceOf[Binding[?, ?]]) {
      val wrapperBinding = binding.asInstanceOf[Binding.Wrapper[A, Wrapped]]
      D.instance(wrapped.metadata).map { codec =>
        // A record field of this wrapper type is read/written through valueType, so it must be the
        // register kind the field occupies (see registerValueType).
        val fieldValueType = registerValueType(
          Reflect.Record.registers(
            Array[Reflect[F, ?]](
              new Reflect.Wrapper[F, A, B](wrapped, typeId, binding.asInstanceOf[F[BindingType.Wrapper[A, B], A]])
            )
          )(0)
        )
        new DerivedCodec[A] {
          override private[dynamodb] val valueType: Int                  = fieldValueType
          private[this] val unwrap                                       = wrapperBinding.unwrap
          private[this] val wrap                                         = wrapperBinding.wrap
          private[this] val wrappedCodec: DynamoDBCodec[Wrapped]         = codec.asInstanceOf[DynamoDBCodec[Wrapped]]
          override private[dynamodb] def storesNumberAsBinary: Boolean   = wrappedCodec.storesNumberAsBinary
          override private[dynamodb] def emptySetForNull: AttributeValue = wrappedCodec.emptySetForNull
          override private[dynamodb] def nullIsNone: Boolean             = wrappedCodec.nullIsNone

          override private[dynamodb] def codecAt(
            node: DynamicOptic.Node
          ): Either[String, DynamoDBCodec.CodecAtSegment] =
            wrappedCodec.codecAt(node)

          override def encoder: Encoder[A] = (a: A) => wrappedCodec.encoder(unwrap(a))

          override def decoder: Decoder[A] =
            (av: AttributeValue) => {
              val x: Either[DecodingError, Wrapped] = wrappedCodec.decoder(av)
              x match {
                case Right(w) =>
                  val a: A = wrap(w)
                  Right(a)
                case Left(e)  => Left(e)
              }
            }
        }
      }
    } else binding.asInstanceOf[BindingInstance[TC, ?, A]].instance
  }.asInstanceOf[Lazy[DynamoDBCodec[A]]]

  override def instanceOverrides: IndexedSeq[InstanceOverride] = {
    recursiveRecordCache.remove()
    super.instanceOverrides :+ InstanceOverrideByType[DynamoDBCodec, Json](TypeId.of[Json], Lazy(jsonAVCodec))
  }

  private[this] val stringCodec: DynamoDBCodec[String] =
    new NonSetCodec[String] {
      override def encoder: Encoder[String] =
        a => AttributeValue.String(a.toString)

      override def decoder: Decoder[String] = ValueDecoding.string(_)
    }

  private[this] val intCodec: DynamoDBCodec[Int] = new NonSetCodec[Int] {
    override private[dynamodb] val valueType: Int = DynamoDBCodec.intType
    override def encoder: Encoder[Int]            =
      (a: Int) => AttributeValue.Number(BigDecimal.valueOf(a.toLong))

    override def decoder: Decoder[Int] = ValueDecoding.int(_)
  }

  private[this] val longCodec: DynamoDBCodec[Long] = new NonSetCodec[Long] {
    override private[dynamodb] val valueType: Int = DynamoDBCodec.longType
    override def encoder: Encoder[Long]           = { (a: Long) =>
      AttributeValue.Number(BigDecimal.valueOf(a))
    }

    override def decoder: Decoder[Long] = ValueDecoding.long(_)
  }

  private[this] val unitCodec: DynamoDBCodec[Unit] =
    new NonSetCodec[Unit] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.unitType
      override def encoder: Encoder[Unit]           = _ => AttributeValue.Map.empty
      override def decoder: Decoder[Unit]           = {
        case m: AttributeValue.Map if m.value.isEmpty => Right(())
        case m: AttributeValue.Map                    =>
          Left(DecodingError.failure("a Unit is stored as an empty Map, found a Map with entries"))
        case av                                       => Left(DecodingError.typeMismatch("Map", av.typeName))
      }
    }

  private[this] val booleanCodec: DynamoDBCodec[Boolean] =
    new NonSetCodec[Boolean] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.booleanType
      override def encoder: Encoder[Boolean]        = b => AttributeValue.Bool(b)
      override def decoder: Decoder[Boolean]        = ValueDecoding.boolean(_)
    }

  private[this] val byteCodec: DynamoDBCodec[Byte] = byteCodecFor(schema1ByteCompat)

  // The codec of one byte in 2.x's List form of a byte sequence, whatever schema1ByteCompat is.
  private[this] val legacyByteCodec: DynamoDBCodec[Byte] = byteCodecFor(Schema1Compat.ReadBothWriteOld)

  private[this] def byteCodecFor(compat: Schema1Compat): DynamoDBCodec[Byte] =
    compat match {
      case Schema1Compat.ReadNewWriteNew =>
        // Default: encode as Number, decode Number only.
        new NonSetCodec[Byte] {
          override private[dynamodb] val valueType: Int = DynamoDBCodec.byteType
          override def encoder: Encoder[Byte]           = b => AttributeValue.Number(BigDecimal.valueOf(b.toLong))
          override def decoder: Decoder[Byte]           = {
            case AttributeValue.Number(bd) => numberAsByte(bd)
            case av                        => Left(DecodingError.typeMismatch("Number", av.typeName))
          }
        }
      case _                             =>
        // ReadBothWriteOld / ReadBothWriteNew — legacy stores a standalone Byte as a
        // single-byte AttributeValue.Binary (zio-schema 1.x's StandardType.ByteType mapping).
        val writeLegacy = compat == Schema1Compat.ReadBothWriteOld
        new NonSetCodec[Byte] {
          override private[dynamodb] val valueType: Int                = DynamoDBCodec.byteType
          override private[dynamodb] def storesNumberAsBinary: Boolean = writeLegacy
          override def encoder: Encoder[Byte]                          =
            if (writeLegacy) b => AttributeValue.Binary(Array(b))
            else b => AttributeValue.Number(BigDecimal.valueOf(b.toLong))
          override def decoder: Decoder[Byte]                          = {
            case AttributeValue.Number(bd)    => numberAsByte(bd)
            case AttributeValue.Binary(bytes) =>
              if (bytes.length == 1) Right(bytes(0))
              else
                Left(DecodingError.failure(s"a Byte stored as a Binary needs exactly one byte, found ${bytes.length}"))
            case av                           => Left(DecodingError.typeMismatch("Number or Binary", av.typeName))
          }
        }
    }

  private[this] val shortCodec: DynamoDBCodec[Short] =
    new NonSetCodec[Short] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.shortType
      override def encoder: Encoder[Short]          = s => AttributeValue.Number(BigDecimal.valueOf(s.toLong))
      override def decoder: Decoder[Short]          = ValueDecoding.short(_)
    }

  private[this] val floatCodec: DynamoDBCodec[Float] =
    new NonSetCodec[Float] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.floatType
      override def encoder: Encoder[Float]          = f => AttributeValue.Number(DynamoDBCodecDeriver.finiteFloat(f))
      override def decoder: Decoder[Float]          = ValueDecoding.float(_)
    }

  private[this] val doubleCodec: DynamoDBCodec[Double] =
    new NonSetCodec[Double] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.doubleType
      override def encoder: Encoder[Double]         = d => AttributeValue.Number(DynamoDBCodecDeriver.finiteDouble(d))
      override def decoder: Decoder[Double]         = ValueDecoding.double(_)
    }

  private[this] val charCodec: DynamoDBCodec[Char] =
    new NonSetCodec[Char] {
      override private[dynamodb] val valueType: Int = DynamoDBCodec.charType
      override def encoder: Encoder[Char]           = c => AttributeValue.String(c.toString)
      override def decoder: Decoder[Char]           = {
        case AttributeValue.String(s) if s.length == 1 => Right(s.charAt(0))
        case AttributeValue.String(s)                  =>
          Left(DecodingError.failure(s"a Char is stored as a String of one character, found ${s.length}"))
        case av                                        => Left(DecodingError.typeMismatch("String", av.typeName))
      }
    }

  private[this] val bigIntCodec: DynamoDBCodec[BigInt] =
    new NonSetCodec[BigInt] {
      override def encoder: Encoder[BigInt] = bi => AttributeValue.Number(BigDecimal(bi))
      override def decoder: Decoder[BigInt] = ValueDecoding.bigInt(_)
    }

  private[this] val bigDecimalCodec: DynamoDBCodec[BigDecimal] =
    new NonSetCodec[BigDecimal] {
      override def encoder: Encoder[BigDecimal] = bd => AttributeValue.Number(bd)
      override def decoder: Decoder[BigDecimal] = ValueDecoding.bigDecimal(_)
    }

  private[this] def temporalStringCodec[A](
    typeName: String,
    encode: A => String,
    decode: String => A
  ): DynamoDBCodec[A] =
    new NonSetCodec[A] {
      override def encoder: Encoder[A] = a => AttributeValue.String(encode(a))
      override def decoder: Decoder[A] = ValueDecoding.parsed(_, typeName, decode)
    }

  private[this] val dayOfWeekCodec: DynamoDBCodec[DayOfWeek] =
    temporalStringCodec("DayOfWeek", _.name, DayOfWeek.valueOf)

  private[this] val durationCodec: DynamoDBCodec[Duration] =
    temporalStringCodec("Duration", _.toString, Duration.parse)

  private[this] val instantCodec: DynamoDBCodec[Instant] =
    temporalStringCodec(
      "Instant",
      if (schema1InstantCompat == Schema1Compat.ReadBothWriteOld) _.toString else SortableInstant.format,
      Instant.parse
    )

  private[this] val localDateCodec: DynamoDBCodec[LocalDate] =
    temporalStringCodec("LocalDate", _.toString, LocalDate.parse)

  private[this] val localDateTimeCodec: DynamoDBCodec[LocalDateTime] =
    temporalStringCodec("LocalDateTime", _.toString, LocalDateTime.parse)

  private[this] val localTimeCodec: DynamoDBCodec[LocalTime] =
    temporalStringCodec("LocalTime", _.toString, LocalTime.parse)

  private[this] val monthCodec: DynamoDBCodec[Month] =
    temporalStringCodec("Month", _.name, Month.valueOf)

  private[this] val monthDayCodec: DynamoDBCodec[MonthDay] =
    temporalStringCodec("MonthDay", _.toString, MonthDay.parse)

  private[this] val offsetDateTimeCodec: DynamoDBCodec[OffsetDateTime] =
    temporalStringCodec("OffsetDateTime", _.toString, OffsetDateTime.parse)

  private[this] val offsetTimeCodec: DynamoDBCodec[OffsetTime] =
    temporalStringCodec("OffsetTime", _.toString, OffsetTime.parse)

  private[this] val periodCodec: DynamoDBCodec[Period] =
    temporalStringCodec("Period", _.toString, Period.parse)

  // Each stored name and alias, for the unknown-field check. Two stored fields with the same name would read and write
  // each other's values, so that fails derivation: it is a mistake in the schema, not in any item.
  private[this] def storedNames(
    fieldInfos: Array[FieldInfo],
    typeId: TypeId[?]
  ): java.util.HashMap[String, FieldInfo] = {
    val names = new java.util.HashMap[String, FieldInfo](fieldInfos.length)
    fieldInfos.foreach { fi =>
      (fi.getName +: fi.aliasNames).foreach { name =>
        val other = names.put(name, fi)
        if ((other ne null) && (other ne fi)) {
          if (other.nonTransient && fi.nonTransient)
            throw new IllegalArgumentException(
              s"Cannot derive a DynamoDB codec for ${typeId.name}: fields '${other.span.name}' and " +
                s"'${fi.span.name}' are both stored under '$name' (check @rename, @alias and the field name mapper)"
            )
          if (other.nonTransient) names.put(name, other)
        }
      }
    }
    names
  }

  // A case record of a variant with a discriminator field shares its map with that field, so a field stored or aliased
  // under the same name would write over the case name, or read it as its own value.
  private[this] def notStoredUnder(
    discriminatorName: String,
    names: java.util.HashMap[String, FieldInfo],
    typeId: TypeId[?]
  ): Unit = {
    val fi = names.get(discriminatorName)
    if ((fi ne null) && fi.nonTransient)
      throw new IllegalArgumentException(
        s"Cannot derive a DynamoDB codec for ${typeId.name}: field '${fi.span.name}' is stored under " +
          s"'$discriminatorName', the discriminator field (check @rename, @alias and the field name mapper)"
      )
  }

  private[this] def numberAsByte(bd: BigDecimal): Either[DecodingError, Byte] =
    if (ValueDecoding.fitsIn(bd, Byte.MinValue, Byte.MaxValue)) Right(bd.byteValue)
    else Left(ValueDecoding.doesNotFit(bd, "Byte"))

  private[this] def numberAsYear(bd: BigDecimal): Either[DecodingError, Year] =
    if (ValueDecoding.fitsIn(bd, Year.MIN_VALUE.toLong, Year.MAX_VALUE.toLong)) Right(Year.of(bd.intValue))
    else Left(ValueDecoding.doesNotFit(bd, "Year"))

  private[this] val yearCodec: DynamoDBCodec[Year] =
    schema1YearCompat match {
      case Schema1Compat.ReadNewWriteNew =>
        // Default: encode as Number, decode Number only.
        new NonSetCodec[Year] {
          override def encoder: Encoder[Year] = y => AttributeValue.Number(BigDecimal.valueOf(y.getValue.toLong))
          override def decoder: Decoder[Year] = {
            case AttributeValue.Number(bd) => numberAsYear(bd)
            case av                        =>
              Left(DecodingError.typeMismatch("Number", av.typeName))
          }
        }
      case _                             =>
        // ReadBothWriteOld / ReadBothWriteNew — legacy stores Year as a zero-padded String
        // with EXCEEDS_PAD sign style: "0001", "2023", "+10000", "-0001".
        val fmt         = new DateTimeFormatterBuilder()
          .appendValue(ChronoField.YEAR, 4, 10, SignStyle.EXCEEDS_PAD)
          .toFormatter()
        val writeLegacy = schema1YearCompat == Schema1Compat.ReadBothWriteOld
        new NonSetCodec[Year] {
          override def encoder: Encoder[Year] =
            if (writeLegacy) y => AttributeValue.String(fmt.format(y))
            else y => AttributeValue.Number(BigDecimal.valueOf(y.getValue.toLong))
          override def decoder: Decoder[Year] = {
            case AttributeValue.Number(bd) => numberAsYear(bd)
            case AttributeValue.String(s)  =>
              try Right(Year.parse(s, fmt))
              catch { case _: Exception => Left(DecodingError.failure(s"'$s' isn't a valid Year")) }
            case av                        => Left(DecodingError.typeMismatch("Number or String", av.typeName))
          }
        }
    }

  private[this] val yearMonthCodec: DynamoDBCodec[YearMonth] =
    temporalStringCodec("YearMonth", _.toString, YearMonth.parse)

  private[this] val zoneIdCodec: DynamoDBCodec[ZoneId] =
    temporalStringCodec("ZoneId", _.getId, ZoneId.of)

  private[this] val zoneOffsetCodec: DynamoDBCodec[ZoneOffset] =
    temporalStringCodec("ZoneOffset", _.getId, ZoneOffset.of)

  private[this] val zonedDateTimeCodec: DynamoDBCodec[ZonedDateTime] =
    temporalStringCodec("ZonedDateTime", _.toString, ZonedDateTime.parse)

  private[this] val currencyCodec: DynamoDBCodec[Currency] =
    temporalStringCodec("Currency", _.getCurrencyCode, Currency.getInstance)

  private[this] val uuidCodec: DynamoDBCodec[UUID] =
    temporalStringCodec("UUID", _.toString, UUID.fromString)

  private[this] val recursiveRecordCache = new ThreadLocal[java.util.HashMap[TypeId[?], Array[FieldInfo]]] {
    override def initialValue: java.util.HashMap[TypeId[?], Array[FieldInfo]] = new java.util.HashMap
  }

  private[this] val discriminatorFields = new ThreadLocal[List[DiscriminatorFieldInfo]] {
    override def initialValue: List[DiscriminatorFieldInfo] = Nil
  }

  private[this] def isOptional[F[_, _], A](reflect: Reflect[F, A]): Boolean =
    !requireOptionFields && reflect.isVariant && {
      val variant = reflect.asVariant.get
      val typeId  = reflect.typeId
      val cases   = variant.cases
      (typeId.owner == Owner.fromPackagePath("scala") && typeId.name == "Option" &&
        cases.length == 2 && cases(1).name == "Some") ||
      typeId.isMaybe
    }

  // 2.x always stored a sealed trait where no case has fields as the bare name.
  private[this] def readsCaseNames: Boolean  = enumValuesAsStrings || schema1EnumCompat != Schema1Compat.ReadNewWriteNew
  private[this] def writesCaseNames: Boolean =
    enumValuesAsStrings || schema1EnumCompat == Schema1Compat.ReadBothWriteOld

  private[this] def isEnumeration[F[_, _], A](cases: IndexedSeq[Term[F, A, ?]]): Boolean =
    writesCaseNames && cases.forall { case_ =>
      val caseReflect = case_.value
      caseReflect.asRecord.exists(_.fields.isEmpty) ||
      caseReflect.isVariant && caseReflect.asVariant.map(_.cases).forall(isEnumeration)
    }

  private[this] def getDefaultValue[F[_, _], A](fieldReflect: Reflect[F, A]): Option[?] =
    if (requireDefaultValueFields) None
    else fieldReflect.asInstanceOf[Reflect[Binding, A]].getDefaultValue

  private[this] def emptyCollectionConstructorFor[F[_, _], A](reflect: Reflect[F, A]): () => AnyRef =
    if (requireCollectionFields) null
    else if (reflect.isSequence) {
      val seq         = reflect.asSequenceUnknown.get.sequence
      implicit val ct = seq.elemClassTag.asInstanceOf[scala.reflect.ClassTag[Elem]]
      val constructor =
        (if (seq.seqBinding.isInstanceOf[Binding[?, ?]]) seq.seqBinding
         else seq.seqBinding.asInstanceOf[BindingInstance[TC, ?, A]].binding)
          .asInstanceOf[Binding.Seq[Col, Elem]]
          .constructor
      () => constructor.empty.asInstanceOf[AnyRef]
    } else if (reflect.isMap) {
      val map         = reflect.asMapUnknown.get.map
      val constructor =
        (if (map.mapBinding.isInstanceOf[Binding[?, ?]]) map.mapBinding
         else map.mapBinding.asInstanceOf[BindingInstance[TC, ?, A]].binding)
          .asInstanceOf[Binding.Map[Map, Key, Value]]
          .constructor
      () => constructor.emptyObject.asInstanceOf[AnyRef]
    } else null

  private[this] def discriminator[F[_, _], A](caseReflect: Reflect[F, A]): Discriminator[?] =
    caseReflect.asVariant.get.variantBinding
      .asInstanceOf[BindingInstance[TC, ?, ?]]
      .binding
      .asInstanceOf[Binding.Variant[A]]
      .discriminator

  private[this] def hasOnlyRecordAndVariantCases[F[_, _], A](cases: IndexedSeq[Term[F, A, ?]]): Boolean =
    cases.forall { case_ =>
      val caseReflect = case_.value
      caseReflect.isRecord || caseReflect.asVariant.map(_.cases).forall(hasOnlyRecordAndVariantCases)
    }

  // The registers a record's fields occupy, by ZIO Blocks' own rule (Reflect.Record.registers): the one its macros
  // and any binding built with its public API follow, so each field is read and written where the binding's
  // constructor and deconstructor expect it.
  private def fieldRegisters[F[_, _], A](fields: IndexedSeq[Term[F, A, ?]]): Array[Register[Any]] = {
    val reflects = new Array[Reflect[F, ?]](fields.length)
    var idx      = 0
    while (idx < reflects.length) {
      reflects(idx) = fields(idx).value
      idx += 1
    }
    Reflect.Record.registers(reflects)
  }

  // The register kind of a field's register. A record field is read and written through this rather than its
  // codec's valueType, which a hand-written codec on a primitive field (an `.instance` override) leaves at objectType.
  private def registerValueType(register: Register[Any]): Int =
    (register: AnyRef) match {
      case r if r eq Register.Unit => DynamoDBCodec.unitType
      case _: Register.Boolean     => DynamoDBCodec.booleanType
      case _: Register.Byte        => DynamoDBCodec.byteType
      case _: Register.Char        => DynamoDBCodec.charType
      case _: Register.Short       => DynamoDBCodec.shortType
      case _: Register.Float       => DynamoDBCodec.floatType
      case _: Register.Int         => DynamoDBCodec.intType
      case _: Register.Double      => DynamoDBCodec.doubleType
      case _: Register.Long        => DynamoDBCodec.longType
      case _                       => DynamoDBCodec.objectType
    }

} // end class DynamoDBCodecDeriver

private object FieldInfo {
  // A marker compared by reference, never decoded: nothing else holds this instance.
  val UnderSeveralNames: AttributeValue = AttributeValue.String("")

  // Set while a field's default is being encoded to see whether it's an empty set.
  private val encodingDefault: ThreadLocal[java.lang.Boolean] = new ThreadLocal

  private def writesEmptySet(codec: DynamoDBCodec[Any], default: Any): Boolean = {
    encodingDefault.set(java.lang.Boolean.TRUE)
    try DynamoDBCodec.isEmptySet(codec.encoder(default))
    catch { case NonFatal(_) => false }
    finally encodingDefault.remove()
  }
}

private final class FieldInfo(
  val span: DynamicOptic.Node.Field,            // original field name — used in decode error paths
  private val defaultValue: Option[?],          // schema-derived default; None if requireDefaultValueFields
  val emptyCollectionConstructor: () => AnyRef, // null when the field is not a collection
  val offset: RegisterOffset,
  valueType: Int,
  val isOptional: Boolean,
  val usesNullSentinel: Boolean = false
) {
  var nonTransient: Boolean       = true
  var nonEncodeTransient: Boolean = true

  // Whether a missing attribute reads back as `None`: an optional field with no default, or a default of `None`. Only
  // then can `None` be left out of the item; a field defaulting to `Some(...)` would read back as that default.
  val readsMissingAsNone: Boolean                     =
    isOptional && (defaultValue match {
      case Some(dv) => if (usesNullSentinel) MaybeSupport.isAbsent(dv.asInstanceOf[AnyRef]) else dv == None
      case _        => true
    })
  // Whether a missing attribute reads back as an empty set would, or as `None`: only then can an empty set, which
  // DynamoDB can't store, be left out of the item. A default is what's read, whatever the field's type, so it decides.
  // A default can hold the record it belongs to, so encoding it can ask about the same field again, which a lazy val
  // can't handle. That only happens inside a record, and a default that writes a record doesn't write a set, so the
  // answer there is no, and isn't kept.
  private[this] var missingAsEmpty: java.lang.Boolean = null
  def readsMissingAsEmpty: Boolean                    = {
    val known = missingAsEmpty // read once: threads can share a codec, and at worst each works the answer out
    if (known ne null) known.booleanValue
    else if (FieldInfo.encodingDefault.get ne null) false
    else {
      val answer = readsMissingAsNone || (defaultValue match {
        case Some(dv) => FieldInfo.writesEmptySet(codec.asInstanceOf[DynamoDBCodec[Any]], dv)
        case _        => emptyCollectionConstructor ne null
      })
      missingAsEmpty = answer
      answer
    }
  }
  private[this] var name: String                      = null
  private[this] var nameKey: AttributeValue.String    = null
  private[this] var codec: DynamoDBCodec[?]           = null
  var mayBeEmptySet: Boolean                          = true

  // The key is built once here rather than on every encode and decode.
  def setName(name: String): Unit = {
    this.name = name
    this.nameKey = AttributeValue.String(name)
    // An alias equal to the stored name adds nothing, and would otherwise look like a second name in use.
    if (aliasKeys ne null) {
      val kept = aliasKeys.filterNot(_ == nameKey)
      aliasKeys = if (kept.isEmpty) null else kept
    }
  }

  def getName: String = name

  def failEmptySet(): Nothing =
    throw new IllegalArgumentException(
      s"DynamoDB can't store an empty set, and field '$name' wouldn't read back as empty without one"
    )

  def getNameKey: AttributeValue.String = nameKey

  // `@alias` names decoding also accepts; null when the field has none, so other fields do no extra lookups.
  private[this] var aliasKeys: Array[AttributeValue.String] = null

  def addAlias(alias: String): Unit = {
    val key = AttributeValue.String(alias)
    if (aliasKeys eq null) aliasKeys = Array(key)
    else if (!aliasKeys.contains(key)) aliasKeys = aliasKeys :+ key
  }

  def hasAliases: Boolean = aliasKeys ne null

  def aliasNames: Seq[String] = if (aliasKeys eq null) Nil else aliasKeys.toSeq.map(_.value)

  def nameHolding(values: Map[AttributeValue.String, AttributeValue], av: AttributeValue): String =
    if (aliasKeys eq null) name
    else aliasKeys.find(key => values.getOrElse(key, null) eq av).fold(name)(_.value)

  // The value under whichever of the field's names is used, null if none, or FieldInfo.UnderSeveralNames.
  def underAnyName(
    values: Map[AttributeValue.String, AttributeValue],
    stored: AttributeValue
  ): AttributeValue = {
    var found   = stored
    var several = false
    var i       = 0
    while (i < aliasKeys.length) {
      val av = values.getOrElse(aliasKeys(i), null)
      if (av ne null) {
        if (found ne null) several = true
        found = av
      }
      i += 1
    }
    if (several) FieldInfo.UnderSeveralNames else found
  }

  def severalNamesMessage(values: Map[AttributeValue.String, AttributeValue]): String =
    (nameKey +: aliasKeys.toSeq)
      .filter(values.contains)
      .map(_.value)
      .mkString("stored under more than one of its names: '", "', '", "'")

  def setCodec(codec: DynamoDBCodec[?]): Unit = {
    this.codec = codec
    this.mayBeEmptySet = codec.mayWriteEmptySet
  }

  def getCodec: DynamoDBCodec[?] = codec

  def getValueType: Int = valueType

  def setMissingValueOrDefault(regs: Registers, accumulate: DecodingError => Unit): Unit =
    if (defaultValue.isDefined) {
      val dv = defaultValue.get
      getValueType match {
        case DynamoDBCodec.intType     => regs.setInt(offset, dv.asInstanceOf[Int])
        case DynamoDBCodec.longType    => regs.setLong(offset, dv.asInstanceOf[Long])
        case DynamoDBCodec.booleanType => regs.setBoolean(offset, dv.asInstanceOf[Boolean])
        case DynamoDBCodec.byteType    => regs.setByte(offset, dv.asInstanceOf[Byte])
        case DynamoDBCodec.charType    => regs.setChar(offset, dv.asInstanceOf[Char])
        case DynamoDBCodec.shortType   => regs.setShort(offset, dv.asInstanceOf[Short])
        case DynamoDBCodec.floatType   => regs.setFloat(offset, dv.asInstanceOf[Float])
        case DynamoDBCodec.doubleType  => regs.setDouble(offset, dv.asInstanceOf[Double])
        case _                         => regs.setObject(offset, dv.asInstanceOf[AnyRef])
      }
    } else if (isOptional) {
      regs.setObject(offset, if (usesNullSentinel) MaybeSupport.absent else None)
    } else if (emptyCollectionConstructor ne null) {
      regs.setObject(offset, emptyCollectionConstructor())
    } else {
      accumulate(DecodingError.missingField(getName))
    }

}

// The codec at each field of a record codec, keyed by Scala name and adding its wire name - or, for a
// tuple stored as a list, its position. Built once, so resolving a key or path allocates nothing.
private object FieldCodecs {
  def index(
    fields: Array[FieldInfo],
    omitsNone: Boolean
  ): java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]] = {
    val m = new java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]](fields.length * 2)
    fields.foreach(fi =>
      m.put(
        fi.span.name,
        // A transient field is never written, so no attribute path reaches it.
        if (fi.nonTransient)
          DynamoDBCodec.fieldCodecAt(
            fi.getName,
            fi.getCodec,
            fi.readsMissingAsEmpty,
            omitsNone && fi.readsMissingAsNone,
            fi.readsMissingAsNone,
            fi.usesNullSentinel,
            fi.aliasNames.toList
          )
        else Left(s"field '${fi.span.name}' is transient, so it isn't stored and has no attribute path")
      )
    )
    m
  }

  def positional(fields: Array[FieldInfo]): java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]] = {
    val m   = new java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]](fields.length * 2)
    var idx = 0
    while (idx < fields.length) {
      val fi = fields(idx)
      m.put(fi.span.name, DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Index(idx), fi.getCodec))
      idx += 1
    }
    m
  }

  def codecAt(
    node: DynamicOptic.Node,
    codecs: java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]]
  ): Either[String, DynamoDBCodec.CodecAtSegment] =
    node match {
      case DynamicOptic.Node.Field(n) =>
        val atSegment = codecs.get(n)
        if (atSegment ne null) atSegment else Left(s"field '$n' not found")
      case other                      => DynamoDBCodec.notNavigable(other)
    }
}

// The codec at each case of a variant codec. Nested sealed traits are flattened into their leaf cases on
// the wire, so naming one adds no segment; a leaf case adds `segment(leaf)`. Built once, as for records.
private object CaseCodecs {
  // While no case of a sealed trait had fields, a case was stored as its bare name. It holds no fields, so it's read as
  // the case with none stored: a field added since then takes its default, or is reported as missing.
  def decodeName[A](
    name: AttributeValue.String,
    leaf: CaseLeafInfo,
    noFields: AttributeValue.Map
  ): Either[DecodingError, A] =
    if (leaf eq null) Left(DecodingError.failure(s"unknown case '${name.value}'"))
    else
      leaf.codec.asInstanceOf[DynamoDBCodec[A]].decoder(noFields) match {
        case Left(e) => Left(e.atName(name.value))
        case right   => right
      }

  def index(
    caseMap: java.util.HashMap[String, CaseLeafInfo],
    self: DynamoDBCodec[_],
    segment: CaseLeafInfo => DynamoDBCodec.Segment
  ): java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]] = {
    val codecs = new java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]]()
    val toSelf = DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, self)
    val it     = caseMap.values.iterator
    while (it.hasNext) {
      val leaf = it.next()
      val at   = segment(leaf)
      codecs.put(
        leaf.spans.head.name,
        DynamoDBCodec.codecAtSegment(at, leaf.codec, oneOfCases = at.isInstanceOf[DynamoDBCodec.Segment.Name])
      )
      leaf.spans.tail.foreach(span => codecs.putIfAbsent(span.name, toSelf))
    }
    codecs
  }

  def codecAt(
    node: DynamicOptic.Node,
    codecs: java.util.HashMap[String, Either[String, DynamoDBCodec.CodecAtSegment]]
  ): Either[String, DynamoDBCodec.CodecAtSegment] =
    node match {
      case DynamicOptic.Node.Case(n) =>
        val atSegment = codecs.get(n)
        if (atSegment ne null) atSegment else Left(s"case '$n' not found")
      case other                     => DynamoDBCodec.notNavigable(other)
    }
}

// Reads NULL, as 2.x stored a case without fields, as the case with none stored: a field added to it since takes its
// default, or is reported as missing. `writtenAs` is the form 2.x wrote, or null to write the case's own.
private class Schema1CaseCodec[A](underlying: DerivedCodec[A], writtenAs: AttributeValue) extends DerivedCodec[A] {
  override private[dynamodb] def storesNumberAsBinary: Boolean = underlying.storesNumberAsBinary
  override private[dynamodb] def mayWriteEmptySet: Boolean     = underlying.mayWriteEmptySet

  override private[dynamodb] def codecAt(
    node: DynamicOptic.Node
  ): Either[String, DynamoDBCodec.CodecAtSegment] = underlying.codecAt(node)

  override def encoder: Encoder[A] = if (writtenAs ne null) _ => writtenAs else underlying.encoder

  override def decoder: Decoder[A] =
    av => underlying.decoder(if (av eq AttributeValue.Null) AttributeValue.Map.empty else av)
}

private object Schema1CaseCodec {
  // A case with a codec of its own keeps the form that codec writes.
  def apply(codec: DynamoDBCodec[?], writtenAs: AttributeValue): DynamoDBCodec[?] =
    codec match {
      case derived: DerivedCodec[a] => new Schema1CaseCodec[a](derived, writtenAs)
      case own                      => own
    }
}

// Stored as {"Left": value} or {"Right": value}, whatever the discriminator. Unlike a sealed trait's case, a side always
// has exactly one field, so that field's name isn't stored.
private class EitherCodec(left: EitherCodec.Side, right: EitherCodec.Side) extends NonSetCodec[Either[Any, Any]] {
  override private[dynamodb] def codecAt(
    node: DynamicOptic.Node
  ): Either[String, DynamoDBCodec.CodecAtSegment] =
    node match {
      case DynamicOptic.Node.Case(left.name)  => left.codecAtCase
      case DynamicOptic.Node.Case(right.name) => right.codecAtCase
      case other                              => DynamoDBCodec.notNavigable(other)
    }

  override def encoder: Encoder[Either[Any, Any]] = {
    case Left(value)  => left.encode(value)
    case Right(value) => right.encode(value)
  }

  override def decoder: Decoder[Either[Any, Any]] = {
    case AttributeValue.Map(m) if m.size == 1 =>
      val (key, av) = m.head
      if (key == left.key) left.decode(av).map(Left(_))
      else if (key == right.key) right.decode(av).map(Right(_))
      else Left(DecodingError.failure(s"an Either is stored under 'Left' or 'Right', found '${key.value}'"))
    case AttributeValue.Map(m)                =>
      Left(DecodingError.failure(s"an Either is stored as a Map with one entry, found ${m.size} entries"))
    case av                                   => Left(DecodingError.typeMismatch("Map", av.typeName))
  }
}

private object EitherCodec {
  final class Side(val name: String, sideCodec: DynamoDBCodec[Any]) {
    val key: AttributeValue.String = AttributeValue.String(name)
    private[this] val valueCodec   = DynamoDBCodec.nested(sideCodec)

    def encode(value: Any): AttributeValue =
      AttributeValue.Map(JMapView.hash.single(key, DynamoDBCodec.notEmptySet(valueCodec.encoder(value))))

    def decode(av: AttributeValue): Either[DecodingError, Any] =
      valueCodec.decoder(av).left.map(_.atName(name))

    lazy val codecAtCase: Either[String, DynamoDBCodec.CodecAtSegment] =
      DynamoDBCodec.codecAtSegment(
        DynamoDBCodec.Segment.Name(name),
        new SideCodec(name == "Left", valueCodec),
        oneOfCases = true
      )
  }

  // What's stored under a side's name is the value itself, so its `value` field adds no path segment.
  private class SideCodec(isLeft: Boolean, valueCodec: DynamoDBCodec[Any]) extends DerivedCodec[Either[Any, Any]] {
    private[this] val valueCodecAt = DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Transparent, valueCodec)

    override private[dynamodb] def storesNumberAsBinary: Boolean = valueCodec.storesNumberAsBinary
    override private[dynamodb] def mayWriteEmptySet: Boolean     = valueCodec.mayWriteEmptySet

    override private[dynamodb] def codecAt(
      node: DynamicOptic.Node
    ): Either[String, DynamoDBCodec.CodecAtSegment] =
      node match {
        case DynamicOptic.Node.Field("value") => valueCodecAt
        case other                            => DynamoDBCodec.notNavigable(other)
      }

    override def encoder: Encoder[Either[Any, Any]] = either => valueCodec.encoder(either.merge)
    override def decoder: Decoder[Either[Any, Any]] =
      av => valueCodec.decoder(av).map(value => if (isLeft) Left(value) else Right(value))
  }
}

private case class DiscriminatorFieldInfo(name: String, value: String)

private sealed trait CaseInfo

private class CaseLeafInfo(
  var codec: DynamoDBCodec[?],
  val spans: List[DynamicOptic.Node.Case]
) extends CaseInfo {
  private[this] var name: String                   = null
  private[this] var nameKey: AttributeValue.String = null

  // Set with DiscriminatorKind.None only.
  var withoutFields: Boolean = false

  def setName(name: String): Unit = {
    this.name = name
    this.nameKey = AttributeValue.String(name)
  }

  def getName = this.name

  def getNameKey: AttributeValue.String = nameKey
}

private class CaseNodeInfo[A](
  private[this] val discriminator: Discriminator[A],
  private[this] val caseInfos: Array[CaseInfo]
) extends CaseInfo {
  @tailrec
  final def discriminate(x: A): CaseLeafInfo =
    caseInfos(discriminator.discriminate(x)) match {
      case eli: CaseLeafInfo => eli
      case eni               => eni.asInstanceOf[CaseNodeInfo[A]].discriminate(x)
    }
}

private sealed trait EnumInfo

private case class EnumLeafInfo(name: String, constructor: Constructor[?]) extends EnumInfo

private case class EnumNodeInfo[A](
  discriminator: Discriminator[A],
  enumInfos: Array[EnumInfo]
) extends EnumInfo {
  @tailrec
  final def discriminate(x: A): EnumLeafInfo =
    enumInfos(discriminator.discriminate(x)) match {
      case eli: EnumLeafInfo => eli
      case eni               => eni.asInstanceOf[EnumNodeInfo[A]].discriminate(x)
    }
}
