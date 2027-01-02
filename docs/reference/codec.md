---
id: codec
title: "Codec Configuration"
---

`DynamoDBCodecDeriver` turns a zio-blocks `Schema[A]` into a `DynamoDBCodec[A]`
(encode/decode between `A` and `AttributeValue`). It's what both API levels use under the
hood — the [High-Level API](crud/high-level.md) invokes it automatically for every
`derives Schema` model; the [Low-Level API](crud/low-level.md) can invoke it directly when
you want a codec without going through `put`/`get`/... at all:

```scala mdoc:compile-only
import zio.blocks.schema.Schema
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }

case class Order(customerId: String, orderId: String, total: Double) derives Schema

val codec: DynamoDBCodec[Order] = Schema[Order].deriving(DynamoDBCodecDeriver).derive
val item                        = codec.toItem(Order("cust-42", "ord-1", 129.99))
val back                        = codec.fromItem(item)
```

Configuration works at two levels: deriver-wide factory parameters (`withXxx` methods,
applied to every type the deriver touches) and per-type/per-field `@Modifier` annotations
(override the deriver-wide setting for just that type or field).

## Deriver-wide factory parameters

`DynamoDBCodecDeriver` is immutable — every `withXxx` method returns a new configured
instance rather than mutating the shared default:

```scala mdoc:compile-only
import zio.blocks.schema.Schema
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.blocks.schema.json.DiscriminatorKind

case class Order(customerId: String, orderId: String) derives Schema

val configured = DynamoDBCodecDeriver
  .withEnumValuesAsStrings(false)
  .withDiscriminatorKind(DiscriminatorKind.Field("_type"))

val codec = Schema[Order].deriving(configured).derive
```

| Method | Default | Effect |
|---|---|---|
| `withEnumValuesAsStrings` | `true` | Field-less sealed-trait cases encode as bare `AttributeValue.String("CaseName")` when `true`; `{"CaseName": {}}` (Map-wrapped) when `false`. Applies only while no case has fields: see [below](#adding-the-first-field-to-an-enum). `withSchema1EnumCompatibility(ReadBothWriteOld)` overrides `false`. |
| `withDiscriminatorKind` | `DiscriminatorKind.Key` | `Key` wraps a case's fields under its name (`{"CaseName": {...}}`); `Field(name)` flattens a discriminator field alongside the real fields (`{...fields, name: "CaseName"}`); `None` writes no case marker at all, so an item reads as the first case that decodes: avoid it when one case has a sealed-trait field and another a `String` field of the same name, as a string equal to one of the trait's case names fits both. |
| `withFieldNameMapper` | `NameMapper.Identity` | Renaming strategy applied to every field name, unless overridden per-type by `@Modifier.fieldNaming`. |
| `withCaseNameMapper` | `NameMapper.Identity` | Same, for sealed-trait case names; overridden per-type by `@Modifier.caseNaming`. |
| `withTransientNone` | `true` | `None` fields are omitted from the encoded map when `true`, and an update setting one to `None` removes it; written as `AttributeValue.Null` when `false`. A field whose default isn't `None` is written as `AttributeValue.Null`, since a missing one would read back as the default (unless `withRequireDefaultValueFields(true)`, where defaults aren't used). |
| `withRequireOptionFields` | `false` | When `true`, an `Option` field is required: `None` is written as `AttributeValue.Null` and a missing key on decode is an error. When `false`, a missing key decodes as `None`. |
| `withRequiredCollectionFields` | `false` | Whether a missing collection key on decode is an error (`true`) or treated as empty (`false`). |
| `withRequireDefaultValueFields` | `false` | When `true`, declared defaults are ignored: a missing key is handled as if the field had no default, so it's an error, except that an `Option` field reads as `None` and a collection as empty (unless `withRequireOptionFields` / `withRequiredCollectionFields`). When `false`, a missing key reads as the default. A field equal to its default is always written; see [Fields missing from the stored item](crud/high-level.md#fields-missing-from-the-stored-item). |
| `withRejectExtraFields` | `false` | Whether an unrecognized key in the decoded map is an error (`true`), overridden per-type by `@Modifier.noExtraFields`. |
| `withSchema1TupleCompatibility` | `ReadNewWriteNew` | How tuples are stored. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1ByteSequenceCompatibility` | `ReadNewWriteNew` | How byte sequences such as `Chunk[Byte]` and `Array[Byte]` are stored. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1ByteCompatibility` | `ReadNewWriteNew` | How a standalone `Byte` and a `Set[Byte]` are stored. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1YearCompatibility` | `ReadNewWriteNew` | How `Year` is stored. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1InstantCompatibility` | `ReadNewWriteNew` | How `Instant` is stored. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1NoneCompatibility` | `ReadNewWriteNew` | What an update that sets an `Option` field to `None` does. See [Schema1Compat](#schema1compat-migrating-from-2x). |
| `withSchema1EnumCompatibility` | `ReadNewWriteNew` | How a case without fields is stored when another case of its sealed trait has some. See [Schema1Compat](#schema1compat-migrating-from-2x). |

Unlike the ZIO Blocks JSON codec, there are no `withTransientDefaultValue` and `withTransientEmptyCollection` settings: a
field equal to its default is always written, and so is an empty list or map (DynamoDB can't store an
[empty set](crud/high-level.md#condition--key-expressions)). A JSON document is decoded whole, so the decoder can fill in what was left out,
but DynamoDB runs conditions and updates on the stored item, where the field would be missing.

`NameMapper.fromString` accepts `"identity"`, `"snake_case"`, `"camelCase"`, `"kebab-case"`,
`"PascalCase"`.

### Adding the first field to an enum

While no case of an enum has fields, each value is stored as its name, `"Cash"`. Once any case has one, all of them are stored
as `withDiscriminatorKind` says: by default, `Cash` becomes `{"Cash": {}}`. Items stored as a bare name still decode, and a field
added to that case takes its default, or is reported as missing if it has none. But:

- **Conditions compare the form written now:** `payment === Cash` misses an item still stored as `"Cash"`, until it's
  rewritten with `put` or `set`.
- **A service still on the older model can't read the new form,** so update every reader before anything writes it. The same goes
  for removing the last field: items stored as `{"Cash": {}}` no longer decode.

`withEnumValuesAsStrings(false)` from the start avoids the change of form, but don't combine it with `DiscriminatorKind.None`,
which would store every case without fields as `{}`.

## Per-type and per-field `@Modifier` annotations

Annotations override the deriver-wide setting for just the annotated type or field —
useful when most of your models should follow one convention but a specific type needs to
match an existing table's wire format:

```scala mdoc:compile-only
import zio.blocks.schema.{ Modifier, Schema }

@Modifier.discriminator("_type")   // this type only: Field-style, not the deriver's default
@Modifier.caseNaming("snake_case") // this type's case names only: snake_case
sealed trait Shape derives Schema
object Shape {
  case class Circle(radius: Int)                     extends Shape
  case class Rect(@Modifier.rename("w") width: Int, @Modifier.rename("h") height: Int) extends Shape
}
```

| Annotation | Applies to | Effect |
|---|---|---|
| `@Modifier.discriminator(name)` | sealed trait/`enum` | Overrides `withDiscriminatorKind` to `Field(name)` for this type only. |
| `@Modifier.caseNaming(strategy)` | sealed trait/`enum` | Overrides `withCaseNameMapper` for this type's case names only. |
| `@Modifier.fieldNaming(strategy)` | case class | Overrides `withFieldNameMapper` for this type's field names only. |
| `@Modifier.noExtraFields()` | case class | Overrides `withRejectExtraFields` to `true` for this type only. |
| `@Modifier.rename(name)` | field or case | Literal rename on encode/decode — the direct per-item equivalent of a naming-strategy mapper. |
| `@Modifier.alias(name)` | field or case | An additional name accepted on decode (alongside the primary name), without changing what's written on encode. High-Level updates and conditions treat it differently: see [Renamed fields](crud/high-level.md#renamed-fields). |
| `@Modifier.transient()` | field | Field is excluded from both encode and decode; always takes its default value on decode. |
| `@Modifier.encodeTransient()` | field | Field is excluded from encode only; still read (or defaulted) on decode. |

## Configuring the codec the High-Level API uses

`get`/`put`/`update`/... take a [`Table[A]`](crud/high-level.md). `Table[A](name)` derives its
codec with the default `DynamoDBCodecDeriver`; to configure it, derive the codec yourself and
pass it in. Deriver-wide settings go on `DynamoDBCodecDeriver`; per-field settings go on
zio-blocks' derivation builder, addressed by optic — the value-level equivalent of a
`@Modifier` annotation, for models you can't or don't want to annotate:

```scala mdoc:compile-only
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, NameMapper, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver

case class Order(customerId: String, orderId: String) derives Schema
object Order extends CompanionOptics[Order] {
  val customerId: Lens[Order, String] = $(_.customerId)
}

val orders = Table(
  "orders",
  Schema[Order]
    .deriving(DynamoDBCodecDeriver.withFieldNameMapper(NameMapper.SnakeCase))
    .modifier(Order.customerId, Modifier.rename("cust"))
    .derive
)
```

`Table` takes the codec by name, so `.derive` runs on the table's first use, once - the same as
`Table[Order]("orders")`. Build each `Table` once and reuse it.

`.instance(optic, codec)` swaps in a hand-written codec for one field the same way. Every
expression on the table (`.where`, `.filter`, key conditions, updates) resolves its attribute
paths and encodes its literals with this codec, so they always match the stored item: with an
upper-casing codec on `name`, `Person.name === "Ada"` sends `"ADA"`. The exceptions are
`beginsWith` and `contains`, whose argument is a fragment of the stored string, matched as
written - for that field, write `Person.name.beginsWith("AD")`. That
needs a codec derived by `DynamoDBCodecDeriver` at the top level: with a hand-written
top-level codec, `put` and unfiltered scans work, but anything with a path - key conditions
included - fails in the effect.

An encoder returns a plain `AttributeValue`, so a hand-written one can only fail by throwing; the High-Level API
catches that and fails the query in the effect with an `UnencodableValue` problem. The built-in `Float` and `Double`
codecs do the same for `NaN` and infinite values, which DynamoDB numbers can't hold.

DynamoDB has no empty sets, so a hand-written codec that writes a record should leave out a field whose set is empty, as
derived codecs do. A derived list, map, tuple or `Either` stores an empty set inside it as `NULL`, unless the set's own codec
is hand-written: then the write fails with an `UnencodableValue` problem.

A hand-written codec can pattern-match and build `AttributeValue`'s cases directly - see
`examples/highlevelapi/HandWrittenCodecs.scala`, which reads a field the app used to store
as a `Number` and now stores as a `String`.

## `Array[Byte]` fields are zero-copy

By default, an `Array[Byte]` field is encoded to `AttributeValue.Binary` and decoded back without
copying: the stored value shares the array with your model, in both directions. That keeps large
binary payloads (e.g. serialised protobuf) cheap, but means you shouldn't mutate the array after
encoding a model or after decoding one. Use a `Chunk[Byte]` field if you want immutable bytes.

The sharing applies whenever the bytes are stored as a `Binary`. Under
`withSchema1ByteSequenceCompatibility(ReadBothWriteOld)` (below) the field is written in 2.x's
per-byte `List` format, so encoding copies; decoding a `Binary` still shares, and decoding a
legacy `List` builds a new array.

## How sets and maps are stored

| Type | Stored as |
|---|---|
| `Set` of `String`, a number type, or a byte sequence such as `Chunk[Byte]` | `StringSet`, `NumberSet` or `BinarySet` |
| `Set` of any other type | `List` |
| `Map` with `String` keys | `Map` |
| `Map` with any other key type | `List` of `[key, value]` lists |

A wrapper type whose schema uses `transform` is an "other type", even over a `String`, so `Set[UserId]` is stored as a
`List` and `Map[UserId, Int]` as a list of pairs. 2.x stores them the same way. They read back as you'd expect, but
`addSet` and `deleteFromSet` need a native set: on a `Set` of wrapper classes they don't compile, and on one of Scala 3
opaque types or ZIO Prelude newtypes they compile, but the update fails with an `UnsupportedOperation` problem before
anything is sent. To get a native DynamoDB set, declare the field with `String`, number or byte-sequence elements; to get
a native map, use `String` keys.

## How an `Either` is stored

An `Either` is stored as `{"Left": value}` or `{"Right": value}`, as in 2.x. `withDiscriminatorKind` and the name mappers
don't apply to it. A path to the value, such as `$(_.outcome.when[Left[String, Int]].value)`, is `outcome.Left`, for use in
conditions and filters. To change which side is stored, or its value, `set` the whole `Either`: through that path, `set`,
`setIfNotExists`, `remove`, `add`, `addSet` and `deleteFromSet` fail before anything is sent, as they could leave the item with
both sides or neither.

## `Schema1Compat`: migrating from 2.x

These types encode differently by default in 3.x than they did in 2.x's `zio-schema`-based
codec (`Byte` and `Set[Byte]` share one knob):

| Type | 2.x wire format | 3.x default wire format | Knob |
|---|---|---|---|
| Byte-sequence collections (`Chunk[Byte]`, `Array[Byte]`) | `List` of one-byte `Binary` values | `Binary` (zero-copy for `Array[Byte]`) | `withSchema1ByteSequenceCompatibility` |
| `Set` of byte sequences | `List` of those `List`s | `BinarySet` | `withSchema1ByteSequenceCompatibility` |
| Tuples (arity ≥ 2) | Right-folded nested pairs — `List(List(List(a,b),c),d)` | Flat positional list — `List(a,b,c,d)` | `withSchema1TupleCompatibility` |
| `Year` | Zero-padded 4-digit `String` | `Number` | `withSchema1YearCompatibility` |
| `Instant` | ISO `String` with 0, 3, 6 or 9 fraction digits | ISO `String`, always 9 fraction digits | `withSchema1InstantCompatibility` ([check your keys](#instant-in-an-existing-table)) |
| Standalone `Byte` (not in a collection) | `Binary` of length 1 | `Number` | `withSchema1ByteCompatibility` |
| `Set[Byte]` | `List` of single-byte `Binary` | `NumberSet` | `withSchema1ByteCompatibility` |
| An `Option` field set to `None` by an update | `NULL` | Attribute removed, as `put` leaves it out | `withSchema1NoneCompatibility` (both forms are always read, so only `ReadBothWriteOld` changes anything) |
| A case without fields, in a sealed trait where another case has some (`DiscriminatorKind.Key`) | `{"CaseName": NULL}` | `{"CaseName": {}}` | `withSchema1EnumCompatibility` |
| A `Unit`, or a class without fields, as one side of an `Either` | `{"Left": NULL}` | `{"Left": {}}` (`NULL` is read in every mode) | `withSchema1EnumCompatibility` |
| A case without fields, with `DiscriminatorKind.None` | `"CaseName"` | `{}` (the name is read in every mode) | `withSchema1EnumCompatibility` |

Each row's knob takes a `Schema1Compat` value saying which format to write and which to read:

```scala
sealed abstract class Schema1Compat
object Schema1Compat {
  case object ReadNewWriteNew  extends Schema1Compat // write + read only the new format
  case object ReadBothWriteOld extends Schema1Compat // write old format; decode both
  case object ReadBothWriteNew extends Schema1Compat // write new format; decode both
}
```

The 2.x formats are supported for the whole 3.x line, so a table can stay on the old format for good:

1. **`ReadBothWriteOld`** — keep writing the 2.x format. Safe alongside services still on 2.x, and a
   permanent choice, since rewriting a table costs a read and a write per item.
2. **`ReadBothWriteNew`** — write the new format; old items still decode, and take the new form when they
   are next written.
3. **`ReadNewWriteNew`** (the default) — the new format only, for new tables or once every item has been
   rewritten; no fallback at decode time.

[Migrating from 2.x](../guides/migrating-from-2x.md) compares these options.

**Don't go past step 1 while an `Instant` is part of a table's key**, unless you also rewrite its items: from step 2,
existing items are no longer found by key. See [`Instant` in an existing table](#instant-in-an-existing-table).

These settings apply to the High-Level API only. Low-Level code writes the 2.x forms with an import of
`Schema1Formats`: see [Sharing a table with the High-Level API](crud/low-level.md#sharing-a-table-with-the-high-level-api).

### `Instant` in an existing table

An `Instant` is written as `2026-01-01T00:00:00.000000000Z`, so that DynamoDB orders it in time
(for years 0000 to 9999). 2.x wrote the same value
as `2026-01-01T00:00:00Z`. Every mode reads both, but DynamoDB compares the stored strings, so **a value written by 2.x
no longer equals the same `Instant` written by 3.x, and nothing fails to tell you**:

- for a partition or sort key, `get`, `update` and `deleteFrom` don't find the existing item, and `put` adds a second one;
- `===` and `in` don't match existing items, including in a `.where` that checks the last value read.

Use `withSchema1InstantCompatibility(ReadBothWriteOld)` for a table that already holds `Instant` values. Move to the new
format by rewriting its items, or stay on the old one:

- **A table key can't be changed in place.** Either stay on the old format, or write each item again under its new key and
  delete the original.
- **On the old format, a range can miss items in the same second as its bound.** For a whole-second bound `t`, use
  `>= t.plusNanos(1)` and `< t.plusNanos(1)`, which select everything from `t` on and everything before it.

To keep the old format for a key while the other fields use the new one, override that field:

```scala mdoc:compile-only
import java.time.Instant
import scala.util.Try
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.{ AttributeValue, Decoder, Encoder }
import zio.dynamodb.DynamoDBError.DecodingError
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Event(userId: String, createdAt: Instant, updatedAt: Instant) derives Schema
object Event extends CompanionOptics[Event] {
  val createdAt: Lens[Event, Instant] = $(_.createdAt)
}

val oldInstantCodec: DynamoDBCodec[Instant] = new DynamoDBCodec[Instant] {
  def encoder: Encoder[Instant] = i => AttributeValue.String(i.toString)
  def decoder: Decoder[Instant] = {
    case AttributeValue.String(s) => Try(Instant.parse(s)).toEither.left.map(e => DecodingError(e.getMessage))
    case other                    => Left(DecodingError(s"not an Instant: ${other.showType}"))
  }
}

val events = Table(
  "events",
  Schema[Event].deriving(DynamoDBCodecDeriver).instance(Event.createdAt, oldInstantCodec).derive
)
```

### Defaults without a knob

One more default changed without a compatibility knob:

- **`DiscriminatorKind.None`'s ambiguity handling differs from 2.x's `@noDiscriminator`.**
  2.x tries every candidate case's decoder and raises a hard error if more than one
  succeeds; 3.x tries each case in declaration order and returns the first success, with no
  ambiguity check. For models whose cases have field-name or field-type overlap (not just
  different field *counts*), this can silently resolve to the wrong case where 2.x would
  have refused to guess. Structurally distinct cases (different field names, or the same
  name at a different type) aren't affected — the "wrong" candidate's decoder fails on its
  own regardless of try order. The exception is a sealed-trait field in one case and a `String` field of the same name in
  another: the sealed trait also reads its case names as plain strings (see
  [above](#adding-the-first-field-to-an-enum)), so it can match first.
  A case whose fields can all be missing (each is optional, a collection or has a default) fits any Map, so declare it last.
  A case without fields reads only an empty Map, so if a case loses its last field, items stored with that field no longer
  decode.
