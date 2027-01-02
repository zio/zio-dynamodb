---
id: high-level
title: "CRUD — High-Level API"
---

The High-Level API is schema-derived: your own `case class`/`enum` models (with
`derives Schema`), `CompanionOptics`-generated `Lens`es instead of string field names, and
condition/key expressions checked against your model at compile time — a typo in a field
name, or comparing a field against the wrong type, is a compiler error, not a runtime
surprise. It compiles down to the exact same `DynamoDBQuery` ADT as the
[Low-Level API](low-level.md); nothing about using the High-Level API changes what goes over
the wire. Only `case class`/`enum`-shaped models are supported — see
[Limitations](../limitations.md) if your model doesn't fit that shape.

The examples below use the `dsl` import (see comment below), matching the
[landing page's examples](../../index.md#see-it-in-action).

```scala mdoc:silent
import zio.dynamodb._
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.ExecuteSyntax.*             // adds `.execute` to any DynamoDBQuery
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*        // get/put/update/... — same ops as DdbExprApi, one import

enum Status derives Schema {
  case Pending, Shipped
}

case class Order(customerId: String, orderId: String, total: Double, status: Status) derives Schema

object Order extends CompanionOptics[Order] {
  val customerId: Lens[Order, String] = $(_.customerId)
  val orderId: Lens[Order, String]    = $(_.orderId)
  val total: Lens[Order, Double]      = $(_.total)
  val status: Lens[Order, Status]     = $(_.status)
}

val orders = Table[Order]("orders")
```

The same models on Scala 2, without `enum`/`derives`:

```scala
import zio.dynamodb._
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.ExecuteSyntax._
import zio.dynamodb.blocks.schema.ddbexpr.dsl._

sealed trait Status
object Status {
  case object Pending extends Status
  case object Shipped extends Status
  implicit val schema: Schema[Status] = Schema.derived
}

case class Order(customerId: String, orderId: String, total: Double, status: Status)

object Order extends CompanionOptics[Order] {
  implicit val schema: Schema[Order]  = Schema.derived
  val customerId: Lens[Order, String] = $(_.customerId)
  val orderId: Lens[Order, String]    = $(_.orderId)
  val total: Lens[Order, Double]      = $(_.total)
  val status: Lens[Order, Status]     = $(_.status)
}

val orders = Table[Order]("orders")
```

Each operation takes a `Table[A]` rather than a table-name `String`: build one
`Table[Order]("orders")` and pass it to `get`/`put`/`query`/… . `Schema[Order]` is the only
implicit needed — a `derives Schema` clause on Scala 3, an implicit `Schema.derived` val on
Scala 2 — and the row codec is derived once and held on the value. Passing the `Table` is also
what lets the element type be inferred for `query`/`scan`, which name it nowhere else.

### Configuring the codec

Pass a configured codec to `Table(name, codec)` — deriver-wide settings on
`DynamoDBCodecDeriver`, per-field ones by optic on the derivation builder:

```scala mdoc:compile-only
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.blocks.schema.{ Modifier, NameMapper, Schema }

val ordersSnake: Table[Order] =
  Table(
    "orders",
    Schema[Order]
      .deriving(DynamoDBCodecDeriver.withFieldNameMapper(NameMapper.SnakeCase).withEnumValuesAsStrings(false))
      .modifier(Order.orderId, Modifier.rename("id"))
      .derive
  )
```

Expressions on the table resolve against this codec — see
[Codec Configuration](../codec.md#configuring-the-codec-the-high-level-api-uses).

The rest of this page assumes `Order`/`Status`/`orders` as defined above, matching the
`examples` module's [`OrdersCE`/`OrdersZio`](../examples.md).

## Operations at a glance

| Operation | Returns | Running it gives |
|---|---|---|
| `get(orders)(key)` | `DynamoDBQuery[Order, Option[Either[DecodingError, Order]]]` | `Option[Either[DecodingError, Order]]` |
| `put(orders, order)` | `TableWriteBuilder[Order, Unit, WriteOp.Put]` | `Unit`, or with `.returning` `Option[Either[DecodingError, Order]]` |
| `update(orders)(key)(action)` | `TableWriteBuilder[Order, Unit, WriteOp.Update]` | the same |
| `deleteFrom(orders)(key)` | `TableWriteBuilder[Order, Unit, WriteOp.Delete]` | the same |
| `query(orders, limit)` | `QueryBuilder[Order]` | `Page[Either[DecodingError, Order]]` |
| `scan(orders, limit)` | `ScanBuilder[Order]` | `Page[Either[DecodingError, Order]]` |
| `batchGet(orders)(values)(key)` | `DynamoDBQuery[Order, Batch.DecodedGetResult[K, Order]]` | `Batch.DecodedGetResult[K, Order]` |

`DecodingError` is `DynamoDBError.DecodingError`. Every builder is itself a `DynamoDBQuery`, so it runs and composes
directly. Request parameters such as `.startKey` or `.capacity` return the same builder, so `.filter`, `.whereKey` and
`.where` resolve against the table's codec in any order:

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.blocks.schema.ddbexpr.QueryBuilder
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def page(startKey: LastEvaluatedKey): QueryBuilder[Order] =
  query(orders, limit = 20)
    .startKey(startKey)
    .capacity(ReturnConsumedCapacity.Total)
    .whereKey(Order.customerId.partitionKey === "cust-42")
    .filter(Order.status === Status.Pending)
```

## Get

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Option[Either[DynamoDBError.DecodingError, Order]]] =
  get(orders)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === "ord-1").execute
```

`get` returns `Option[Either[DynamoDBError.DecodingError, Order]]`: `None` when there is
no item with that key, `Left` when the stored item doesn't decode as an `Order`.

## Put

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  put(orders, Order("cust-42", "ord-1", 129.99, Status.Pending)).execute
```

A value that can't be stored — a `NaN` or infinite number, or a codec that throws — fails the query in the effect
with an `UnencodableValue` problem, the same for `put`, conditions, updates and keys (see [Errors](index.md#errors)).

## Update

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  update(orders)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === "ord-1")(
    Order.status.set(Status.Shipped)
  ).execute
```

The compiler checks the field and the value being set together — `Order.status.set(129.99)`
wouldn't compile.

**Sealed traits**: to change which case is stored, `set` the whole field, as in `Order.payment.set(Card("1234"))`. `set`,
`setIfNotExists` and `remove` through a path that ends at a case, such as `$(_.payment.when[Card])`, fail before anything is
sent: on an item holding another case they could leave two cases or none, which can't be read. A path to a field inside a
case, such as `$(_.payment.when[Card].number)`, can be updated, and DynamoDB rejects the update if the item holds another
case. With a discriminator field (`DiscriminatorKind.Field`) a path to a case can be updated too, as it replaces the whole
value, but an update of a field inside a case isn't rejected: every case's fields share one map, so it's applied to
whichever case is stored. One side of an `Either` [works the same way](../codec.md#how-an-either-is-stored).

**Retries**: `.set`/`.remove`/`.deleteFromSet` are idempotent, but `.add`/`.increment`/
`.decrement`/`.appendList`/`.prependList` apply a delta — retrying one after an ambiguous-outcome
failure can double-apply it. `update` never retries automatically for this reason; see
[Retries](../retries.md#which-operations-zio-dynamodb-retries).

## Delete

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  deleteFrom(orders)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === "ord-1").execute
```

## Returned items

Running `put`, `update` or `deleteFrom` gives `Unit`. Add `.returning` to get back the item DynamoDB
returns, as `Option[Either[DynamoDBError.DecodingError, Order]]` (`None` when nothing was returned):

| `.returning(...)` | `put` | `update` | `deleteFrom` |
|---|---|---|---|
| `ReturnValues.AllOld` | ✅ | ✅ | ✅ |
| `ReturnValues.AllNew` | ❌ | ✅ | ❌ |
| `ReturnValues.UpdatedOld` / `UpdatedNew` | ❌ | ❌ ¹ | ❌ |
| `ReturnValues.None` | ❌ | ❌ | ❌ |

¹ They return only the updated attributes, which don't decode into `Order`; use the Low-Level API.

❌ doesn't compile. Pass the value itself (`ReturnValues.AllOld`), not a value typed `ReturnValues`.
See AWS's [`ReturnValues`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-ReturnValues).

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Option[Either[DynamoDBError.DecodingError, Order]]] =
  update(orders)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === "ord-1")(
    Order.status.set(Status.Shipped)
  ).returning(ReturnValues.AllNew).execute
```

## Conditional writes

`.where` makes `put`/`update`/`deleteFrom` conditional. A failed condition fails the effect with
`DynamoDBError.ConditionFailed`; every other failure (throttling, timeouts, …) is the AWS
SDK exception itself. Handle it with a narrow handler so other failures pass through untouched:
`catchSome` for ZIO, `recoverWith` for Cats Effect, `recover` for `Future`, a `catch` of `ConditionFailed` for the
[direct interpreter](../direct.md#errors). A handler covers every step chained before it, not just the write.

`ConditionFailed.item` holds the item as it was: conditional writes send
AWS's `ReturnValuesOnConditionCheckFailure=ALL_OLD` **by default** (no read capacity is consumed; only the
failure response is larger). Turn it off with `.withoutItemOnConditionFailure` after `.where`:

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  update(orders)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === "ord-1")(
    Order.status.set(Status.Shipped)
  )
    .where(Order.status === Status.Pending)                    // existing item returned on failure by default
    .execute
    .catchSome { case DynamoDBError.ConditionFailed(_, existing) => zio.ZIO.debug(existing) }
```

A request parameter set on an operation it doesn't affect — `.consistency` on a `put`, `.segment` on a
`get` — fails the query with a `DynamoDBError.QueryBuilderError` holding an `UnsupportedRequestParameter` problem
when it runs, naming the method and where it applies.

## Query

`query`/`scan` return the same `Page[A]` type as their Low-Level counterparts, just
parameterized by your model instead of `Item` — see
[Low-Level: Query](low-level.md#query) for the field-by-field breakdown of `Page`.

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Page[Either[DynamoDBError.DecodingError, Order]]] =
  query(orders, limit = 20)
    .whereKey(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey > "ord-0")
    .filter(Order.total > 50.0)
    .execute
```

Each item in the returned page decodes independently, so `query`/`scan` return a page of
`Either[DynamoDBError.DecodingError, Order]` rather than failing the whole page if one item's
decode fails.

### Reading every page

A `query` or `scan` returns one page at a time. To read them all, pass each page's
`lastEvaluatedKey` to `.startKey(...)` on the next call, until it's `None`. Tables can be large,
so read the pages as a stream rather than collecting them into one list — a page is fetched only
when the stream needs it:

```scala mdoc:compile-only
import zio.Task
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*
import zio.stream.ZStream

def allOrders(customerId: String)(implicit
  interp: Interpreter[Task]
): ZStream[Any, Throwable, Either[DynamoDBError.DecodingError, Order]] =
  ZStream
    .paginateZIO(Option.empty[PrimaryKey]) { startKey =>
      query(orders, limit = 100)
        .whereKey(Order.customerId.partitionKey === customerId)
        .startKey(startKey)
        .execute
        .map(page => (page.items, page.lastEvaluatedKey.map(Option(_))))
    }
    .mapConcat(identity)
```

`paginateZIO`'s state is the start key; returning `Some(next)` fetches another page, `None` ends
the stream. The same shape works for `scan` and for the Low-Level API.
`examples/.../highlevelapi/Pagination.scala` has this and the fs2 equivalent for Cats Effect
(`Stream.unfoldLoopEval`).

## Scan

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Page[Either[DynamoDBError.DecodingError, Order]]] =
  scan(orders, limit = 20).filter(Order.status === Status.Pending).execute
```

## Condition & key expressions

`Order.customerId.partitionKey === "cust-42"`, `Order.orderId.sortKey > "ord-0"`,
`Order.total > 50.0` — every comparison above is a plain Scala expression over the `Lens`es
`CompanionOptics` generated, not a hand-written expression string. This is the
`blocks-schema-ddbexpr` module's `DdbExpr`/`DdbKeyExpr` machinery: `===`/`>`/`<`/`>=`/`<=` work
directly on any `Lens` from a `CompanionOptics` object, including against `enum`/sealed-trait
fields (`Order.status === Status.Pending` above) — the interpreter derives the field's
`DynamoDBCodec` from the embedded `Schema` at evaluation time, so encoding rules like
`enumValuesAsStrings` are respected automatically, the same as `put`/`get` use.

A key value's type is checked at compile time against its field. DynamoDB keys must also be stored as a string, number
or binary, and that's checked on the value you pass: a key stored as anything else - a map, list, boolean, or an
`Option` that's `None` - fails with an `UnsupportedOperation` problem naming the field, before anything is sent. Dates,
UUIDs and enums whose cases are all objects are stored as strings and are fine as keys; a case with fields is stored
as a map.

An `Option` field that's `None` is left out of the item, by `put` and by `set(None)` alike, so an item is no larger than
it needs to be and a sparse index works as you'd expect. The exception is a field whose default isn't `None`, which
would read a missing attribute as that default: it stores `NULL`. Items can still hold `NULL` for a `None`: written by
2.x, by `withSchema1NoneCompatibility(ReadBothWriteOld)`, or by `withTransientNone(false)`. A comparison with `None`
matches both forms: `=== None` (and an `in` that lists `None`) matches a missing attribute or `NULL`, and `!= None`
matches an attribute that's present and not `NULL`. For an `Option` field with no default (or a default of `None`),
`=== None` also holds when there's no item at all, like `attributeNotExists`: to require the item, add a check on its
key, such as `Order.customerId.attributeExists`. A list element or map value that is itself an `Option` is always
stored as `NULL` when it's `None`.

DynamoDB can't store an empty set, so a `Set` field that's empty is left out of the item and reads back as empty.
`set(Set.empty)` removes the attribute, `=== Set.empty` (and an `in` that lists one) matches a missing attribute, and
`!= Set.empty` matches one that's present. `size === 0` never matches, since a missing attribute has no size. An
`Option` field holding `Some(Set.empty)` is left out too, so it reads back as `None`.

Inside a list, map, tuple or `Either`, where leaving it out would lose the element, an empty set is stored as `NULL`, and
reads back as empty: `List(Set("a"), Set.empty)` is stored as `[{"a"}, NULL]`. Conditions, `set` and `appendList` use the
same form. To add to such a set, `set` the whole element, as DynamoDB rejects `addSet` on a `NULL`. And when
`deleteFromSet` removes the last value of a set there, DynamoDB drops the element itself, so later ones in a list move up.
Copying such a set to a field (`tags.set(sets.at(0))`) fails before it's sent, as the field couldn't be read if it held
`NULL`. So does copying the value inside an optional list element or map value, of any type, to anything but another
`Option` (`count.set(maybes.at(0).when[Some[Int]].value)`), as it's `NULL` for `None`.

An empty set fails with an `UnencodableValue` problem, in a `put` as well as in conditions and updates, where what's read
back would differ:

- **in an `Option` inside a list, map, tuple or `Either`**, such as `List[Option[Set[A]]]`, where `NULL` is `None`;
- **in a field whose missing attribute doesn't read as empty**: one with a non-empty default, or, unless its default is
  empty, one of a wrapper type over a `Set` or any under `withRequiredCollectionFields(true)`.

`addSet` and `deleteFromSet` don't accept an empty set, and nor does `setIfNotExists` for a field.

To tell an empty set from `None`, put the set in a record of its own, such as `case class Tags(values: Set[String])`:
an `Option[Tags]` stores `Some(Tags(Set.empty))` as `{}`, in a field, a list or a map. An `Option[List[A]]` works too,
storing `Some(Nil)` as `[]`, but has no `addSet`. Changing the type of a field that's in use changes its
stored form, so rewrite existing items.

`=== None` and `=== Set.empty` also hold when what contains the field is missing: the item itself, a record that's
`None`, or a sum type holding another case.

The other condition operators, for `.where` and `.filter`:

| Operator | Applies to | Example |
|---|---|---|
| `in(a, b, ...)` | any field; at most 100 values | `Order.status.in(Status.Pending, Status.Shipped)` |
| `inSet(values)` | any field; 1 to 100 values | `Order.customerId.inSet(Set("cust-1", "cust-2"))` |
| `between(lo, hi)` | number, string or binary fields, and the date / time types listed under [Ordering and field types](#ordering-and-field-types) | `Order.total.between(10.0, 100.0)` |
| `beginsWith(prefix)` / `contains(s)` | string fields | `Order.orderId.beginsWith("ord-2026")` |
| `containsElement(e)` | set fields | for a `tags: Set[String]` field, `tags.containsElement("urgent")` |
| `attributeExists` / `attributeNotExists` | any field | `Order.orderId.attributeNotExists` |
| `size` compared with `===` `!=` `<` `<=` `>` `>=` or `between` | string, binary, list, map and set fields | `Order.orderId.size <= 20` |
| `&&` / `\|\|` / `!` | conditions | `Order.total > 50.0 && !(Order.status === Status.Shipped)` |

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Page[Either[DynamoDBError.DecodingError, Order]]] =
  scan(orders, limit = 20)
    .filter(
      Order.status.in(Status.Pending, Status.Shipped) && Order.total.between(10.0, 100.0) && Order.orderId.size <= 20
    )
    .execute
```

### Fields missing from the stored item

A field with a default value reads as that default when its attribute is missing, for example in an item written before
the field was added. Conditions and updates run in DynamoDB on the stored item, which doesn't have the default: for a
`score: Int = 0` that's missing, `score === 0` and `score < 10` don't match, `score != 0` does, and `increment` fails.
Where items may be missing the field, say so in the condition:

```scala mdoc:compile-only
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Player(id: String, score: Int = 0) derives Schema
object Player extends CompanionOptics[Player] {
  val id: Lens[Player, String] = $(_.id)
  val score: Lens[Player, Int] = $(_.score)
}

val lowScore         = Player.score.attributeNotExists || Player.score < 10
val existingLowScore = Player.id.attributeExists && lowScore // for a write's `.where`
val addPoint         = Player.score.add(1)                   // a missing number counts as 0
```

- **In a write's `.where`, check the key too,** as `existingLowScore` does. `attributeNotExists` also holds when there's no
  item at all, so an `update` with `lowScore` alone would create one.
- **`add` counts a missing number as 0, not as the field's default,** so it's only right for a default of 0. For
  `credits: Int = 100`, run an update with `setIfNotExists(100)` first, then a separate one with `increment(1)`.

`put` writes every field that equals its default, so only items written without the field are affected.

A list or map field with no default works the same way: a missing one reads as empty, but `lines === Nil` doesn't match it,
and `appendList` fails. `put` writes an empty list or map.

### Renamed fields

`@Modifier.alias("points") score: Int` still reads items stored under the old name `points`. Updates and conditions run in
DynamoDB on one attribute name, so on an item not yet rewritten:

- **`set` and `remove` work,** and remove the old name too, so `set` moves the field to its new name. With
  `DiscriminatorKind.Field`, the cases of a sealed trait share one map, so don't use another case's field name as an alias:
  updating the aliased field on an item holding that other case would remove its field.
- **`setIfNotExists`, `add`, `addSet` and `deleteFromSet` fail before anything is sent,** for as long as the field has an
  alias. They'd ignore the value under the old name.
- **`increment`, `appendList`, `prependList`, updates inside the field** (a list element, or a field of a renamed record)
  **and copying from it** (`total.set(score)`) use the new name only, so DynamoDB rejects them and the item is unchanged.
- **Conditions and filters use the new name only:** `score === 5` misses the item, and `attributeNotExists` and `=== None`
  match it even when the old name holds a value.

So after renaming a field, rewrite the old items with `put` or `set`, then remove the alias.

### Ordering and field types

`>`, `>=`, `<`, `<=` and `between` compare the attribute as stored: a number numerically, a string or binary byte by
byte. So they order a field correctly only if its stored form sorts the same way as its values:

| Field type | Stored as | Ordered correctly |
|---|---|---|
| numbers, `String`, byte sequences | `Number` / `String` / `Binary` | yes |
| `Instant`, `LocalDate`, `LocalDateTime`, `LocalTime`, `YearMonth`, `MonthDay` | ISO string | yes, for years 0000 to 9999 |
| `Year` | `Number` (a zero-padded string under `withSchema1YearCompatibility(ReadBothWriteOld)`) | yes (in that mode, for years 0000 to 9999) |
| `OffsetDateTime`, `OffsetTime`, `ZonedDateTime`, `Duration`, `Period` | ISO string | **no** |

A year above 9999 is stored with a leading `+`, which sorts before every other date. So don't use `Instant.MAX` or
`LocalDate.MAX` as an open-ended bound or a "never" value; use a date in the year 9999.

For the last row the stored strings don't sort in time order: offsets aren't normalised, and `PT10S` sorts before `PT2S`.
In a filter or condition, `between` doesn't compile on these types. `>` / `>=` / `<` / `<=` do, and so does every
sort key range in `whereKey`, including `between`, but they can return the wrong items. To select by range on such a
field or sort key, store it as a type that orders correctly: an `Instant` for a date-time, a `Long` for a duration.

`Instant` values written by 2.x, or under `withSchema1InstantCompatibility(ReadBothWriteOld)`, can be out of order within a
second; see [`Instant` in an existing table](../codec.md#instant-in-an-existing-table).

Under `withSchema1ByteCompatibility(ReadBothWriteOld)` a standalone `Byte` is stored as a 1-byte `Binary`, which
DynamoDB orders as unsigned bytes, so ordering comparisons on it (including inside a wrapper type or an `Option`, and
sort key ranges in `whereKey`) fail in the effect before a request is sent; `===` / `!=` still work.

## Time to live

A [time to live](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/time-to-live-ttl-before-you-start.html)
attribute is an ordinary model field. DynamoDB expects a Number of epoch seconds and ignores any
other format, and an `Instant` field is written as a string, so wrap it in a type stored as a `Long`:

```scala mdoc:compile-only
import java.time.Instant
import java.time.temporal.ChronoUnit
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.DdbUpdateExpr
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

final case class EpochSeconds(value: Instant)
object EpochSeconds {
  private def read(seconds: Long): EpochSeconds = EpochSeconds(Instant.ofEpochSecond(seconds))
  private def write(ttl: EpochSeconds): Long    = ttl.value.getEpochSecond

  implicit val schema: Schema[EpochSeconds] = Schema[Long].transform[EpochSeconds](read, write)
}

final case class Session(id: String, updatedAt: Instant, ttl: EpochSeconds) derives Schema
object Session extends CompanionOptics[Session] {
  val updatedAt: Lens[Session, Instant] = $(_.updatedAt)
  val ttl: Lens[Session, EpochSeconds]  = $(_.ttl)

  def expiry(at: Instant): EpochSeconds           = EpochSeconds(at.plus(90, ChronoUnit.DAYS))
  def create(id: String, now: Instant): Session   = Session(id, now, expiry(now))
  def touch(now: Instant): DdbUpdateExpr[Session] = updatedAt.set(now) + ttl.set(expiry(now))
}
```

Calculate the expiry in one place. `put` writes the whole item, but `update` only writes the
attributes it names, so an update that changes `updatedAt` must set `ttl` too, as `touch` does.
A `ttl` attribute is fine even though `TTL` is a DynamoDB reserved word. Items written before the
field was added need it to be an `Option` or have a default value to decode.

The library doesn't enable time to live on a table: call `UpdateTimeToLive` through the AWS SDK or
your infrastructure tooling, naming the attribute.

## Transactions

`transactWriteItems` accepts High-Level `put`/`update`/`deleteFrom`/`conditionCheck` values
directly, mixed freely with Low-Level constructors and across different tables/models in one
call. `transactGetItems` stays Low-Level only. See [Transactions](transactions.md) for the
full API and examples.
