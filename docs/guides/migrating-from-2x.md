---
id: migrating-from-2x
title: "Migrating from 2.x"
---

This guide moves an application from ZIO DynamoDB 2.x to 3.x. "2.x" means the releases for ZIO 2, published from the
`series/2.x` branch: `0.2.0-RC1` to `0.2.13`, then `1.0.0-RC1` to `1.0.0-RC27` (the `0.1.x` releases were for ZIO 1).
The tables describe the latest, `1.0.0-RC27`; earlier releases differ in places, such as their error types.

Migrating means changing your code. Your data doesn't have to change: 3.x can keep reading and writing items in the form
2.x stored them, for as long as you like. So decide first what to do about the stored data, then port the code section
by section.

## 1. Your options for the stored data

A few types are stored differently by default in 3.x (see [section 3](#3-stored-format-changes)). New tables need none of
this: by default 3.x reads and writes only its own formats. For a table 2.x wrote, you have three options:

| Option | What you set | AWS cost | When to choose it |
|---|---|---|---|
| **A. Keep the 2.x format** | High-Level: `ReadBothWriteOld` for each `Schema1Compat` setting that applies. Low-Level: `import zio.dynamodb.Schema1Formats._` | None | Recommended for tables 2.x wrote. Rolling deploys and services still on 2.x keep working, since both versions write the same form. You can stay here for good |
| **B. Write the new format from now on** | `ReadBothWriteNew` for each `Schema1Compat` setting that applies, once no service on 2.x writes to the table. Keep `withSchema1EnumCompatibility` at `ReadBothWriteOld` with `DiscriminatorKind.None` (see [section 3](#3-stored-format-changes)) | None up front | Use with caution as the table will hold both formats, which may affect key, condition and filter results (see below) |
| **C. Rewrite the data** | Rewrite every affected item, then drop the settings: `ReadNewWriteNew` is the library's default | A read and a write for every item, plus throttling risk on provisioned tables | Only to drop the compatibility settings |

The 2.x formats are supported for the whole 3.x line, so option A is a permanent choice, not a stage of a migration.

Option B writes every item in the new format from then on: a `put` writes the whole item, an `update` the fields it
sets. Items that aren't written again keep the 2.x format, so the table ends up holding both, and keys, conditions and
filters on a field whose format changed can give unexpected results without any error: a key or a `===` matches only
the items in one format, and a `put` can add a second item instead of replacing the old one. An `Instant` sort key is
the common case: see [`Instant` in an existing table](../reference/codec.md#instant-in-an-existing-table).

### Whichever option you choose, test against your data

Before you deploy, run an integration test against copies of your real items:

1. List the tables 2.x's High-Level API wrote, and any Low-Level code that wrote `Byte`, `Set[Byte]` or `Instant`.
2. Copy some real items from each table (a `scan` with a `limit`) into [DynamoDB Local](#13-testing).
3. Run the reads, keys, conditions and filters your code uses against them with your 3.x settings, and check the
   results, not only that the items decode: the changes that give wrong results without an error show up only there.
4. Write items with your 3.x settings and read them back, so you know which format each option leaves in the table.

## 2. Before you start

**Scala and JDK.** 3.x supports Scala 2.13, and Scala 3.9 or later: it's built with Scala 3.9, which a Scala 3.3
compiler can't read, so a Scala 3 build on 3.3 must move to 3.9 first. CI tests on JDK 17, 21 and 25; the
[direct interpreter](../reference/direct.md) needs JDK 21 or later.

**Modules.** 2.x was one ZIO-based module, with Cats Effect and `Future` support wrapping it. 3.x is split up, and each
effect gets its own interpreter, so only the effect library you use comes onto the classpath:

| 2.x artifact | 3.x artifacts |
|---|---|
| `zio-dynamodb` | `zio-dynamodb-zio` (brings `zio-dynamodb-core` and `zio-dynamodb-aws`, the Low-Level API), plus `zio-dynamodb-blocks-schema-ddbexpr` for the High-Level API |
| `zio-dynamodb-ce` | `zio-dynamodb-ce`, which no longer depends on ZIO |
| `zio-dynamodb-future` | `zio-dynamodb-future`, which no longer depends on ZIO |
| — | `zio-dynamodb-direct`: plain values, no effect type ([Direct style](../reference/direct.md)) |
| `zio-dynamodb-json` | No equivalent |

**What stays the same.** A `DynamoDBQuery` is still a description that runs when you execute it. `Item`, `PrimaryKey`,
`AttributeValue` and `$("path")` work as before, and the High-Level API still derives codecs from a schema.

## 3. Stored-format changes

These changes can give wrong results without any error: a key or a `===` condition stops matching items 2.x wrote,
or an item decodes as the wrong case. Check them first:

| Type | 2.x stored | 3.x stores by default | Keep the 2.x form with |
|---|---|---|---|
| `Instant` | ISO string with 0, 3, 6 or 9 fraction digits | ISO string, always 9 fraction digits, so it sorts in time order | High-Level: `withSchema1InstantCompatibility`, or one field ([`Instant` in an existing table](../reference/codec.md#instant-in-an-existing-table)). Low-Level: `Schema1Formats` |
| `Byte` | `Binary` of one byte | `Number` | High-Level: `withSchema1ByteCompatibility`. Low-Level: `Schema1Formats` |
| An `Option` field set to `None` by an update | `NULL` | The attribute is removed, as `put` leaves it out | `withSchema1NoneCompatibility` |
| `Set[Byte]` | High-Level: `List` of one-byte `Binary` values. Low-Level: one `Binary` of the set's bytes | `NumberSet` | High-Level: `withSchema1ByteCompatibility`. Low-Level: `Schema1Formats` |
| Sealed trait with no discriminator (`@noDiscriminator`) | Fails to decode when more than one case matches | With `DiscriminatorKind.None`, takes the first case that decodes; the default is `Key` | Set `withDiscriminatorKind(DiscriminatorKind.None)` and check that no two cases can decode the same item ([Defaults without a knob](../reference/codec.md#defaults-without-a-knob)) |

These fail with a `DecodingError` when an item 2.x wrote is read, so your tests find them:

| Type | 2.x stored | 3.x stores by default | Keep the 2.x form with |
|---|---|---|---|
| Byte sequences (`Chunk[Byte]`, `Array[Byte]`), and a `Set` of them | `List` of one-byte `Binary` values, and a `List` of those | `Binary`, and a `BinarySet` | `withSchema1ByteSequenceCompatibility` |
| Tuples | Nested pairs | One flat list | `withSchema1TupleCompatibility` |
| `Year` | Zero-padded 4-digit string | `Number` | `withSchema1YearCompatibility` |
| A case without fields, in a sealed trait where another case has some, no annotation | `{"CaseName": NULL}` | `{"CaseName": {}}` | `withSchema1EnumCompatibility` |

With `@noDiscriminator`, 2.x stored such a case as `"CaseName"`. `DiscriminatorKind.None` reads that, but writes `{}`, which
2.x can't read, so set `withSchema1EnumCompatibility(ReadBothWriteOld)` there too, and stay on it. `{}` also fits any other
case with no fields, or whose fields can all be left out, and reads back as whichever is declared first.

A sealed trait where no case has fields is stored as the bare name, `"CaseName"`, by both versions. Leave
`withEnumValuesAsStrings` at its default for 2.x data: with `false`, those names can't be read unless
`withSchema1EnumCompatibility` is set too.

**Sealed traits nested in another sealed trait, written by 2.x on Scala 3, can't be read yet.** With no annotation, 2.x built
with Scala 3 stored the nested trait's name as well, `{"Crypto": {"Coin": {...}}}`, where 3.x expects `{"Coin": {...}}` and
fails with `unknown case 'Crypto'`. 2.x built with Scala 2.13 stored the form 3.x expects.

**A field whose class has no fields can't be read yet, and a `Unit` field can't be matched.** 2.x stored both as `NULL`,
where 3.x stores an empty Map. As one side of an `Either`, both are read without a setting, and
`withSchema1EnumCompatibility(ReadBothWriteOld)` writes `NULL`, so that they match. If the class has gained fields since,
reading its old `NULL` needs that setting too (either `ReadBoth` mode): the new fields take their defaults.

**A sealed trait annotated with `@simpleEnum` but not `@simpleEnum(true)`** was stored by 2.x as `{"discriminator": "CaseName"}`.
`withDiscriminatorKind(DiscriminatorKind.Field("discriminator")).withEnumValuesAsStrings(false)` reads, writes and matches
that form, with `withSchema1EnumCompatibility` left at its default. If your other types need different settings, derive that
trait's codec on its own and use it as the instance for the type, as shown in section 4.

[`Schema1Compat`](../reference/codec.md#schema1compat-migrating-from-2x) has the details of each setting. Coming from
Scanamo instead: it stores an `Instant` as an epoch-millisecond `Number`, which the default codec doesn't read, so give
that field its own codec.

## 4. Schemas: zio-schema to ZIO Blocks

The High-Level API is built on [ZIO Blocks Schema](https://zio.dev/zio-blocks) instead of zio-schema.

| 2.x | 3.x |
|---|---|
| `implicit val schema: Schema.CaseClass3[...] = DeriveSchema.gen[Person]` | Scala 3: `case class Person(...) derives Schema`. Scala 2.13: `implicit val schema: Schema[Person] = Schema.derived` |
| `val (id, name, year) = ProjectionExpression.accessors[Person]` | `object Person extends CompanionOptics[Person] { val id: Lens[Person, String] = $(_.id); ... }`, one named field at a time |
| `@fieldName("x")` | `@Modifier.rename("x")` |
| `@caseName("x")` | `@Modifier.rename("x")` on the case |
| `@discriminatorName("x")` | `@Modifier.discriminator("x")` on the type, or `withDiscriminatorKind(DiscriminatorKind.Field("x"))` for every type |
| `@noDiscriminator` | `withDiscriminatorKind(DiscriminatorKind.None)` for every type, or an instance for one type, shown below (see the first-match note in section 3) |
| `@simpleEnum(true)` | The default |

Settings that apply to every type now live on `DynamoDBCodecDeriver`, and you pass the derived codec to the table:

```scala mdoc:compile-only
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Person(id: String, name: String, year: Int) derives Schema
object Person extends CompanionOptics[Person] {
  val id: Lens[Person, String] = $(_.id)
}

val people: Table[Person] =
  Table(
    "people",
    Schema[Person]
      .deriving(DynamoDBCodecDeriver.withSchema1InstantCompatibility(Schema1Compat.ReadBothWriteOld))
      .derive
  )
```

`DiscriminatorKind.None` applies to every sealed trait the codec covers. If only some of your traits had
`@noDiscriminator`, derive a codec for each of those with `None` and register it by type:

```scala mdoc:compile-only
import zio.blocks.schema.Schema
import zio.blocks.schema.json.DiscriminatorKind
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }

sealed trait Address derives Schema // had @noDiscriminator
case class UkAddress(postcode: String) extends Address
case class UsAddress(zip: String)      extends Address

sealed trait Payment derives Schema // stored as {"Card": {...}}
case class Card(number: String)     extends Payment
case class Invoice(company: String) extends Payment

case class Order(id: String, address: Address, payment: Payment) derives Schema

val addressCodec: DynamoDBCodec[Address] =
  Schema[Address].deriving(DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)).derive

val orderCodec: DynamoDBCodec[Order] =
  Schema[Order]
    .deriving(DynamoDBCodecDeriver)
    .instance(Schema[Address].reflect.typeId, addressCodec)
    .derive
```

`None` also applies to any sealed trait nested inside `Address`. If one of those had a discriminator in 2.x, register an
instance for it when you derive `addressCodec`.

New in 3.x, with no 2.x equivalent: field and case name mappers (`snake_case` and others), `@Modifier.alias`, rejecting
unknown fields, and default values. See [Codec Configuration](../reference/codec.md).

## 5. Running queries: `DynamoDBExecutor` to interpreters

2.x ran queries through the `DynamoDBExecutor` ZIO service, built on a [ZIO AWS](https://zio.dev/zio-aws) client.
3.x runs them with an interpreter you build from the AWS SDK's own client, and `.execute` returns that interpreter's
effect:

| 2.x | 3.x |
|---|---|
| `query.execute: ZIO[DynamoDBExecutor, DynamoDBError, A]` | `query.execute: F[A]`, with an implicit `Interpreter[F]` in scope and `import zio.dynamodb.ExecuteSyntax._` |
| `DynamoDBExecutor.live` with `NettyHttpClient`, `AwsConfig` and `DynamoDb.live` layers | `ZioInterpreter.fromAsyncClient(client)` |
| `zio-dynamodb-ce` over the ZIO executor | `CEInterpreter.fromAsyncClient[F](client)` |
| `zio-dynamodb-future` over the ZIO executor | `FutureInterpreter.fromAsyncClient(client)` |
| — | `DirectInterpreter.fromClient(client)`, on the blocking `DynamoDbClient` |
| Region, credentials and endpoint through ZIO AWS's `AwsConfig` / `DynamoDb.customized` | The same settings on the SDK's `DynamoDbAsyncClient.builder()` |

The error channel is now `Throwable` rather than `DynamoDBError`: see [section 8](#8-errors). The
[landing page](../index.md#see-it-in-action) has a complete program for ZIO and for Cats Effect.

## 6. Low-Level API

Most Low-Level code ports unchanged: `Item(...)`, `PrimaryKey(...)`, `getItem`, `putItem`, `updateItem`, `deleteItem`,
`$("path")` and its operators.

| 2.x | 3.x |
|---|---|
| `item.get[A](field)`: `Either[ItemError, A]` | `item.get[A](field)`: `Either[DecodingError, A]` |
| `item.getOptional[A](field)` | `item.find[A](field)`: `Either[DecodingError, Option[A]]`, or `item.getOrElse(field, default)` |
| `getItem` / `getOptionalItem` / `getIterableItem` with a function | `get` / `find` with a function, or `FromAttributeValue.fromItem` |
| Reading a set as `Iterable[A]` | Read it as `Set[A]` |
| An empty set inside a list or map was dropped without an error, losing the element or entry | The write fails with an `UnencodableValue` problem. An attribute holding an empty set is still left out of the item |
| `NaN` or an infinite `Double` / `Float` threw `NumberFormatException` | Throws `IllegalArgumentException` where the value is built |
| Types with a zio-schema `Schema`, such as `UUID`, `LocalDate` or a case class, could be passed directly | They don't compile: pass the stored form yourself, for example `uuid.toString` |

Only `Byte`, `Set[Byte]` and `Instant` are stored differently by default: see section 3, and
[Sharing a table with the High-Level API](../reference/crud/low-level.md#sharing-a-table-with-the-high-level-api) for
`Schema1Formats`. The [Low-Level API](../reference/crud/low-level.md) page has the rest.

## 7. High-Level API

Operations take a `Table[A]` value, which holds the table name and the codec, instead of a table name and a type
parameter. Fields are ZIO Blocks optics from `CompanionOptics`.

| 2.x | 3.x |
|---|---|
| `get[Person]("people")(Person.id.partitionKey === "1")` | `get(people)(Person.id.partitionKey === "1")` |
| `put("people", person)` | `put(people, person)` |
| `update("people")(key)(Person.name.set("x"))` | `update(people)(key)(Person.name.set("x"))` |
| `deleteFrom("people")(key)` | `deleteFrom(people)(key)` |
| `querySome[Person]("people", limit = 5).whereKey(...)` | `query(people, limit = 5).whereKey(...)`, returning a `Page` |
| `scanSome[Person]("people", limit = 5)` | `scan(people, limit = 5)` |
| `queryAll` / `scanAll` (a `ZStream`) | Read the pages yourself: [section 11](#11-paging-and-streams) |
| `.where(...)`, `.filter(...)`, `.whereKey(...)` | The same names |

Results changed too:

- `get` returns `Option[Either[DecodingError, A]]`: `None` when there's no item, and an item that doesn't decode is a
  value rather than a failure. `query` and `scan` return each item as an `Either` in the same way.
- `put`, `update` and `deleteFrom` return `Unit`. Add `.returning(...)` to get the old or new item.

`None` changed too. In 2.x, `set(None)` wrote `NULL` while `put` left a `None` field out, and `=== None` matched only
`NULL`, so it missed most `None`s. In 3.x, `set(None)` removes the attribute (section 3 has the setting that keeps
2.x's `NULL`), and `=== None` matches a missing attribute or `NULL`, while `!= None` matches only a field that's present
and not `NULL`. Code that worked around this with `attributeNotExists` still works.

Empty sets changed as well, because DynamoDB can't store one. 2.x dropped an empty set inside a list or map without an
error, losing the element or entry; 3.x stores it as `NULL` and reads it back as empty. 2.x can't read an item holding
that `NULL`, so while 2.x services share the table, look for models such as `List[Set[A]]` and `Map[String, Set[A]]`, and
leave the empty sets out before writing. (The Low-Level API fails the write instead.) An empty `Set` field is still left
out of the item and reads back as empty, unless its default isn't empty. 2.x ignored that default and read a missing set
as empty; 3.x reads it as the default, so items 2.x wrote with an empty set there read back differently, and a `put` of
an empty set in such a field fails. Give the field an empty default, or use `withRequireDefaultValueFields(true)`, which
ignores defaults for the whole codec.

The [High-Level API](../reference/crud/high-level.md) page covers every operation and expression.

## 8. Errors

A failed query fails the effect with a `DynamoDBError` for the cases you're expected to handle, and with the AWS SDK's
own exception for everything else, such as throttling or a timeout:

| 2.x | 3.x |
|---|---|
| `DynamoDBError.AWSError(_: ConditionalCheckFailedException)` | `DynamoDBError.ConditionFailed` |
| `DynamoDBError.AWSError(cause)`, for any other AWS failure | `cause` itself: the SDK exception, not wrapped |
| A transaction cancelled by DynamoDB, as an `AWSError` | `DynamoDBError.TransactionCancelled(reasons)`, with a `CancellationCode` per item |
| `ItemError.ValueNotFound` from a High-Level `get` | `None` |
| `ItemError.DecodingError` | `DynamoDBError.DecodingError`, returned as a value by High-Level reads |
| `BatchError.GetError` / `WriteError` (unprocessed items after retries) | A value: the batch result's `Incomplete` outcome ([section 9](#9-batching-and-parallel-queries)) |
| `TransactionError.EmptyTransaction` / `MixedTransactionTypes` / `InvalidTransactionActions` | `QueryBuilderError` with an `InvalidTransaction` problem |
| `UnknownNonFatalError(cause)` | `cause` itself |

A query built wrongly still builds, and fails when it runs with one `QueryBuilderError` listing every problem in it. See
[Errors](../reference/crud/index.md#errors).

Some 2.x error handling still compiles but never runs:

| 2.x code | Why it no longer works | Instead |
|---|---|---|
| `case _: ConditionalCheckFailedException =>` | A failed condition is now `ConditionFailed`, so this case never matches | `case _: DynamoDBError.ConditionFailed =>` |
| Comparing a cancellation reason's code to a string | It's a `CancellationCode`, so the comparison is always false (Scala 2.13 only warns) | Match on `CancellationCode` values |
| `result == Right(a)` after a result type changed | Compares unrelated types and is always false (Scala 2.13 doesn't warn) | Compare with the new type, for example `result.contains(Right(a))` |

Turn warnings into errors (`-Werror`) while porting, so the cases the compiler does notice stop the build.

## 9. Batching and parallel queries

2.x batched for you: gets or puts combined with `zip` or `DynamoDBQuery.forEach` were sent as one `BatchGetItem` or
`BatchWriteItem`, and independent queries ran in parallel. 3.x never batches or parallelises on its own: the query
you write is the request that's sent.

| 2.x | 3.x |
|---|---|
| `batch(ids)(id => get[Person]("people")(...))`, or zipped gets | `batchGet(people)(ids)(id => key)` (High-Level), `batchGetItem(ids)(id => getItem(...))` (Low-Level) |
| `batch(people)(p => put("people", p))`, or zipped writes | `batchWriteItem(values)(v => write)`, taking Low-Level or High-Level writes |
| `a zip b`, run in parallel when independent | `a zipPar b` for parallel; `zip` is gone |
| `DynamoDBQuery.forEach(values)(f)` | A batch as above, or your effect's own `foreach` / `parTraverse` |
| Unprocessed items left after retries failed the query with a `BatchError` | The result holds them: `Complete`, `Incomplete(unprocessed)` or `Failed(cause, outstanding, ...)`, which you can send again |

Unprocessed items are still retried by default. See [Batch Operations](../reference/crud/batch.md).

## 10. Transactions

| 2.x | 3.x |
|---|---|
| `(a zip b).transaction` of writes | `transactWriteItems(a, b)`, mixing Low-Level and High-Level writes |
| `(a zip b).transaction` of gets | `transactGetItems(a, b)`, with Low-Level `getItem`s; decode the items with `Table#decode` |

A cancelled transaction fails with `TransactionCancelled`, whose `reasons` hold one `CancellationCode` per item.
Neither the library nor the SDK retries a cancelled transaction: retry it yourself if that's safe for your application.
See [Transactions](../reference/crud/transactions.md).

## 11. Paging and streams

`query` and `scan` return one page, with the key to continue from. 2.x's `queryAll` and `scanAll` streams have no
built-in equivalent; read the pages with your effect's own streaming:
[Reading every page](../reference/crud/high-level.md#reading-every-page) shows the ZIO `ZStream` and fs2 versions, and
the same shape works for `scan` and the Low-Level API.

A parallel scan, `scanAll(...).parallel(n)` in 2.x, is now one scan per segment: `.segment(index, total)` on each, run
in parallel with `zipPar` or your effect's own parallel operators.

## 12. Retries

| 2.x | 3.x |
|---|---|
| `withRetryPolicy(schedule)`: a ZIO `Schedule` for a batch's unprocessed items, 3 retries by default | `.withBatchUnprocessedRetryPolicy(policy)`: a `RetryPolicy`, 8 retries with full jitter by default |
| Failed requests retried only by the AWS SDK | Still the SDK by default; zio-dynamodb can take over, per interpreter or with `.withRetryPolicy(policy)` per call |

`.withRetryPolicy` keeps its name but now means something else: it retries a failed request, and doesn't touch unprocessed
batch items. Port a 2.x batch's `withRetryPolicy` to `.withBatchUnprocessedRetryPolicy`. See
[Retries](../reference/retries.md).

## 13. Testing

2.x had an in-memory executor, `DynamoDBExecutor.test`. 3.x has none: test against
[DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html), for example
started with Testcontainers, and point the SDK client at it with `endpointOverride`. DynamoDB Local evaluates
conditions, key conditions and the stored formats the way DynamoDB does, which an in-memory fake can't.

## 14. Porting checklist

1. Move a Scala 3 build to Scala 3.9 or later.
2. Swap the dependencies (section 2).
3. Copy sample items from each table and set the settings that keep the 2.x format (sections 1 and 3).
4. Port the schemas, annotations and field accessors (section 4).
5. Build an interpreter instead of the `DynamoDBExecutor` layer (section 5).
6. Port the Low-Level code (section 6) and the High-Level code (section 7).
7. Port the error handling, and look for the patterns that compile but never match (section 8).
8. Make batching explicit, and replace `zip` with `zipPar` where you want parallel requests (section 9).
9. Port transactions, paging and retries (sections 10 to 12).
10. Run your tests against DynamoDB Local with copies of real items (section 13).
11. Deploy with the 2.x format kept. Options B and C are separate decisions you can make later, or never.
