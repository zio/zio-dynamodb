---
id: low-level
title: "CRUD — Low-Level API"
---

The Low-Level API is shaped directly after the AWS SDK: table names are plain strings,
items are `Item`/`PrimaryKey` maps (`AttrMap` under the hood), and fields are referenced by
name via `$("fieldName")` rather than a schema-derived `Lens`. No `Schema` instance is
required — this is the API to reach for when your data doesn't have (or doesn't need) a
compile-time model, or when you want the AWS request shape to stay directly visible in your
code.

All examples below build a query value; nothing executes until `.execute` is called with an
`Interpreter[F]` in scope (see the [ZIO](../../index.md#see-it-in-action)/
[Cats Effect](../../index.md#see-it-in-action) examples on the landing page for how to obtain
one).

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$
```

## Get

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Option[Item]] =
  DynamoDBQuery.getItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1")).execute
```

`getItem` also accepts `ProjectionExpression`s to fetch only specific fields:

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Option[Item]] =
  DynamoDBQuery
    .getItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1"), $("total"), $("status"))
    .execute
```

## Reading fields

An `Item` has no schema, so you read each field as the type it's stored as. The getter you pick says what a missing
field gives; a field stored as a different type is always a `Left`:

| Getter | Field missing (or `NULL`) | Wrong type |
|---|---|---|
| `get[A](field)` | `Left` | `Left` |
| `find[A](field)` | `Right(None)` | `Left` |
| `getOrElse(field, default)` | `Right(default)` | `Left` |

For an optional field use `find` or `getOrElse`, not `get[Option[A]]`: `get` fails on a missing or `NULL` field whatever `A` is.
`get[A](field).toOption` reads a field ignoring any error. A nested map is read with a function, either given to
`get` / `find` directly or turned into a `FromAttributeValue` with `FromAttributeValue.fromItem`, which then also reads
lists and maps of that type:

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.DynamoDBError.DecodingError

final case class Address(street: String, city: String)
object Address {
  def fromItem(item: Item): Either[DecodingError, Address] =
    for {
      street <- item.get[String]("street")
      city   <- item.get[String]("city")
    } yield Address(street, city)

  implicit val fromAttributeValue: FromAttributeValue[Address] = FromAttributeValue.fromItem(fromItem)
}

final case class Customer(id: String, age: Option[Int], address: Option[Address], previous: Iterable[Address], tags: Set[String])

def customer(item: Item): Either[DecodingError, Customer] =
  for {
    id       <- item.get[String]("id")
    age      <- item.find[Int]("age")
    address  <- item.find[Address]("address")             // or item.find("address", Address.fromItem)
    previous <- item.get[Iterable[Address]]("previous")
    tags     <- item.getOrElse("tags", Set.empty[String])
  } yield Customer(id, age, address, previous, tags)
```

## Put

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  DynamoDBQuery
    .putItem("orders", Item("customerId" -> "cust-42", "orderId" -> "ord-1", "total" -> 129.99, "status" -> "Pending"))
    .execute
```

Running `putItem`, `updateItem` or `deleteItem` gives `Unit`; see [Returned items](#returned-items)
to get an item back. A `Double` or `Float` that's `NaN` or infinite can't be stored: `Item(...)` throws
`IllegalArgumentException` while it's built (see [Errors](index.md#errors)).

DynamoDB has no empty sets. An attribute holding one, such as `"tags" -> Set.empty[String]`, is left out of the item.
Inside a list or map (a nested `Item` included), where leaving it out would lose an element or an entry, the write fails with an
`UnencodableValue` problem and nothing is stored. The same goes for an empty set used as a value in an update, a
condition, a filter or a query's key condition: use `$("tags").remove` to clear a set, and `$("tags").attributeNotExists` to match a missing one.

`.where` makes a write conditional (see AWS's
[`PutItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html)
reference). A failed condition fails the effect with `DynamoDBError.ConditionFailed`;
every other failure is the AWS SDK exception itself. `ConditionFailed.item` holds the item as it was:
conditional writes send AWS's `ReturnValuesOnConditionCheckFailure=ALL_OLD` **by default** (no read capacity
is consumed; only the failure response is larger). Turn it off with `.withoutItemOnConditionFailure`
after `.where`:

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  DynamoDBQuery
    .putItem("orders", Item("customerId" -> "cust-42", "orderId" -> "ord-1", "status" -> "Shipped"))
    .where($("status") === "Pending")                           // existing item returned on failure by default
    .execute
    .catchSome { case DynamoDBError.ConditionFailed(_, existing) => zio.ZIO.debug(existing) }
```

`.capacity`, `.metrics` and `.withRetryPolicy` compose with `.where` and `.returning` in any order.
A request parameter set on an operation it doesn't affect — `.consistency` on a `putItem`, `.segment`
on a `query` — fails the query with a `DynamoDBError.QueryBuilderError` holding an `UnsupportedRequestParameter`
problem when it runs, naming the method and where it applies; on a `zipPar`, only the leg it doesn't apply to fails.
The exception is `.withClientRequestToken`, which fails on any `zipPar`: a token names a single
transaction, so set one on each `transactWriteItems`.

## Update

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  DynamoDBQuery
    .updateItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1"))($("status").set("Shipped"))
    .execute
```

Update actions compose with `+`/`%` (see `UpdateExpression.Action`) — `.set`, `.add`,
`.appendList`, `.deleteFromSet`, and `.remove` are all available on any `ProjectionExpression`,
Low-Level or High-Level, since both build the same `Action` values under the hood.

**Retries**: `.set`/`.remove`/`.deleteFromSet` are idempotent, but `.add`/`.increment`/
`.decrement`/`.appendList`/`.prependList` apply a delta — retrying one after an ambiguous-outcome
failure can double-apply it. `updateItem` never retries automatically for this reason; see
[Retries](../retries.md#which-operations-zio-dynamodb-retries).

## Delete

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  DynamoDBQuery.deleteItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1")).execute
```

## Returned items

Running `putItem`, `updateItem` or `deleteItem` gives `Unit`. Add `.returning` to get back the item DynamoDB
returns, as `Option[Item]` (`None` when nothing was returned):

| `.returning(...)` | `putItem` | `updateItem` | `deleteItem` |
|---|---|---|---|
| `ReturnValues.AllOld` | ✅ | ✅ | ✅ |
| `ReturnValues.AllNew` | ❌ | ✅ | ❌ |
| `ReturnValues.UpdatedOld` / `UpdatedNew` | ❌ | ✅ | ❌ |
| `ReturnValues.None` | ❌ | ❌ | ❌ |

❌ doesn't compile. Pass the value itself (`ReturnValues.AllOld`), not a value typed `ReturnValues`.
See AWS's [`ReturnValues`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-ReturnValues).

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Option[Item]] =
  DynamoDBQuery
    .updateItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1"))($("status").set("Shipped"))
    .returning(ReturnValues.AllNew)
    .execute
```

## Query

`query` requires a partition key condition (via `.whereKey`) and returns one `Page[Item]`
at a time, not the full result set:

```scala
final case class Page[A](items: Chunk[A], lastEvaluatedKey: LastEvaluatedKey, count: Int, scannedCount: Int)
```

- `items` — this page's results.
- `lastEvaluatedKey` — pagination cursor; `None` means this was the last page. To continue,
  pass it to `.startKey(...)` on the next `query`/`scan` call (see
  [High-Level: Reading every page](high-level.md#reading-every-page) for the loop).
- `count` — items matched after any filter expression.
- `scannedCount` — items DynamoDB evaluated before applying the filter; `scannedCount > count`
  signals a filter-heavy query reading more than it returns.

`scan` returns the same `Page[Item]` shape.

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Page[Item]] =
  DynamoDBQuery
    .query("orders", limit = 20)
    .whereKey($("customerId").partitionKey === "cust-42" && $("orderId").sortKey > "ord-0")
    .filter($("total") > 50.0)
    .execute
```

## Scan

`scan` reads the whole table (or index) a page at a time — no key condition required,
but correspondingly no way to target a specific partition efficiently. Prefer `query` when
you know the partition key.

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import zio.dynamodb.ProjectionExpression.$

def example(implicit interp: Interpreter[zio.Task]): zio.Task[Page[Item]] =
  DynamoDBQuery
    .scan("orders", limit = 20)
    .filter($("status") === "Pending")
    .execute
```

`$("path").size` is DynamoDB's `size(path)` - the length of a string or binary attribute, or the
number of elements in a list, map or set. Compare it with a number or another size, e.g.
`.filter($("items").size > 3)`, or use `.between(lo, hi)`.

## Transactions

`transactGetItems`/`transactWriteItems` compose multiple single-item operations into one
atomic, all-or-nothing call — up to 100 items across tables. Unlike batch (see
[Batch Operations](batch.md)), there's no partial-success outcome to represent: either every
sub-operation succeeds, or the whole transaction is cancelled and the effect fails.

```scala mdoc:compile-only
import zio.blocks.chunk.Chunk
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def readExample(implicit interp: Interpreter[zio.Task]): zio.Task[Chunk[Option[Item]]] =
  DynamoDBQuery
    .transactGetItems(
      DynamoDBQuery.GetItem("orders", PrimaryKey("customerId" -> "cust-42", "orderId" -> "ord-1")),
      DynamoDBQuery.GetItem("customers", PrimaryKey("customerId" -> "cust-42"))
    )
    .execute

def writeExample(implicit interp: Interpreter[zio.Task]): zio.Task[Unit] =
  DynamoDBQuery
    .transactWriteItems(
      DynamoDBQuery.putItem("orders", Item("customerId" -> "cust-42", "orderId" -> "ord-2", "total" -> 42.0)),
      DynamoDBQuery.updateItem("customers", PrimaryKey("customerId" -> "cust-42"))(
        zio.dynamodb.ProjectionExpression.$("orderCount").add(1)
      )
    )
    .execute
```

A failed transaction surfaces as `DynamoDBError.TransactionCancelled(reasons)`
in the effect's error channel — a normal typed failure, carrying one `CancellationReason` per
sub-operation (code, optional message, and the conflicting item if
`ReturnValuesOnConditionCheckFailure=ALL_OLD` was sent for that action).

## Sharing a table with the High-Level API

By default both APIs store a value in the same format, so either can find and read what the other wrote. Pass the value
itself, not a string you format: an `Instant`, for example, is stored with nine fraction digits, which its `toString`
often leaves out. Read a value as the type it's stored as: a set as a `Set`, such as `get[Set[Int]]`, and a list
as an `Iterable`. The High-Level API stores an empty set inside a list or map as `NULL`, so read those as an `Option`, such
as `get[Iterable[Option[Set[Int]]]]`, where `None` is the empty set.

```scala mdoc:compile-only
import java.time.Instant
import zio.dynamodb._

def event(userId: String, createdAt: Instant): DynamoDBQuery[Any, Option[Item]] =
  DynamoDBQuery.getItem("events", PrimaryKey("userId" -> userId, "createdAt" -> createdAt))
```

2.x's Low-Level API stored three types differently:

| Type | Stored by 2.x as | Stored by 3.x as |
|---|---|---|
| `Byte` | `Binary` of one byte | `Number` |
| `Set[Byte]` | `Binary` of the set's bytes, in the set's iteration order | `NumberSet` |
| `Instant` | ISO string with 0, 3, 6 or 9 fraction digits | ISO string with 9 fraction digits |

Reading either form works without any import. To write the 2.x form, so that keys, key conditions and conditions match
items 2.x wrote, import `Schema1Formats`. It covers every value in its scope, including in an `Option`, a list or a map:

```scala mdoc:compile-only
import java.time.Instant
import zio.dynamodb._
import zio.dynamodb.Schema1Formats._

def event(userId: String, createdAt: Instant): DynamoDBQuery[Any, Option[Item]] =
  DynamoDBQuery.getItem("events", PrimaryKey("userId" -> userId, "createdAt" -> createdAt))
```

In the 2.x form an `Instant` doesn't sort in time order within a second, so a range can miss items in the same second
as its bound: see [`Instant` in an existing table](../codec.md#instant-in-an-existing-table) for why, and for bounds that
work.

The High-Level API's 2.x forms are the same, except for `Set[Byte]`, which 2.x's High-Level API stored as a list of
one-byte `Binary` values.

For the High-Level API, see [`Schema1Compat`](../codec.md#schema1compat-migrating-from-2x).

## Table management

`createTable`/`deleteTable`/`describeTable` round out the Low-Level API for table lifecycle —
uncommon in application code (most tables are managed via infrastructure-as-code), but useful
for tests and local development. `deleteTable("orders")`/`describeTable("orders")` take just
a table name; `createTable` additionally takes a `KeySchema`, a set of `AttributeDefinition`s,
and a `BillingMode`.
