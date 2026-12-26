---
id: index
title: "CRUD Operations"
---

## Introduction

Every operation below compiles down to the same `DynamoDBQuery` ADT and runs through the same
interpreter — the Low-Level and High-Level APIs are two different ways to *build* a query,
not two different execution paths. You can mix both in the same program.

- **Low-Level** — `DynamoDBQuery.getItem`/`putItem`/`updateItem`/... — shaped directly after
  the AWS SDK: string table names, `Item`/`PrimaryKey` maps, string-keyed projection
  expressions (`$("fieldName")`). No `Schema` required. See [Low-Level API](low-level.md).
- **High-Level** — `DdbExprApi.get`/`put`/`update`/... — schema-derived: your own case
  classes, `CompanionOptics`-generated `Lens`es instead of string field names, compile-time
  checked condition/key expressions. Requires `derives Schema` on your model. See
  [High-Level API](high-level.md).

**Unlike 2.x, batching and parallelism are always explicit, never automatic.** Query
execution never batches or parallelizes requests on your behalf — whatever you write is
exactly the request(s) that go over the wire. `batchGetItem`/`batchWriteItem` are how you
explicitly ask for a request to be batched; `zipPar` is how you explicitly ask for two
independent queries to run in parallel. Anything you don't ask for stays sequential, one
request at a time. (2.x's `Zip` combinator used to batch or parallelize independent requests
silently under the hood — 3.x dropped that: see
["Why the rewrite"](../../index.md#why-the-rewrite) for the full reasoning.)

## Matrix

| Operation | Low-Level | High-Level | AWS SDK op |
|---|---|---|---|
| Get an item | [`getItem`](low-level.md#get) | [`get`](high-level.md#get) | [`GetItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetItem.html) |
| Put an item | [`putItem`](low-level.md#put) | [`put`](high-level.md#put) | [`PutItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html) |
| Update an item | [`updateItem`](low-level.md#update) | [`update`](high-level.md#update) | [`UpdateItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html) |
| Delete an item | [`deleteItem`](low-level.md#delete) | [`deleteFrom`](high-level.md#delete) | [`DeleteItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DeleteItem.html) |
| Query (by key condition) | [`query`](low-level.md#query) | [`query`](high-level.md#query) | [`Query`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html) |
| Scan (whole table/index) | [`scan`](low-level.md#scan) | [`scan`](high-level.md#scan) | [`Scan`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Scan.html) |
| Batch get (up to 100 keys) | [`batchGetItem`](batch.md#batchgetitem) | [`batchGet`](batch.md#batch-and-the-high-level-api) (one table) | [`BatchGetItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html) |
| Batch write (up to 25 puts/deletes) | [`batchWriteItem`](batch.md#batchwriteitem) | [`batchWriteItem`](batch.md#batch-and-the-high-level-api) with `put` / `deleteFrom` | [`BatchWriteItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html) |
| Transactional get (up to 100 items) | [`transactGetItems`](transactions.md#transactgetitems) | — Low-Level only | [`TransactGetItems`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactGetItems.html) |
| Transactional write (up to 100 items) | [`transactWriteItems`](transactions.md#transactwriteitems) | [`transactWriteItems`](transactions.md#transactwriteitems) | [`TransactWriteItems`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html) |
| Create table | [`createTable`](low-level.md#table-management) | — Low-Level only | [`CreateTable`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_CreateTable.html) |
| Delete table | [`deleteTable`](low-level.md#table-management) | — Low-Level only | [`DeleteTable`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DeleteTable.html) |
| Describe table | [`describeTable`](low-level.md#table-management) | — Low-Level only | [`DescribeTable`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DescribeTable.html) |

`transactGetItems` is Low-Level only — see [Transactions](transactions.md). `batchWriteItem` (see
[Batch Operations](batch.md)) and `transactWriteItems` accept High-Level values directly,
mixed with Low-Level constructors.

## Errors

A failed operation fails the effect with a `DynamoDBError`, or with the AWS SDK exception itself for anything else
(throttling, timeouts, …). Batch operations report partial failure as values instead; see
[Batch Operations](batch.md).

| `DynamoDBError` case | Raised when |
|---|---|
| `QueryBuilderError(problems)` | The query was built wrongly. It still builds; this is raised when it runs, before that operation's request is sent |
| `ConditionFailed(message, item)` | A write's condition was false ([Low-Level](low-level.md#put), [High-Level](high-level.md#conditional-writes)) |
| `DecodingError(causes)` | A stored item doesn't decode. High-Level `get`, `query` and `scan` return it per item, as a value |
| `TransactionCancelled(reasons)` | DynamoDB cancelled a transaction ([Transactions](transactions.md#errors)) |

A `QueryBuilderError` holds every problem found in the operation (and in each item of a batch or a
transaction), so one run reports them all. Each side of a `zipPar` is checked on its own.

| Problem | For example |
|---|---|
| `UnsupportedRequestParameter` | `.consistency` on a put, `.segment` on a query, `.returning` on a write inside a transaction |
| `MissingKeyCondition` | A `query` without `.whereKey` |
| `UnbatchableQuery` | Gets on one table in `batchGetItem` that ask for different consistency |
| `InvalidPath` | An invalid `$` path or key name; a High-Level path the table's codec can't resolve |
| `UnsupportedOperation` | An operation that doesn't suit how the field is stored: ordering on a number stored as `Binary`, `increment` on a field not stored as a `Number`, `addSet` on a field not stored as a set |
| `UnencodableValue` | A High-Level value that can't be stored: `NaN` or an infinite number, a codec that throws |
| `InvalidScanSegment` | `.segment(index, total)` with `total` below 1, or `index` outside `[0, total)` |
| `InvalidTransaction` | A transaction with no items or more than 100, an item it can't hold, a `conditionCheck` run on its own |

New problem kinds may be added, so match the ones you handle and keep a fallback:

```scala mdoc:compile-only
import zio.dynamodb.DynamoDBError.QueryBuilderError

def invalidPaths(e: QueryBuilderError): List[String] =
  e.problems.collect { case p: QueryBuilderError.InvalidPath => p.message }
```

DynamoDB numbers can't be `NaN` or infinite. A High-Level query holding one fails with an `UnencodableValue`
problem. Low-Level `Item(...)`, `PrimaryKey(...)`, conditions and updates are values, not queries, so a `Double` or
`Float` that's `NaN` or infinite throws `IllegalArgumentException` where it's built; build it inside the effect
(e.g. `ZIO.attempt`) to get a failure instead.

## Observability

Every operation above reports back typed capacity/metadata via a `ResponseInterceptor` if
one is attached — the same interceptor, the same metadata shape, regardless of which
interpreter (ZIO, Cats Effect, `Future`, direct) or which API level (Low-Level or High-Level) you used
to build the query. See [Interceptor / Observability](../interceptor.md).
