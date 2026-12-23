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

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import zio._
import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, NameMapper, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi, DdbKeyExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{
  DdbExprBoolSyntax,
  OpticDdbExprOps,
  OpticUpdateOps,
  SchemaExprBoolBridge
}
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.test._
import zio.test.Assertion._
import zio.test.TestAspect

/**
 * Integration tests for [[DdbExprApi]].
 *
 *  Focuses on the correctness guarantee that sealed-trait literal values in
 *  filter/condition expressions are encoded via [[zio.dynamodb.blocks.schema.DynamoDBCodec]]
 *  directly, not through a [[zio.blocks.schema.DynamicValue]] round-trip that would lose
 *  the `enumValuesAsStrings` encoding rule.
 */
object DdbExprApiSpec extends DynamoDBLocalSpec {

  // ── Models ───────────────────────────────────────────────────────────────────

  // All-no-field sealed trait: DynamoDBCodecDeriver encodes each case as
  // AttributeValue.String — e.g. Priority.High → "High".
  private sealed trait Priority
  private object Priority {
    case object Low  extends Priority
    case object High extends Priority
    implicit val schema: Schema[Priority] = Schema.derived
  }

  private case class Ticket(id: String, priority: Priority)
  private object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket]  = Schema.derived
    val id: Lens[Ticket, String]         = $(_.id)
    val priority: Lens[Ticket, Priority] = $(_.priority)
  }

  // A key field DynamoDB can't take: it's stored as a map.
  private case class MapKeyed(id: Map[String, String])
  private object MapKeyed extends CompanionOptics[MapKeyed] {
    implicit val schema: Schema[MapKeyed]       = Schema.derived
    val id: Lens[MapKeyed, Map[String, String]] = $(_.id)
  }

  // ── Env layer ─────────────────────────────────────────────────────────────────

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  // ── Tests ─────────────────────────────────────────────────────────────────────

  // ── Test suites ───────────────────────────────────────────────────────────────

  private val putGetTests: Spec[DynamoDBEnv, Throwable] =
    suite("put + get round-trip with all-no-field sealed trait")(
      test("DdbExprApi.get returns Right(Ticket) with Priority.High decoded correctly") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Ticket("t1", Priority.High)))
            result <- interpreter.run(DdbExprApi.get[Ticket](table)(Ticket.id.partitionKey === "t1"))
          } yield assertTrue(result.contains(Right(Ticket("t1", Priority.High))))
        }
      },
      test("DdbExprApi.get returns None for absent item") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            result <- interpreter.run(DdbExprApi.get[Ticket](table)(Ticket.id.partitionKey === "ghost"))
          } yield assert(result)(isNone)
        }
      },
      test("a key on a field stored as a map fails in F before sending, not as DynamoDB's invalid attribute type") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[MapKeyed](tableName)
          interpreter.run(DdbExprApi.get(table)(MapKeyed.id.partitionKey === Map("a" -> "b"))).either.map { result =>
            assert(result)(
              isLeft(
                isSubtype[DynamoDBError.QueryBuilderError](
                  hasField[DynamoDBError.QueryBuilderError, String](
                    "message",
                    _.message,
                    containsString("key 'id' is stored as a map")
                  )
                )
              )
            )
          }
        }
      }
    )

  private val batchWriteTests: Spec[DynamoDBEnv, Throwable] =
    suite("batchWriteItem with High-Level writes")(
      test("High-Level puts and deletes in a batch round-trip against a real table") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            written <- interpreter.run(
                         DynamoDBQuery.batchWriteItem(List(Ticket("t1", Priority.High), Ticket("t2", Priority.Low)))(
                           t => DdbExprApi.put(table, t)
                         )
                       )
            t1      <- interpreter.run(DdbExprApi.get[Ticket](table)(Ticket.id.partitionKey === "t1"))
            t2      <- interpreter.run(DdbExprApi.get[Ticket](table)(Ticket.id.partitionKey === "t2"))
            deleted <- interpreter.run(
                         DynamoDBQuery.batchWriteItem(List("t1"))(id =>
                           DdbExprApi.deleteFrom(table)(Ticket.id.partitionKey === id)
                         )
                       )
            gone    <- interpreter.run(DdbExprApi.get[Ticket](table)(Ticket.id.partitionKey === "t1"))
          } yield assertTrue(
            written.outcome == Batch.BatchOutcome.Complete,
            t1.contains(Right(Ticket("t1", Priority.High))),
            t2.contains(Right(Ticket("t2", Priority.Low))),
            deleted.outcome == Batch.BatchOutcome.Complete,
            gone.isEmpty
          )
        }
      },
      test("batchGet with no values is Complete, so empty leftovers can go back into the same call") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          interpreter
            .run(DdbExprApi.batchGet(table)(List.empty[String])(Ticket.id.partitionKey === _))
            .map(result => assertTrue(result.items.isEmpty, result.outcome == Batch.BatchOutcome.Complete))
        }
      },
      test("batchGet with a strongly consistent read sees a write made just before it") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Ticket("t1", Priority.High)))
            result <-
              interpreter.run(
                DdbExprApi.batchGet(table)(List("t1"))(Ticket.id.partitionKey === _).consistency(ConsistencyMode.Strong)
              )
          } yield assertTrue(
            result.items == Chunk(Right(Ticket("t1", Priority.High))),
            result.outcome == Batch.BatchOutcome.Complete
          )
        }
      },
      test("batchGet reads and decodes several items in one call; a key with no item has none") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            _      <- interpreter.run(
                        DynamoDBQuery.batchWriteItem(List(Ticket("t1", Priority.High), Ticket("t2", Priority.Low)))(t =>
                          DdbExprApi.put(table, t)
                        )
                      )
            result <-
              interpreter.run(DdbExprApi.batchGet(table)(List("t1", "t2", "missing"))(Ticket.id.partitionKey === _))
          } yield assertTrue(
            result.outcome == Batch.BatchOutcome.Complete,
            result.items.toSet == Set[Either[DynamoDBError.DecodingError, Ticket]](
              Right(Ticket("t1", Priority.High)),
              Right(Ticket("t2", Priority.Low))
            )
          )
        }
      },
      test("with a renamed key, batch puts and deletes match what get and batchGet read") {
        // Article.articleId is stored as "id", the table's key: a hand-written PrimaryKey("articleId" -> ...)
        // would miss it.
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table    = configuredArticleTable(tableName)
          val articles =
            List(Article("a1", "First", ArticleStatus.Draft), Article("a2", "Second", ArticleStatus.Published))
          for {
            written <- interpreter.run(DynamoDBQuery.batchWriteItem(articles)(a => DdbExprApi.put(table, a)))
            a1      <- interpreter.run(DdbExprApi.get(table)(Article.articleId.partitionKey === "a1"))
            both    <- interpreter.run(DdbExprApi.batchGet(table)(List("a1", "a2"))(Article.articleId.partitionKey === _))
            deleted <- interpreter.run(
                         DynamoDBQuery.batchWriteItem(List("a1"))(id =>
                           DdbExprApi.deleteFrom(table)(Article.articleId.partitionKey === id)
                         )
                       )
            gone    <- interpreter.run(DdbExprApi.get(table)(Article.articleId.partitionKey === "a1"))
          } yield assertTrue(
            written.outcome == Batch.BatchOutcome.Complete,
            a1.contains(Right(articles.head)),
            both.items.toSet == articles.map(a => Right(a): Either[DynamoDBError.DecodingError, Article]).toSet,
            deleted.outcome == Batch.BatchOutcome.Complete,
            gone.isEmpty
          )
        }
      },
      test("a batch DynamoDB rejects is Failed, with every write outstanding") {
        // DynamoDB rejects a batch that writes the same key twice, so nothing is confirmed.
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table    = configuredArticleTable(tableName)
          val articles = List(
            Article("a1", "First", ArticleStatus.Draft),
            Article("a1", "Again", ArticleStatus.Draft),
            Article("a2", "Second", ArticleStatus.Published)
          )
          interpreter.run(DynamoDBQuery.batchWriteItem(articles)(a => DdbExprApi.put(table, a))).map { result =>
            assert(result.outcome)(
              isSubtype[Batch.BatchOutcome.Failed[Map[String, Chunk[Batch.Write]]]](
                hasField[Batch.BatchOutcome.Failed[Map[String, Chunk[Batch.Write]]], Option[Set[Batch.Write]]](
                  "outstanding",
                  _.outstanding.get(tableName).map(_.toSet),
                  isSome(equalTo(articles.map(a => Batch.Put(table.encode(a)): Batch.Write).toSet))
                ) &&
                  hasField[Batch.BatchOutcome.Failed[Map[String, Chunk[Batch.Write]]], String](
                    "cause message",
                    _.cause.getMessage,
                    containsString("duplicates")
                  )
              )
            )
          }
        }
      }
    )

  private val compoundKeyTests: Spec[DynamoDBEnv, Throwable] =
    suite("compound partition+sort key")(
      test("get returns Right(A) with partitionKey + sortKey equality") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Event](tableName)
          val event = Event("alice", "2024", "birthday")
          for {
            _      <- interpreter.run(DdbExprApi.put(table, event))
            result <- interpreter.run(
                        DdbExprApi.get[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")
                      )
          } yield assertTrue(result.contains(Right(event)))
        }
      },
      test("get returns None for missing compound key item") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Event](tableName)
          for {
            result <- interpreter.run(
                        DdbExprApi.get[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")
                      )
          } yield assert(result)(isNone)
        }
      }
    )

  private val conditionExprTests: Spec[DynamoDBEnv, Throwable] =
    suite("condition expressions on write operations")(
      test("put with attributeNotExists succeeds when item is absent") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)).where(Score.id.attributeNotExists))
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assertTrue(result.contains(Right(Score("alice", 42))))
        }
      },
      test("put with attributeNotExists fails when item already exists") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <-
              interpreter.run(DdbExprApi.put(table, Score("alice", 99)).where(Score.id.attributeNotExists)).either
          } yield assert(result)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything)))
        }
      },
      test("put with between condition succeeds when existing value is in range") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 99)).where(Score.score.between(0, 50)))
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assertTrue(result.contains(Right(Score("alice", 99))))
        }
      },
      test("put with between condition fails when existing value is out of range") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <-
              interpreter.run(DdbExprApi.put(table, Score("alice", 99)).where(Score.score.between(50, 100))).either
          } yield assert(result)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything)))
        }
      },
      test("put with in condition succeeds when existing value matches") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 99)).where(Score.score.in(10, 42, 77)))
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assertTrue(result.contains(Right(Score("alice", 99))))
        }
      }
    )

  private val enumFilterTests: Spec[DynamoDBEnv, Throwable] =
    suite("DdbExpr filter — enum literal encoding correctness")(
      test("scan.filter finds item where priority === Priority.High") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, Ticket("t1", Priority.High)))
            _    <- interpreter.run(DdbExprApi.put(table, Ticket("t2", Priority.Low)))
            page <- interpreter.run(
                      DdbExprApi
                        .scan[Ticket](table, 10)
                        .filter(Ticket.priority === Priority.High)
                    )
          } yield assertTrue(page.items.collect { case Right(t) => t } == Chunk(Ticket("t1", Priority.High)))
        }
      }
    )

  private val queryTests: Spec[DynamoDBEnv, Throwable] =
    suite("query with DdbKeyExpr key condition")(
      test("query.whereKey(partitionKey) returns items for that partition key") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Ticket](tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, Ticket("t1", Priority.High)))
            _    <- interpreter.run(DdbExprApi.put(table, Ticket("t2", Priority.Low)))
            page <- interpreter.run(
                      DdbExprApi
                        .query[Ticket](table, 10)
                        .whereKey(Ticket.id.partitionKey === "t1")
                    )
          } yield assertTrue(page.items.collect { case Right(t) => t } == Chunk(Ticket("t1", Priority.High)))
        }
      },
      test("query with partitionKey + sortKey > filters to range") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table  = DdbExprApi.Table[Event](tableName)
          val events = List(
            Event("alice", "2021", "a"),
            Event("alice", "2022", "b"),
            Event("alice", "2023", "c")
          )
          for {
            _    <- ZIO.foreach(events)(e => interpreter.run(DdbExprApi.put(table, e)))
            page <- interpreter.run(
                      DdbExprApi
                        .query[Event](table, 10)
                        .whereKey(Event.id.partitionKey === "alice" && Event.year.sortKey > "2021")
                    )
            decoded = page.items.collect { case Right(a) => a }
          } yield assertTrue(decoded.size == 2 && decoded.forall(_.year > "2021"))
        }
      },
      test("query limit caps the page size and returns a non-empty lastEvaluatedKey") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table  = DdbExprApi.Table[Event](tableName)
          val events = List(Event("alice", "2021", "a"), Event("alice", "2022", "b"), Event("alice", "2023", "c"))
          for {
            _    <- ZIO.foreach(events)(e => interpreter.run(DdbExprApi.put(table, e)))
            page <- interpreter.run(
                      DdbExprApi.query[Event](table, 2).whereKey(Event.id.partitionKey === "alice")
                    )
          } yield assertTrue(page.items.size == 2 && page.lastEvaluatedKey.isDefined)
        }
      },
      test("following lastEvaluatedKey with startKey reads every page") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table                                  = DdbExprApi.Table[Event](tableName)
          val events                                 = (2021 to 2025).toList.map(y => Event("alice", y.toString, s"t$y"))
          // page size 2 over 5 items: pages of 2, 2 and 1
          def loop(
            startKey: LastEvaluatedKey,
            acc: List[Event],
            requests: Int
          ): ZIO[Any, Throwable, (List[Event], Int)] =
            interpreter
              .run(
                DdbExprApi.query[Event](table, 2).whereKey(Event.id.partitionKey === "alice").startKey(startKey)
              )
              .flatMap { page =>
                val all = acc ++ page.items.collect { case Right(e) => e }
                page.lastEvaluatedKey match {
                  case None => ZIO.succeed((all, requests + 1))
                  case next => loop(next, all, requests + 1)
                }
              }
          for {
            _      <- ZIO.foreach(events)(e => interpreter.run(DdbExprApi.put(table, e)))
            result <- loop(None, Nil, 0)
          } yield assertTrue(result._1.toSet == events.toSet, result._1.size == 5, result._2 >= 3)
        }
      }
    )

  private val scanTests: Spec[DynamoDBEnv, Throwable] =
    suite("scan")(
      test("scan returns all items in the table") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          val items = List(Score("a", 10), Score("b", 20), Score("c", 30))
          for {
            _    <- ZIO.foreach(items)(s => interpreter.run(DdbExprApi.put(table, s)))
            page <- interpreter.run(DdbExprApi.scan[Score](table, 100))
            decoded = page.items.collect { case Right(a) => a }
          } yield assertTrue(decoded.toSet == items.toSet && page.lastEvaluatedKey.isEmpty)
        }
      },
      test("scan filtered by size returns only matching items") {
        final case class Doc(
          id: String,
          name: String,
          bytes: Chunk[Byte],
          items: List[Int],
          meta: Map[String, Int],
          tags: Set[String]
        )
        object Doc extends CompanionOptics[Doc] {
          implicit val schema: Schema[Doc]      = Schema.derived
          val name: Lens[Doc, String]           = $(_.name)
          val items: Lens[Doc, List[Int]]       = $(_.items)
          val meta: Lens[Doc, Map[String, Int]] = $(_.meta)
          val tags: Lens[Doc, Set[String]]      = $(_.tags)
          val bytes: Lens[Doc, Chunk[Byte]]     = $(_.bytes)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table                                 = DdbExprApi.Table[Doc](tableName)
          val small                                 = Doc("small", "ab", Chunk[Byte](1, 2), List(1), Map("a" -> 1), Set("x"))
          val large                                 =
            Doc(
              "large",
              "abcdef",
              Chunk[Byte](1, 2, 3, 4, 5, 6),
              List(1, 2, 3),
              Map("a" -> 1, "b" -> 2, "c" -> 3),
              Set("x", "y", "z")
            )
          def idsWhere(expr: DdbExpr[Doc, Boolean]) =
            interpreter
              .run(DdbExprApi.scan[Doc](table, 100).filter(expr))
              .map(_.items.collect { case Right(d) => d.id }.toSet)
          for {
            _       <- ZIO.foreach(List(small, large))(d => interpreter.run(DdbExprApi.put(table, d)))
            string  <- idsWhere(Doc.name.size > 2)
            binary  <- idsWhere(Doc.bytes.size > 2)
            list    <- idsWhere(Doc.items.size >= 3)
            map     <- idsWhere(Doc.meta.size === 1)
            set     <- idsWhere(Doc.tags.size != 1)
            between <- idsWhere(Doc.items.size.between(2, 5))
          } yield assertTrue(
            string == Set("large"),
            binary == Set("large"),
            list == Set("large"),
            map == Set("small"),
            set == Set("large"),
            between == Set("large")
          )
        }
      },
      test("scan with filter returns only matching items") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          val items = List(Score("a", 5), Score("b", 15), Score("c", 25))
          for {
            _    <- ZIO.foreach(items)(s => interpreter.run(DdbExprApi.put(table, s)))
            page <- interpreter.run(DdbExprApi.scan[Score](table, 100).filter(Score.score.between(10, 20)))
            decoded = page.items.collect { case Right(a) => a }
          } yield assertTrue(decoded.toSet == Set(Score("b", 15)))
        }
      }
    )

  private val updateTests: Spec[DynamoDBEnv, Throwable] =
    suite("update")(
      test("update on single partition key table sets field") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <-
              interpreter.run(DdbExprApi.update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(100)))
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assertTrue(result.contains(Right(Score("alice", 100))))
        }
      },
      test("update on compound key table sets field") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
          val title: Lens[Event, String]     = $(_.title)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Event](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Event("alice", "2024", "birthday")))
            _      <- interpreter.run(
                        DdbExprApi.update[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")(
                          Event.title.set("anniversary")
                        )
                      )
            result <- interpreter.run(
                        DdbExprApi.get[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")
                      )
          } yield assertTrue(result.contains(Right(Event("alice", "2024", "anniversary"))))
        }
      },
      test("update with condition that holds succeeds") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <- interpreter.run(
                        DdbExprApi
                          .update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(99))
                          .where(Score.score.between(0, 50) && Score.id.attributeExists)
                      )
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assertTrue(result.contains(Right(Score("alice", 99))))
        }
      },
      test("update with condition that fails raises ConditionFailed") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- interpreter
                        .run(
                          DdbExprApi
                            .update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(99))
                            .where(Score.score.between(50, 100))
                        )
                        .either
          } yield assert(result)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything)))
        }
      }
    )

  private val deleteTests: Spec[DynamoDBEnv, Throwable] =
    suite("deleteFrom")(
      test("deleteFrom on single partition key table removes the item") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <- interpreter.run(DdbExprApi.deleteFrom[Score](table)(Score.id.partitionKey === "alice"))
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assert(result)(isNone)
        }
      },
      test("deleteFrom on compound key table removes the item") {
        final case class Event(id: String, year: String, title: String)
        object Event extends CompanionOptics[Event] {
          implicit val schema: Schema[Event] = Schema.derived
          val id: Lens[Event, String]        = $(_.id)
          val year: Lens[Event, String]      = $(_.year)
        }

        withIdAndYearKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Event](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Event("alice", "2024", "birthday")))
            _      <-
              interpreter.run(
                DdbExprApi.deleteFrom[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")
              )
            result <- interpreter.run(
                        DdbExprApi.get[Event](table)(Event.id.partitionKey === "alice" && Event.year.sortKey === "2024")
                      )
          } yield assert(result)(isNone)
        }
      },
      test("deleteFrom with condition that holds removes the item") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            _      <- interpreter.run(
                        DdbExprApi
                          .deleteFrom[Score](table)(Score.id.partitionKey === "alice")
                          .where(Score.score.between(0, 50) && Score.id.attributeExists)
                      )
            result <- interpreter.run(DdbExprApi.get[Score](table)(Score.id.partitionKey === "alice"))
          } yield assert(result)(isNone)
        }
      },
      test("deleteFrom with condition that fails raises ConditionFailed") {
        final case class Score(id: String, score: Int)
        object Score extends CompanionOptics[Score] {
          implicit val schema: Schema[Score] = Schema.derived
          val id: Lens[Score, String]        = $(_.id)
          val score: Lens[Score, Int]        = $(_.score)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- interpreter
                        .run(
                          DdbExprApi
                            .deleteFrom[Score](table)(Score.id.partitionKey === "alice")
                            .where(Score.score.between(50, 100))
                        )
                        .either
          } yield assert(result)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything)))
        }
      }
    )

  private val nativeSetTests: Spec[DynamoDBEnv, Throwable] =
    suite("native Set types")(
      test("Set[String] field round-trips through DynamoDB as StringSet") {
        final case class Tagged(id: String, tags: Set[String])
        object Tagged extends CompanionOptics[Tagged] {
          implicit val schema: Schema[Tagged] = Schema.derived
          val id: Lens[Tagged, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Tagged](tableName)
          val item  = Tagged("t1", Set("alpha", "beta", "gamma"))
          for {
            _      <- interpreter.run(DdbExprApi.put(table, item))
            result <- interpreter.run(DdbExprApi.get[Tagged](table)(Tagged.id.partitionKey === "t1"))
          } yield assertTrue(result.contains(Right(item)))
        }
      },
      test("Set[Int] field round-trips through DynamoDB as NumberSet") {
        final case class Scores(id: String, values: Set[Int])
        object Scores extends CompanionOptics[Scores] {
          implicit val schema: Schema[Scores] = Schema.derived
          val id: Lens[Scores, String]        = $(_.id)
        }

        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Scores](tableName)
          val item  = Scores("s1", Set(10, 20, 30))
          for {
            _      <- interpreter.run(DdbExprApi.put(table, item))
            result <- interpreter.run(DdbExprApi.get[Scores](table)(Scores.id.partitionKey === "s1"))
          } yield assertTrue(result.contains(Right(item)))
        }
      }
    )

  // All-no-field sealed trait + a case class with a to-be-renamed key field - object-level
  // members (not declared inside a test block: a locally-scoped sealed trait triggers a
  // self-referential lazy-val loop in macro schema derivation - see Priority/Ticket above for
  // the same reason those are object-level too).
  private sealed trait ArticleStatus
  private object ArticleStatus {
    case object Draft     extends ArticleStatus
    case object Published extends ArticleStatus
    implicit val schema: Schema[ArticleStatus] = Schema.derived
  }
  private case class Article(articleId: String, displayName: String, status: ArticleStatus)
  private object Article extends CompanionOptics[Article] {
    implicit val schema: Schema[Article]     = Schema.derived
    val articleId: Lens[Article, String]     = $(_.articleId)
    val displayName: Lens[Article, String]   = $(_.displayName)
    val status: Lens[Article, ArticleStatus] = $(_.status)
  }

  private def configuredArticleTable(tableName: String) =
    DdbExprApi.Table(
      tableName,
      Article.schema
        .deriving(
          DynamoDBCodecDeriver.withFieldNameMapper(NameMapper.SnakeCase).withCaseNameMapper(NameMapper.SnakeCase)
        )
        .modifier(Article.articleId, Modifier.rename("id"))
        .derive
    )

  private case class Sensor(name: String, unit: String)
  private object Sensor { implicit val schema: Schema[Sensor] = Schema.derived }
  private case class Reading(id: String, sensor: Sensor, celsius: Int)
  private object Reading extends CompanionOptics[Reading] {
    implicit val schema: Schema[Reading]  = Schema.derived
    val id: Lens[Reading, String]         = $(_.id)
    val sensorName: Lens[Reading, String] = $(_.sensor.name)
    val celsius: Lens[Reading, Int]       = $(_.celsius)
  }

  private val intAsString: DynamoDBCodec[Int] = new DynamoDBCodec[Int] {
    def encoder: Encoder[Int] = i => ToAttributeValue[String].toAttributeValue(i.toString)
    def decoder: Decoder[Int] = av => FromAttributeValue[String].fromAttributeValue(av).map(_.toInt)
  }

  // A nested field renamed by optic, and an Int field stored as a String by an optic instance override.
  private def readingTable(tableName: String) =
    DdbExprApi.Table(
      tableName,
      Reading.schema
        .deriving(DynamoDBCodecDeriver)
        .modifier(Reading.sensorName, Modifier.rename("sn"))
        .instance(Reading.celsius, intAsString)
        .derive
    )

  private val reading = Reading("r1", Sensor("probe", "C"), 21)

  private def storedSensor(name: String): AttributeValue =
    AttributeValue.Map(
      Map(
        AttributeValue.String("sn")   -> AttributeValue.String(name),
        AttributeValue.String("unit") -> AttributeValue.String("C")
      )
    )

  private val opticOverrideTests: Spec[DynamoDBEnv, Throwable] =
    suite("optic overrides on a Table's codec against a real table")(
      test("put + get round-trips, storing the renamed nested field and the String-encoded Int") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = readingTable(tableName)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, reading))
            result  <- interpreter.run(DdbExprApi.get(table)(Reading.id.partitionKey === "r1"))
            rawItem <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "r1")))
          } yield assertTrue(
            result.contains(Right(reading)),
            rawItem.flatMap(_.map.get("celsius")).contains(AttributeValue.String("21")),
            rawItem.flatMap(_.map.get("sensor")).contains(storedSensor("probe"))
          )
        }
      },
      test("scan.filter matches the overridden fields, so their literals are encoded the way they're stored") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = readingTable(tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, reading))
            _    <- interpreter.run(DdbExprApi.put(table, Reading("r2", Sensor("other", "C"), 30)))
            page <- interpreter.run(
                      DdbExprApi.scan(table, 10).filter(Reading.celsius === 21 && Reading.sensorName === "probe")
                    )
          } yield assertTrue(page.items == Chunk(Right(reading)))
        }
      },
      test("update sets the renamed nested field, under a condition on the overridden field") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = readingTable(tableName)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, reading))
            _       <- interpreter.run(
                         DdbExprApi
                           .update(table)(Reading.id.partitionKey === "r1")(Reading.sensorName.set("probe-2"))
                           .where(Reading.celsius === 21)
                       )
            missed  <- interpreter
                         .run(
                           DdbExprApi
                             .update(table)(Reading.id.partitionKey === "r1")(Reading.sensorName.set("probe-3"))
                             .where(Reading.celsius === 99)
                         )
                         .either
            rawItem <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "r1")))
          } yield assert(missed)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything))) &&
            assertTrue(
              rawItem.flatMap(_.map.get("sensor")).contains(storedSensor("probe-2"))
            )
        }
      }
    )

  private val configuredTableTests: Spec[DynamoDBEnv, Throwable] =
    suite("a configured Table codec reaches execution against a real table")(
      test("put + get round-trips through a renamed key field, a snake_case field mapper, and a case-name-mapped enum") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table   = configuredArticleTable(tableName)
          val article = Article("a1", "My Article", ArticleStatus.Published)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, article))
            result  <- interpreter.run(DdbExprApi.get[Article](table)(Article.articleId.partitionKey === "a1"))
            rawItem <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "a1")))
          } yield assertTrue(
            result.contains(Right(article)),
            rawItem.map(_.map.keySet).contains(Set("id", "display_name", "status")),
            rawItem.flatMap(_.map.get("status")).contains(AttributeValue.String("published"))
          )
        }
      },
      test("scan.filter on the snake_case-mapped (non-key, non-enum) field alone") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = configuredArticleTable(tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, Article("a1", "First", ArticleStatus.Draft)))
            _    <- interpreter.run(DdbExprApi.put(table, Article("a2", "Second", ArticleStatus.Published)))
            page <- interpreter.run(DdbExprApi.scan[Article](table, 10).filter(Article.displayName === "Second"))
          } yield assertTrue(
            page.items == Chunk(Right(Article("a2", "Second", ArticleStatus.Published)))
          )
        }
      },
      test("scan.filter on the case-name-mapped enum literal alone") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = configuredArticleTable(tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, Article("a1", "First", ArticleStatus.Draft)))
            _    <- interpreter.run(DdbExprApi.put(table, Article("a2", "Second", ArticleStatus.Published)))
            page <- interpreter.run(
                      DdbExprApi.scan[Article](table, 10).filter(Article.status === ArticleStatus.Published)
                    )
          } yield assertTrue(
            page.items == Chunk(Right(Article("a2", "Second", ArticleStatus.Published)))
          )
        }
      },
      test("scan.filter on a combined (&&) config-mapped condition") {
        // A combined (&&) filter against a configured table: the two conditions combine
        // via SchemaExpr's own && and `.filter` resolves both field names and the enum
        // literal against the table config. DdbExprFilterConfigSpec (blocks-schema-ddbexpr) covers
        // the import-shape variations without Docker.
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = configuredArticleTable(tableName)
          for {
            _    <- interpreter.run(DdbExprApi.put(table, Article("a1", "First", ArticleStatus.Draft)))
            _    <- interpreter.run(DdbExprApi.put(table, Article("a2", "Second", ArticleStatus.Published)))
            page <- interpreter.run(
                      DdbExprApi
                        .scan[Article](table, 10)
                        .filter(Article.displayName === "Second" && Article.status === ArticleStatus.Published)
                    )
          } yield assertTrue(
            page.items == Chunk(Right(Article("a2", "Second", ArticleStatus.Published)))
          )
        }
      },
      test("update writes a case-name-mapped enum field consistently with what put wrote") {
        // The raw-item assertion is the decisive one: `Article.status.set(...)` must encode
        // the enum through the table's caseNameMapper, so `status` is stored as "published"
        // (not "Published"). Before update actions threaded the table config, the operand was
        // encoded at default config and this desynced from the body a `put` writes.
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = configuredArticleTable(tableName)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, Article("a1", "My Article", ArticleStatus.Draft)))
            _       <- interpreter.run(
                         DdbExprApi.update[Article](table)(Article.articleId.partitionKey === "a1")(
                           Article.status.set(ArticleStatus.Published)
                         )
                       )
            result  <- interpreter.run(DdbExprApi.get[Article](table)(Article.articleId.partitionKey === "a1"))
            rawItem <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "a1")))
          } yield assertTrue(
            result.contains(Right(Article("a1", "My Article", ArticleStatus.Published))),
            rawItem.flatMap(_.map.get("status")).contains(AttributeValue.String("published"))
          )
        }
      }
    )

  private final case class Score(id: String, score: Int)
  private object Score extends CompanionOptics[Score] {
    implicit val schema: Schema[Score] = Schema.derived
    val id: Lens[Score, String]        = $(_.id)
    val score: Lens[Score, Int]        = $(_.score)
  }

  private val existingScoreItem: Option[Item] = Some(Item("id" -> "alice", "score" -> 42))

  private val existingItem: Item = Item("id" -> "alice", "score" -> 42)

  // A failed condition fails the effect with DynamoDBError.ConditionFailed - typed, but in F like every
  // other failure; `item` carries the raw existing item when AllOld is requested.
  private def conditionFailedWithItem(item: Option[Item]): Assertion[Either[Throwable, Any]] =
    isLeft(isSubtype[DynamoDBError.ConditionFailed](hasField("item", _.item, equalTo(item))))

  private val conditionalWriteTests: Spec[DynamoDBEnv, Throwable] =
    suite("conditional writes: a failed condition fails F with ConditionFailed")(
      test("put.where: ConditionFailed carries the raw existing item by default") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .put(table, Score("alice", 99))
                        .where(Score.score === 0)
                        .execute(interpreter)
                        .either
          } yield assert(result)(conditionFailedWithItem(Some(existingItem)))
        }
      },
      test("update.where: ConditionFailed carries the raw existing item by default") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(99))
                        .where(Score.score === 0)
                        .execute(interpreter)
                        .either
          } yield assert(result)(conditionFailedWithItem(Some(existingItem)))
        }
      },
      test("deleteFrom.where: ConditionFailed carries the raw existing item by default") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .deleteFrom[Score](table)(Score.id.partitionKey === "alice")
                        .where(Score.score === 0)
                        .execute(interpreter)
                        .either
          } yield assert(result)(conditionFailedWithItem(Some(existingItem)))
        }
      },
      test("withoutItemOnConditionFailure: ConditionFailed, no item") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .put(table, Score("alice", 99))
                        .where(Score.score === 0)
                        .withoutItemOnConditionFailure
                        .execute(interpreter)
                        .either
          } yield assert(result)(conditionFailedWithItem(None))
        }
      },
      test("inside a transaction: the failing action's cancellation reason carries its item by default") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <-
              interpreter
                .run(
                  DynamoDBQuery.transactWriteItems(DdbExprApi.put(table, Score("alice", 99)).where(Score.score === 0))
                )
                .either
          } yield assert(result)(
            isLeft(
              isSubtype[DynamoDBError.TransactionCancelled](
                hasField[DynamoDBError.TransactionCancelled, Option[Item]](
                  "reasons(0).item",
                  _.reasons(0).item,
                  isSome(equalTo(existingItem))
                )
              )
            )
          )
        }
      },
      test("inside a transaction, withoutItemOnConditionFailure: the cancellation reason has no item") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <-
              interpreter
                .run(
                  DynamoDBQuery.transactWriteItems(
                    DdbExprApi.put(table, Score("alice", 99)).where(Score.score === 0).withoutItemOnConditionFailure
                  )
                )
                .either
          } yield assert(result)(
            isLeft(
              isSubtype[DynamoDBError.TransactionCancelled](
                hasField[DynamoDBError.TransactionCancelled, Option[Item]](
                  "reasons(0).item",
                  _.reasons(0).item,
                  isNone
                )
              )
            )
          )
        }
      },
      test("condition holds: succeeds with ()") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(99))
                        .where(Score.score === 42)
                        .execute(interpreter)
          } yield assertTrue(result == ())
        }
      },
      test("other failures pass through untranslated (missing table on a conditional write)") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val missing = DdbExprApi.Table[Score](tableName + "-missing")
          for {
            result <- DdbExprApi.put(missing, Score("alice", 99)).where(Score.score === 0).execute(interpreter).either
          } yield assert(result)(isLeft(isSubtype[ResourceNotFoundException](anything)))
        }
      },
      test("compile time: .where is still rejected on reads") {
        for {
          whereOnRead <- typeCheck(
                           "DdbExprApi.get[Score](DdbExprApi.Table[Score](\"t\"))(Score.id.partitionKey === \"a\")" +
                             ".where(null.asInstanceOf[ConditionExpression[Score]])"
                         )
        } yield assert(whereOnRead)(
          isLeft(containsString("only supports conditions expressions on put, update and delete"))
        )
      }
    )

  private type Returned = Option[Either[DynamoDBError.DecodingError, Score]]

  // .returning(...) asks DynamoDB for an item back, and the type says so: None = nothing returned,
  // Left = it didn't decode.
  private val returningTests: Spec[DynamoDBEnv, Throwable] =
    suite("returning: the returned item is part of the type")(
      test("put.returning(AllOld) over an existing item: Some(Right(old))") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table                   = DdbExprApi.Table[Score](tableName)
          val put: zio.Task[Returned] =
            DdbExprApi.put(table, Score("alice", 99)).returning(ReturnValues.AllOld).execute(interpreter)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- put
          } yield assertTrue(result.contains(Right(Score("alice", 42))))
        }
      },
      test("put.returning(AllOld) with no existing item: None") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            result <- DdbExprApi.put(table, Score("alice", 99)).returning(ReturnValues.AllOld).execute(interpreter)
          } yield assertTrue(result.isEmpty)
        }
      },
      test("update.returning(AllNew): Some(Right(new))") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            result <- DdbExprApi
                        .update[Score](table)(Score.id.partitionKey === "alice")(Score.score.set(99))
                        .returning(ReturnValues.AllNew)
                        .execute(interpreter)
          } yield assertTrue(result.contains(Right(Score("alice", 99))))
        }
      },
      test("a returned item that doesn't decode is a Left, not silently None") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Score](tableName)
          for {
            _      <- interpreter.run(DynamoDBQuery.putItem(tableName, Item("id" -> "alice", "score" -> "not-a-number")))
            result <- DdbExprApi.put(table, Score("alice", 99)).returning(ReturnValues.AllOld).execute(interpreter)
          } yield assert(result)(isSome(isLeft(isSubtype[DynamoDBError.DecodingError](anything))))
        }
      },
      test("conditional + returning: condition holds -> Some(Right(old)); fails -> ConditionFailed in F") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table                                    = DdbExprApi.Table[Score](tableName)
          def write(expected: Int): zio.Task[Returned] =
            DdbExprApi
              .put(table, Score("alice", 99))
              .where(Score.score === expected)
              .returning(ReturnValues.AllOld)
              .execute(interpreter)
          for {
            _     <- interpreter.run(DdbExprApi.put(table, Score("alice", 42)))
            holds <- write(42)
            fails <- write(42).either
          } yield assertTrue(holds.contains(Right(Score("alice", 42)))) &&
            assert(fails)(isLeft(isSubtype[DynamoDBError.ConditionFailed](anything)))
        }
      }
    )

  def spec =
    suite("DdbExprApi IT")(
      suite("ZIO interpreter")(
        putGetTests,
        batchWriteTests,
        compoundKeyTests,
        conditionExprTests,
        enumFilterTests,
        queryTests,
        scanTests,
        updateTests,
        deleteTests,
        nativeSetTests,
        configuredTableTests,
        opticOverrideTests,
        conditionalWriteTests,
        returningTests
      )
        .provideSome[DynamoDbAsyncClient](envLayer),
      suite("Direct interpreter")(
        putGetTests,
        batchWriteTests,
        compoundKeyTests,
        conditionExprTests,
        enumFilterTests,
        queryTests,
        scanTests,
        updateTests,
        deleteTests,
        nativeSetTests,
        configuredTableTests,
        opticOverrideTests,
        conditionalWriteTests,
        returningTests
      )
        .provideSome[DynamoDbAsyncClient](directEnvLayer)
    ) @@
      TestAspect.sequential
}
