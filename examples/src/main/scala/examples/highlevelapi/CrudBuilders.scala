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

package examples.highlevelapi

import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.{ DynamoDBError, DynamoDBQuery, Page }
import zio.dynamodb.blocks.schema.ddbexpr.dsl._

/**
 * Every CRUD builder — `put`, `get`, `deleteFrom`, `update`, `query`, `scan`. See
 * `CrudWalkthroughZio`/`CrudWalkthroughCE` for these queries actually run against a table.
 */
object CrudBuilders {

  final case class Ticket(id: String, title: String, done: Boolean, priority: Int)

  object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket] = Schema.derived

    val id: Lens[Ticket, String]    = $(_.id)
    val title: Lens[Ticket, String] = $(_.title)
    val done: Lens[Ticket, Boolean] = $(_.done)
    val priority: Lens[Ticket, Int] = $(_.priority)
  }

  val tickets: Table[Ticket] = Table[Ticket]("tickets")

  val putQuery: DynamoDBQuery[Ticket, Unit] =
    put(tickets, Ticket("t1", "write docs", done = false, priority = 1))

  val putWithCondition: DynamoDBQuery[Ticket, Unit] =
    put(tickets, Ticket("t1", "write docs", done = false, priority = 1)).where(Ticket.id.attributeNotExists)

  val getQuery: DynamoDBQuery[Ticket, Option[Either[DynamoDBError.DecodingError, Ticket]]] =
    get(tickets)(Ticket.id.partitionKey === "t1")

  val deleteQuery: DynamoDBQuery[Ticket, Unit] =
    deleteFrom(tickets)(Ticket.id.partitionKey === "t1")

  val deleteWithCondition: DynamoDBQuery[Ticket, Unit] =
    deleteFrom(tickets)(Ticket.id.partitionKey === "t1").where(Ticket.done === true)

  val updateQuery: DynamoDBQuery[Ticket, Unit] =
    update(tickets)(Ticket.id.partitionKey === "t1")(Ticket.done.set(true))

  val updateWithCondition: DynamoDBQuery[Ticket, Unit] =
    update(tickets)(Ticket.id.partitionKey === "t1")(Ticket.priority.increment(1)).where(Ticket.done === false)

  // The builder is itself a DynamoDBQuery, and request parameters such as sortOrder return the
  // same builder, so they can come anywhere in the chain.
  val queryQuery: DynamoDBQuery[Ticket, Page[Either[DynamoDBError.DecodingError, Ticket]]] =
    query(tickets, limit = 20)
      .whereKey(Ticket.id.partitionKey === "t1")
      .filter(Ticket.priority > 0)
      .sortOrder(ascending = false)

  val scanQuery: DynamoDBQuery[Ticket, Page[Either[DynamoDBError.DecodingError, Ticket]]] =
    scan(tickets, limit = 20).filter(Ticket.done === false)
}
