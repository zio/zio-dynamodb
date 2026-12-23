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

package examples

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.DirectInterpreter
import zio.dynamodb.blocks.schema.ddbexpr.dsl._

/**
 * Direct-style version of the CRUD walkthrough - see `CrudWalkthroughZio.scala` for the ZIO
 * version of the same queries. `run` returns each query's result as a plain value and throws
 * if the query fails. Needs JDK 21+.
 */
object CrudWalkthroughDirect {

  case class Ticket(id: String, tags: Set[String], watchers: Option[List[String]])

  object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket] = Schema.derived

    val id: Lens[Ticket, String]        = $(_.id)
    val tags: Lens[Ticket, Set[String]] = $(_.tags)

    def watcherAt(i: Int): Optional[Ticket, String] = $(_.watchers.when[Some[List[String]]].value.at(i))
  }

  val tickets: Table[Ticket] = Table[Ticket]("tickets")

  def main(args: Array[String]): Unit = {
    val client = DynamoDbClient.builder().build()
    try {
      val ddb = DirectInterpreter.fromClient(client)

      ddb.run(put(tickets, Ticket("t1", Set("urgent"), Some(List("alice", "bob")))))

      // Add a tag and remove a watcher, in one update call.
      ddb.run(
        update(tickets)(Ticket.id.partitionKey === "t1")(
          Ticket.tags.addSet(Set("reviewed")) + Ticket.watcherAt(0).remove
        )
      )

      val watched = ddb.run(scan(tickets, limit = 20).filter(Ticket.watcherAt(0).attributeExists))
      println(watched)
    } finally client.close()
  }
}
