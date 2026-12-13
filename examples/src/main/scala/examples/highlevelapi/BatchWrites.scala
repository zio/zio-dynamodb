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

import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.{ Batch, DynamoDBQuery }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.dsl._

/**
 * High-Level `put` / `deleteFrom` in a `batchWrite`. Each write goes through the table's codec - so the renamed key
 * field below (`customer_id`) is used for both puts and deletes, where a hand-written `PrimaryKey("id" -> ...)` would
 * silently delete nothing. Whatever is left over comes back as your own customers or ids, ready for the same call
 * again. Only plain puts and deletes compile here - no `.where`, `.returning` or update.
 */
object BatchWrites {

  final case class Customer(id: String, name: String)

  object Customer extends CompanionOptics[Customer] {
    implicit val schema: Schema[Customer] = Schema.derived

    val id: Lens[Customer, String]   = $(_.id)
    val name: Lens[Customer, String] = $(_.name)
  }

  val customerTable: Table[Customer] =
    Table(
      "customers",
      Customer.schema.deriving(DynamoDBCodecDeriver).modifier(Customer.id, Modifier.rename("customer_id")).derive
    )

  val customers: List[Customer] = List(Customer("c1", "Ada"), Customer("c2", "Grace"))

  def putCustomers(customers: Iterable[Customer]): DynamoDBQuery[Any, Batch.ValueWriteResult[Customer]] =
    DynamoDBQuery.batchWrite(customers)(c => put(customerTable, c)) // max 25 per batch

  def deleteCustomers(ids: Iterable[String]): DynamoDBQuery[Any, Batch.ValueWriteResult[String]] =
    DynamoDBQuery.batchWrite(ids)(id => deleteFrom(customerTable)(Customer.id.partitionKey === id))

  // The values to send again: those not written yet, and on Failed those not confirmed (they may have been written).
  def leftOver[A](result: Batch.ValueWriteResult[A]): Chunk[A] =
    result.outcome match {
      case Batch.BatchOutcome.Complete                     => Chunk.empty
      case Batch.BatchOutcome.Incomplete(unprocessed)      => unprocessed
      case Batch.BatchOutcome.Failed(_, outstanding, _, _) => outstanding
    }
}
