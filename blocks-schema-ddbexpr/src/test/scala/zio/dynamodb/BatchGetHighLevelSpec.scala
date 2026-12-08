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

import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._

object BatchGetHighLevelSpec extends ZIOSpecDefault {

  final case class Customer(id: String, name: String)
  object Customer extends CompanionOptics[Customer] {
    implicit val schema: Schema[Customer] = Schema.derived
    val id: Lens[Customer, String]        = $(_.id)
    val name: Lens[Customer, String]      = $(_.name)
  }

  private val customers = DdbExprApi.Table[Customer]("customers")

  def spec = suite("batch gets with the High-Level API")(
    test("a High-Level get doesn't compile in batchGetItem: the batch returns raw items, not decoded ones") {
      for {
        inBatch <-
          typeCheck("DynamoDBQuery.batchGetItem(List(\"c1\"))(id => get(customers)(Customer.id.partitionKey === id))")
        // control: the get compiles on its own, so the callback type is what rejects it
        alone   <- typeCheck("get(customers)(Customer.id.partitionKey === \"c1\")")
      } yield assert(inBatch)(isLeft(containsString("GetItem"))) && assertTrue(alone.isRight)
    }
  )
}
