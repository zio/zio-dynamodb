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

import zio.blocks.schema.Schema
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.ProjectionExpression.$
import zio.test._

// A sealed trait whose fields are declared on the traits (`id` on every case, `amount` on the `Billed` cases). The
// High-Level API's optic shortcuts (`.partitionKey`, `===`) aren't offered for a field declared on a trait, so a model
// like this uses the Low-Level API with its derived codec. By default each case is stored under its own name, so a
// filter names the case (`BilledMonthly.amount`) and matching every `Billed` case needs an explicit `||`.
object OopModelWithAbstractFieldsSpec extends ZIOSpecDefault {

  sealed trait Invoice { def id: Int }
  object Invoice       {
    implicit val schema: Schema[Invoice] = Schema.derived
  }

  sealed trait Billed extends Invoice { def amount: Double }

  case class BilledMonthly(id: Int, amount: Double, month: Int) extends Billed
  object BilledMonthly {
    implicit val schema: Schema[BilledMonthly] = Schema.derived
  }

  case class BilledYearly(id: Int, amount: Double, year: Int) extends Billed
  object BilledYearly {
    implicit val schema: Schema[BilledYearly] = Schema.derived
  }

  case class Prebilled(id: Int, count: Int) extends Invoice
  object Prebilled {
    implicit val schema: Schema[Prebilled] = Schema.derived
  }

  def spec = suite("OO model with fields declared on traits — Low-Level API")(
    test("A -> Item -> A round-trips via the derived codec") {
      val codec: DynamoDBCodec[Invoice] = Schema[Invoice].deriving(DynamoDBCodecDeriver).derive
      val original: Invoice             = BilledMonthly(1, 42.0, 3)

      val item = codec.toItem(original)
      val back = codec.fromItem(item)
      assertTrue(back == Right(original))
    },
    test("a filter for one concrete case names the case wrapper explicitly — LL API path, not an optic") {
      val codec: DynamoDBCodec[Invoice] = Schema[Invoice].deriving(DynamoDBCodecDeriver).derive
      val item                          = codec.toItem(BilledMonthly(1, 42.0, 3))

      // The path names the case the field is stored under.
      val condition: ConditionExpression[Invoice] = $("BilledMonthly.amount") === 42.0

      // Rendering replaces names and values with aliases (#n0, :v0), so match the shape.
      val rendered = condition.render.execute._2
      assertTrue(
        rendered.matches("""\(#n\d+\.#n\d+\) = \(:v\d+\)"""),
        item.map.get("BilledMonthly").isDefined
      )
    },
    test("matching amount across every Billed case needs an explicit, user-written Or") {
      val monthly                                 = $("BilledMonthly.amount") === 42.0
      val yearly                                  = $("BilledYearly.amount") === 42.0
      val condition: ConditionExpression[Invoice] = monthly || yearly

      val rendered = condition.render.execute._2
      assertTrue(
        rendered.matches("""\(\(#n\d+\.#n\d+\) = \(:v\d+\)\) OR \(\(#n\d+\.#n\d+\) = \(:v\d+\)\)"""),
        condition == ConditionExpression.Or(monthly, yearly)
      )
    }
  )
}
