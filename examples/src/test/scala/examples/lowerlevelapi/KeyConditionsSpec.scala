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

package examples.lowerlevelapi

import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.dynamodb.{ DummyIOInterpreter, DynamoDBError, Interpreter }
import zio.dynamodb.ExecuteSyntax._
import zio.test._
import zio.test.Assertion._

object KeyConditionsSpec extends ZIOSpecDefault {

  implicit val interpreter: Interpreter[zio.dynamodb.DummyIO] = DummyIOInterpreter

  def spec = suite("KeyConditions")(
    test("query with a key range condition executes") {
      KeyConditions.queryQuery.execute.map(_ => assertCompletes).unsafeRun()
    },
    test("live failure: .partitionKey on a nested path fails with InvalidPath when run, not at compile time") {
      val result = scala.util.Try(KeyConditions.nestedPathAsKey.execute.unsafeRun()).toEither
      assert(result)(isLeft(hasProblem[DynamoDBError.QueryBuilderError.InvalidPath](anything)))
    }
  )
}
