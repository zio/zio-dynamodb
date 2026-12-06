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

import scala.reflect.ClassTag
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.test.Assertion
import zio.test.Assertion._

object QueryBuilderErrorAssertions {

  /** A `QueryBuilderError` with at least one problem of kind `P` that satisfies `assertion`. */
  def hasProblem[P <: QueryBuilderError.Problem: ClassTag](assertion: Assertion[P]): Assertion[Any] =
    isSubtype[QueryBuilderError](
      hasField[QueryBuilderError, List[QueryBuilderError.Problem]](
        "problems",
        _.problems,
        exists(isSubtype[P](assertion))
      )
    )

  /** A `QueryBuilderError` whose problems, in order, are of these kinds. */
  def hasProblemKinds(kinds: Class[_ <: QueryBuilderError.Problem]*): Assertion[Any] =
    isSubtype[QueryBuilderError](
      hasField[QueryBuilderError, List[Class[_]]]("problem kinds", _.problems.map(_.getClass), equalTo(kinds.toList))
    )
}
