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

import zio.dynamodb.DynamoDBError.{ ConditionFailed, DecodingError }
import zio.test.Assertion._
import zio.test._

object DynamoDBErrorSpec extends ZIOSpecDefault {

  def spec = suite("DynamoDBError")(
    suite("DecodingError")(
      test("DecodingError single-message factory has message") {
        val e = DecodingError("bad type")
        assertTrue(e.message == "bad type")
      },

      test("DecodingError.causes lists every cause, in order") {
        val e = DecodingError.missingField("a") ++ DecodingError.failure("bad")
        assertTrue(e.causes.toList == List(DecodingError.MissingField("a"), DecodingError.Failure("bad")))
      },
      test("DecodingError.MissingField formats message") {
        val s = DecodingError.MissingField("name")
        assertTrue(s.message == "missing field 'name'")
      },

      test("DecodingError.TypeMismatch formats message") {
        val s = DecodingError.TypeMismatch("age", "Number", "String")
        assertTrue(s.message == "field 'age': expected Number, found String")
      },

      test("DecodingError composed from causes joins messages with semicolons") {
        val e = DecodingError(
          Array[DecodingError.Cause](
            DecodingError.MissingField("id"),
            DecodingError.TypeMismatch("age", "Number", "String")
          )
        )
        assertTrue(e.message == "missing field 'id'; field 'age': expected Number, found String")
      },

      test("DecodingError.++ merges two errors") {
        val a = DecodingError.missingField("id")
        val b = DecodingError.typeMismatch("age", "Number", "String")
        val c = a ++ b
        assertTrue(c.causes.length == 2)
      },
      suite("paths")(
        test("a cause with no path says only what's wrong") {
          assertTrue(
            DecodingError.typeMismatch("Number", "String").message == "expected Number, found String",
            DecodingError.failure("'x' isn't a valid Instant").message == "'x' isn't a valid Instant"
          )
        },
        test("segments added on the way out build a document path, outermost first") {
          val e = DecodingError.typeMismatch("Number", "String").atName("total").atIndex(1).atName("orders")
          assertTrue(
            e.message == "field 'orders[1].total': expected Number, found String",
            e.causes.toList == List(
              DecodingError.TypeMismatch(
                List(
                  DecodingError.PathSegment.Name("orders"),
                  DecodingError.PathSegment.Index(1),
                  DecodingError.PathSegment.Name("total")
                ),
                "Number",
                "String"
              )
            )
          )
        },
        test("a missing field's path ends with its name") {
          assertTrue(DecodingError.missingField("city").atName("address").message == "missing field 'address.city'")
        },
        test("a free-text failure gets the path too") {
          assertTrue(
            DecodingError.failure("unknown enum value 'Shipped'").atName("status").message ==
              "field 'status': unknown enum value 'Shipped'"
          )
        },
        test("every cause gets the segment") {
          val e = (DecodingError.missingField("city") ++ DecodingError.typeMismatch("street", "String", "Number"))
            .atName("address")
          assertTrue(e.message == "missing field 'address.city'; field 'address.street': expected String, found Number")
        },
        test("a name containing . or [ is quoted, so the path stays unambiguous") {
          assertTrue(
            DecodingError.typeMismatch("Number", "String").atName("a.b").atName("tags").message ==
              "field 'tags.\"a.b\"': expected Number, found String",
            DecodingError.typeMismatch("Number", "String").atName("x[0]").message ==
              "field '\"x[0]\"': expected Number, found String"
          )
        },
        test("an empty name, or one containing a quote, is quoted too, with quote and backslash escaped") {
          def at(name: String) = DecodingError.missingField(name).atName("tags").message
          assertTrue(
            at("") == "missing field 'tags.\"\"'",
            at("say \"hi\"") == "missing field 'tags.\"say \\\"hi\\\"\"'",
            at("a\\b.c") == "missing field 'tags.\"a\\\\b.c\"'",
            at("a\\b") == "missing field 'tags.a\\b'"
          )
        },
        test("the old constructors still build a one-step path") {
          assertTrue(
            DecodingError.MissingField("id") == DecodingError.MissingField(List(DecodingError.PathSegment.Name("id"))),
            DecodingError.Failure("bad") == DecodingError.Failure(Nil, "bad")
          )
        }
      )
    ),
    test("is a RuntimeException, so `case e: Exception` handlers catch it") {
      val e: Throwable = ConditionFailed("The conditional request failed", None)
      assert(e)(isSubtype[RuntimeException](anything)) && assertTrue(e.getStackTrace.isEmpty)
    }
  )
}
