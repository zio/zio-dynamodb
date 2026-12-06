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

import scala.util.Try
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnencodableValue
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.blocks.schema.ddbexpr.dsl._
import zio.test._
import zio.test.Assertion._

// A value that can't be stored (NaN, an infinite number, a codec that throws) fails the query in F, like any other
// problem with how it was built: every query below is built outside an effect, so building it must not throw.
object DdbExprUnencodableValueSpec extends ZIOSpecDefault {

  final case class Measure(
    id: String,
    at: Double,
    value: Double,
    ratio: Float,
    values: Set[Double],
    history: List[Double],
    label: String
  )
  object Measure extends CompanionOptics[Measure] {
    implicit val schema: Schema[Measure]     = Schema.derived
    val id: Lens[Measure, String]            = $(_.id)
    val at: Lens[Measure, Double]            = $(_.at)
    val value: Lens[Measure, Double]         = $(_.value)
    val ratio: Lens[Measure, Float]          = $(_.ratio)
    val values: Lens[Measure, Set[Double]]   = $(_.values)
    val history: Lens[Measure, List[Double]] = $(_.history)
    val label: Lens[Measure, String]         = $(_.label)
  }

  private val measures = Table[Measure]("measures")
  private val valid    = Measure("m", 1.0, 2.0, 0.5f, Set(1.0), List(1.0), "ok")
  private val key      = Measure.id.partitionKey === "m" && Measure.at.sortKey === 1.0

  // A field codec that can't encode "x", standing in for any hand-written codec that throws.
  private val throwing: DynamoDBCodec[String] = new DynamoDBCodec[String] {
    def encoder: Encoder[String] = s =>
      if (s == "x") throw new IllegalStateException(s"can't encode '$s'")
      else ToAttributeValue[String].toAttributeValue(s)
    def decoder: Decoder[String] = av => FromAttributeValue[String].fromAttributeValue(av)
  }
  private val labelThrows                     =
    Table("measures", Measure.schema.deriving(DynamoDBCodecDeriver).instance(Measure.label, throwing).derive)

  private val nan = "DynamoDB numbers can't be NaN or infinite; got NaN"

  private def failsUnencodable(q: DynamoDBQuery[_, _], fragments: String*) =
    assert(Try(DummyIOInterpreter.run(q).unsafeRun()).toEither)(
      isLeft(
        hasProblem[UnencodableValue](
          hasField("message", _.message, fragments.map(containsString).reduce(_ && _))
        )
      )
    )

  // Built at the top level, outside any effect.
  private val putNaN            = put(measures, valid.copy(value = Double.NaN))
  private val putInfiniteFloat  = put(measures, valid.copy(ratio = Float.PositiveInfinity))
  private val putNaNInSet       = put(measures, valid.copy(values = Set(Double.NaN)))
  private val putNaNInList      = put(measures, valid.copy(history = List(Double.NegativeInfinity)))
  private val whereNaN          = put(measures, valid).where(Measure.value === Double.NaN)
  private val filterInfinity    = scan(measures, 10).filter(Measure.value > Double.PositiveInfinity)
  private val betweenNaN        = scan(measures, 10).filter(Measure.value.between(Double.NaN, 1.0))
  private val inNaN             = scan(measures, 10).filter(Measure.value.in(1.0, Double.NaN))
  private val containsNaN       = scan(measures, 10).filter(Measure.values.containsElement(Double.NaN))
  private val setNaN            = update(measures)(key)(Measure.value.set(Double.NaN))
  private val incrementInfinity = update(measures)(key)(Measure.value.increment(Double.PositiveInfinity))
  private val appendNaN         = update(measures)(key)(Measure.history.appendList(List(Double.NaN)))
  private val addSetNaN         = update(measures)(key)(Measure.values.addSet(Set(Double.NaN)))
  private val getNaNKey         = get(measures)(Measure.id.partitionKey === "m" && Measure.at.sortKey === Double.NaN)
  private val queryNaNKey       =
    query(measures, 10).whereKey(Measure.id.partitionKey === "m" && Measure.at.sortKey > Double.NaN)
  private val deleteNaNKey      =
    deleteFrom(measures)(Measure.id.partitionKey === "m" && Measure.at.sortKey === Double.NaN)

  def spec = suite("a value that can't be stored fails in F with UnencodableValue")(
    suite("put")(
      test("a NaN field, naming the problem") {
        failsUnencodable(putNaN, "the item can't be stored", nan)
      },
      test("an infinite Float, a NaN in a Set and an infinity in a List") {
        failsUnencodable(putInfiniteFloat, "got Infinity") &&
        failsUnencodable(putNaNInSet, nan) &&
        failsUnencodable(putNaNInList, "got -Infinity")
      },
      test("a field codec that throws") {
        failsUnencodable(put(labelThrows, valid.copy(label = "x")), "the item can't be stored", "can't encode 'x'")
      }
    ),
    suite("conditions and filters, naming the field")(
      test("=== / > literals") {
        failsUnencodable(whereNaN, "'value'", nan) &&
        failsUnencodable(filterInfinity, "'value'", "got Infinity")
      },
      test("both bounds of between") {
        val q = scan(measures, 10).filter(Measure.value.between(Double.NaN, Double.PositiveInfinity))
        assert(Try(DummyIOInterpreter.run(q.toQuery).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField(
                "message",
                (e: Throwable) => e.getMessage,
                containsString("got NaN") && containsString("got Infinity")
              )
          )
        )
      },
      test("every value of in") {
        val q = scan(measures, 10).filter(Measure.value.in(Double.NaN, 1.0, Double.NegativeInfinity))
        assert(Try(DummyIOInterpreter.run(q.toQuery).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField(
                "message",
                (e: Throwable) => e.getMessage,
                containsString("got NaN") && containsString("got -Infinity")
              )
          )
        )
      },
      test("between, in and containsElement") {
        failsUnencodable(betweenNaN, "'value'", nan) &&
        failsUnencodable(inNaN, "'value'", nan) &&
        failsUnencodable(containsNaN, "'values'", nan)
      },
      test("a field codec that throws") {
        failsUnencodable(put(labelThrows, valid).where(Measure.label === "x"), "'label'", "can't encode 'x'")
      }
    ),
    suite("updates, naming the field")(
      test("set, increment, appendList and addSet") {
        failsUnencodable(setNaN, "'value'", nan) &&
        failsUnencodable(incrementInfinity, "'value'", "got Infinity") &&
        failsUnencodable(appendNaN, "'history'", nan) &&
        failsUnencodable(addSetNaN, "'values'", nan)
      },
      test("every element of appendList and prependList") {
        def failsOnTwo(q: DynamoDBQuery[_, _]) =
          assert(Try(DummyIOInterpreter.run(q).unsafeRun()).toEither)(
            isLeft(
              hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
                hasField(
                  "message",
                  (e: Throwable) => e.getMessage,
                  containsString("got NaN") && containsString("got Infinity")
                )
            )
          )
        failsOnTwo(update(measures)(key)(Measure.history.appendList(List(Double.NaN, 1.0, Double.PositiveInfinity)))) &&
        failsOnTwo(update(measures)(key)(Measure.history.prependList(List(Double.NaN, 1.0, Double.PositiveInfinity))))
      },
      test("a field codec that throws") {
        failsUnencodable(update(labelThrows)(key)(Measure.label.set("x")), "'label'", "can't encode 'x'")
      }
    ),
    suite("key values")(
      test("a conditionCheck run on its own reports its unencodable value too") {
        val check = conditionCheck(measures)(key)(Measure.value === Double.NaN)
        assert(Try(DummyIOInterpreter.run(check).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(
              classOf[DynamoDBError.QueryBuilderError.InvalidTransaction],
              classOf[UnencodableValue]
            )
          )
        )
      },
      test("an update whose key fails still reports its action's problems") {
        val q = update(measures)(Measure.id.partitionKey === "m" && Measure.at.sortKey === Double.NaN)(
          Measure.value.set(Double.PositiveInfinity)
        )
        assert(Try(DummyIOInterpreter.run(q).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField(
                "message",
                (e: Throwable) => e.getMessage,
                containsString("key 'at'") && containsString("'value'")
              )
          )
        )
      },
      test("an update whose key fails still reports a .where condition's problems, through .returning") {
        val q = update(measures)(Measure.id.partitionKey === "m" && Measure.at.sortKey === Double.NaN)(
          Measure.value.set(Double.PositiveInfinity)
        ).where(Measure.value === Double.NegativeInfinity).returning(ReturnValues.AllNew)
        assert(Try(DummyIOInterpreter.run(q).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField("message", (e: Throwable) => e.getMessage, containsString("got -Infinity"))
          )
        )
      },
      test("a conditionCheck whose key fails still reports its condition's problems") {
        val check = conditionCheck(measures)(Measure.id.partitionKey === "m" && Measure.at.sortKey === Double.NaN)(
          Measure.value === Double.NaN
        )
        assert(Try(DummyIOInterpreter.run(DynamoDBQuery.transactWriteItems(check)).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField(
                "message",
                (e: Throwable) => e.getMessage,
                containsString("key 'at'") && containsString("'value'")
              )
          )
        )
      },
      test("get, query and deleteFrom, naming the key") {
        failsUnencodable(getNaNKey, "the value for key 'at' can't be stored", nan) &&
        failsUnencodable(queryNaNKey, "'at'", nan) &&
        failsUnencodable(deleteNaNKey, "'at'", nan)
      }
    ),
    suite("a key reports every component that can't be stored")(
      test("both parts of a composite key") {
        val q = get(labelThrows)(Measure.label.partitionKey === "x" && Measure.at.sortKey === Double.NaN)
        assert(Try(DummyIOInterpreter.run(q).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]))
        )
      },
      test("a partition key and a sort key range") {
        val q = query(labelThrows, 10).whereKey(Measure.label.partitionKey === "x" && Measure.at.sortKey > Double.NaN)
        assert(Try(DummyIOInterpreter.run(q.toQuery).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]))
        )
      },
      test("both bounds of between") {
        val q = query(measures, 10).whereKey(
          Measure.id.partitionKey === "m" && Measure.at.sortKey.between(Double.NaN, Double.PositiveInfinity)
        )
        assert(Try(DummyIOInterpreter.run(q.toQuery).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]) &&
              hasField(
                "message",
                (e: Throwable) => e.getMessage,
                containsString("got NaN") && containsString("got Infinity")
              )
          )
        )
      }
    ),
    suite("inside a batch or a transaction, with every item's problem kept")(
      test("batchWriteItem") {
        val batch =
          DynamoDBQuery.batchWriteItem(List(Double.NaN, 1.0, Double.PositiveInfinity))(v =>
            put(measures, valid.copy(value = v))
          )
        assert(Try(DummyIOInterpreter.run(batch).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]))
        )
      },
      test("transactWriteItems") {
        val tx = DynamoDBQuery.transactWriteItems(put(measures, valid), setNaN, putNaN)
        assert(Try(DummyIOInterpreter.run(tx).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[UnencodableValue], classOf[UnencodableValue]))
        )
      }
    )
  )
}
