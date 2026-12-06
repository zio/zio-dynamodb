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

import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.ZIO
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema, Traversal }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprInterpreter, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.dsl._
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.test._
import zio.test.Assertion._

/**
 * A `Table` built from a codec with optic-addressed overrides: conditions, key conditions and
 * updates resolve their paths and encode their literals with that codec, so they match what `put`
 * stores. A hand-written top-level codec still encodes and decodes whole items, but expressions
 * on a path fail in the effect.
 */
object TableCodecSpec extends ZIOSpecDefault {

  final case class Sensor(name: String, unit: String)
  object Sensor { implicit val schema: Schema[Sensor] = Schema.derived }

  final case class Reading(id: String, sensor: Sensor, celsius: Int)
  object Reading extends CompanionOptics[Reading] {
    implicit val schema: Schema[Reading]  = Schema.derived
    val id: Lens[Reading, String]         = $(_.id)
    val sensorName: Lens[Reading, String] = $(_.sensor.name)
    val celsius: Lens[Reading, Int]       = $(_.celsius)
  }

  private val reading = Reading("r-1", Sensor("probe", "C"), 21)

  final case class Tagged(id: String, tags: List[String], counts: Map[String, Int])
  object Tagged extends CompanionOptics[Tagged] {
    implicit val schema: Schema[Tagged]        = Schema.derived
    val id: Lens[Tagged, String]               = $(_.id)
    val tags: Lens[Tagged, List[String]]       = $(_.tags)
    val eachTag: Traversal[Tagged, String]     = $(_.tags.each)
    val counts: Lens[Tagged, Map[String, Int]] = $(_.counts)
    val eachCount: Traversal[Tagged, Int]      = $(_.counts.eachValue)
  }

  // Stores the list as one comma-separated string, so it has no list index on the wire.
  private val tagsAsCsv: DynamoDBCodec[List[String]] = new DynamoDBCodec[List[String]] {
    def encoder: Encoder[List[String]] = xs => ToAttributeValue[String].toAttributeValue(xs.mkString(","))
    def decoder: Decoder[List[String]] =
      av => FromAttributeValue[String].fromAttributeValue(av).map(_.split(',').toList)
  }

  private val tagged =
    Table("tagged", Tagged.schema.deriving(DynamoDBCodecDeriver).instance(Tagged.tags, tagsAsCsv).derive)

  private val notAList  = "is not stored as a list"
  private val traversal = "traversal"

  private val intAsString: DynamoDBCodec[Int] = new DynamoDBCodec[Int] {
    def encoder: Encoder[Int] = i => ToAttributeValue[String].toAttributeValue(i.toString)
    def decoder: Decoder[Int] = av => FromAttributeValue[String].fromAttributeValue(av).map(_.toInt)
  }

  private val upper: DynamoDBCodec[String] = new DynamoDBCodec[String] {
    def encoder: Encoder[String] = s => ToAttributeValue[String].toAttributeValue(s.toUpperCase)
    def decoder: Decoder[String] = av => FromAttributeValue[String].fromAttributeValue(av)
  }

  private val overridden: DynamoDBCodec[Reading] =
    Reading.schema
      .deriving(DynamoDBCodecDeriver)
      .modifier(Reading.sensorName, Modifier.rename("sn"))
      .instance(Reading.celsius, intAsString)
      .instance(Reading.id, upper)
      .derive

  private val readings = Table("readings", overridden)

  // Not derived by DynamoDBCodecDeriver, so it has no path structure to navigate.
  private val handWritten: DynamoDBCodec[Reading] = {
    val derived = Reading.schema.deriving(DynamoDBCodecDeriver).derive
    new DynamoDBCodec[Reading] {
      def encoder: Encoder[Reading] = derived.encoder
      def decoder: Decoder[Reading] = derived.decoder
    }
  }

  private val handWrittenReadings = Table("readings", handWritten)

  private def condition(expr: zio.dynamodb.blocks.schema.ddbexpr.DdbExpr[Reading, Boolean]) =
    DdbExprInterpreter.toConditionExpression(expr, overridden)

  private def run[A](q: DynamoDBQuery[_, A]) = ZIO.attempt(DummyIOInterpreter.run(q).unsafeRun())

  private val notDerived = "not derived by DynamoDBCodecDeriver"

  def spec = suite("Table built from a codec")(
    suite("optic overrides reach expressions")(
      test("a renamed nested field: the condition path matches the stored item") {
        val stored = overridden.toItem(reading).map.get("sensor")
        assert(stored)(
          isSome(
            isSubtype[AttributeValue.Map](hasField("keys", _.value.keySet.map(_.value), equalTo(Set("sn", "unit"))))
          )
        ) &&
        assert(condition(Reading.sensorName === "probe"))(
          isRight(
            isSubtype[ConditionExpression.Equals[Reading]](
              hasField(
                "left",
                _.left,
                equalTo(
                  ConditionExpression.Operand.ProjectionExpressionOperand(
                    ProjectionExpression.MapElement(
                      ProjectionExpression.MapElement(ProjectionExpression.Root, "sensor"),
                      "sn"
                    )
                  ): ConditionExpression.Operand[Reading, Any]
                )
              )
            )
          )
        )
      },
      test("a field with an instance override: the condition literal is encoded with that codec") {
        assertTrue(overridden.toItem(reading).map.get("celsius").contains(AttributeValue.String("21"))) &&
        assert(condition(Reading.celsius === 21))(
          isRight(
            isSubtype[ConditionExpression.Equals[Reading]](
              hasField(
                "right",
                _.right,
                equalTo(
                  ConditionExpression.Operand
                    .ValueOperand(AttributeValue.String("21")): ConditionExpression.Operand[Reading, Any]
                )
              )
            )
          )
        )
      },
      test("an update writes the overridden field with its codec") {
        assert(DdbUpdateExprInterpreter.toAction(Reading.celsius.set(30), overridden))(
          isSubtype[UpdateExpression.Action.SetAction[Reading, Any]](
            hasField(
              "operand",
              _.operand,
              equalTo(
                UpdateExpression.SetOperand.ValueOperand(AttributeValue.String("30")): UpdateExpression.SetOperand[Any]
              )
            )
          )
        )
      },
      test("a key condition encodes the key value with the key field's codec") {
        assert(get(readings)(Reading.id.partitionKey === "r-1"))(
          isSubtype[DynamoDBQuery.Map[_, _]](
            hasField(
              "query",
              _.query,
              isSubtype[DynamoDBQuery.GetItem](hasField("key", _.key, equalTo(PrimaryKey("id" -> "R-1"))))
            )
          )
        )
      }
    ),
    suite("removing a list element by index")(
      test("works on a list field") {
        val q = update(Table[Tagged]("tagged"))(Tagged.id.partitionKey === "t-1")(Tagged.tags.remove(0))
        assertZIO(run(q.toQuery).either)(isRight(anything))
      },
      test("a field whose codec doesn't store a list builds, then fails in the effect") {
        val q = update(tagged)(Tagged.id.partitionKey === "t-1")(Tagged.tags.remove(0))
        assertZIO(run(q.toQuery).either)(isLeft(hasMessage(containsString(notAList))))
      }
    ),
    suite("a traversal has no single attribute path")(
      test("over list elements: a filter builds, then fails in the effect") {
        val q = scan(Table[Tagged]("tagged"), limit = 10).filter(Tagged.eachTag === "x")
        assertZIO(run(q.toQuery).either)(isLeft(hasMessage(containsString(traversal))))
      },
      test("over map values: an update builds, then fails in the effect") {
        val q = update(Table[Tagged]("tagged"))(Tagged.id.partitionKey === "t-1")(Tagged.eachCount.set(0))
        assertZIO(run(q.toQuery).either)(isLeft(hasMessage(containsString(traversal))))
      }
    ),
    suite("a hand-written top-level codec")(
      test("whole items still encode and decode") {
        assert(handWrittenReadings.decode(handWrittenReadings.encode(reading)))(isRight(equalTo(reading)))
      },
      test("a put with a codec that doesn't encode to a map builds, then fails in the effect") {
        assertZIO(run(put(Table[Int]("ints"), 1)).either)(
          isLeft(
            hasProblem[DynamoDBError.QueryBuilderError.UnencodableValue](
              hasField("message", _.message, containsString("doesn't encode an item"))
            )
          )
        )
      },
      test("a put builds and runs") {
        assertZIO(run(put(handWrittenReadings, reading)).either)(isRight(anything))
      },
      test("a key condition builds, then fails in the effect") {
        val q = get(handWrittenReadings)(Reading.id.partitionKey === "r-1")
        assertZIO(run(q).either)(isLeft(hasMessage(containsString(notDerived))))
      },
      test("a filter builds, then fails in the effect") {
        val q = scan(handWrittenReadings, limit = 10).filter(Reading.celsius > 20)
        assertZIO(run(q.toQuery).either)(isLeft(hasMessage(containsString(notDerived))))
      },
      test("an update builds, then fails in the effect") {
        val q = update(handWrittenReadings)(Reading.id.partitionKey === "r-1")(Reading.celsius.set(30))
        assertZIO(run(q.toQuery).either)(isLeft(hasMessage(containsString(notDerived))))
      },
      test("every invalid path in a condition is reported, on both sides of && and ||") {
        val q = scan(handWrittenReadings, limit = 10).filter(
          (Reading.id.attributeExists && Reading.celsius.between(1, 2)) || Reading.sensorName.in("a", "b")
        )
        assertZIO(run(q.toQuery).either)(
          isLeft(
            hasProblemKinds(
              classOf[DynamoDBError.QueryBuilderError.InvalidPath],
              classOf[DynamoDBError.QueryBuilderError.InvalidPath],
              classOf[DynamoDBError.QueryBuilderError.InvalidPath]
            )
          )
        )
      },
      test("a set from one invalid path to another reports both") {
        val action = DdbUpdateExprInterpreter.toAction(Reading.celsius.set(Reading.celsius), handWritten)
        assert(action)(
          isSubtype[UpdateExpression.Action.Failure[_]](
            hasField[UpdateExpression.Action.Failure[_], List[Class[_]]](
              "problem kinds",
              _.problems.map(_.getClass),
              equalTo(
                List(
                  classOf[DynamoDBError.QueryBuilderError.InvalidPath],
                  classOf[DynamoDBError.QueryBuilderError.InvalidPath]
                )
              )
            )
          )
        )
      },
      test("a comparison between two invalid paths reports both") {
        val q = scan(handWrittenReadings, limit = 10).filter(Reading.id === Reading.sensorName)
        assertZIO(run(q.toQuery).either)(
          isLeft(
            hasProblemKinds(
              classOf[DynamoDBError.QueryBuilderError.InvalidPath],
              classOf[DynamoDBError.QueryBuilderError.InvalidPath]
            )
          )
        )
      }
    )
  )
}
