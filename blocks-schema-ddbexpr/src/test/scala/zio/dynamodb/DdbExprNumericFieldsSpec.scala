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
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.UpdateExpression.{ Action, SetOperand }
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.{
  DdbExpr,
  DdbExprApi,
  DdbExprInterpreter,
  DdbKeyExpr,
  DdbKeyExprInterpreter,
  DdbUpdateExpr,
  DdbUpdateExprInterpreter
}
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.ZIO
import zio.test._
import zio.test.Assertion._

// Every type the codec stores as a Number must be accepted by the numeric operators, and every Set of one by the
// set operators: the grammar restates the codec, so each type is checked against the codec's actual encoding too.
object DdbExprNumericFieldsSpec extends ZIOSpecDefault {

  // A wrapper stored boxed (its type is a class), unlike an opaque type.
  final case class Level(value: Byte) extends AnyVal
  object Level { implicit val schema: Schema[Level] = Schema[Byte].transform(Level(_), _.value) }

  final case class Numbers(
    byte: Byte,
    short: Short,
    int: Int,
    long: Long,
    float: Float,
    double: Double,
    bigInt: BigInt,
    bigDecimal: BigDecimal,
    byteSet: Set[Byte],
    shortSet: Set[Short],
    intSet: Set[Int],
    longSet: Set[Long],
    floatSet: Set[Float],
    doubleSet: Set[Double],
    bigIntSet: Set[BigInt],
    bigDecimalSet: Set[BigDecimal],
    text: String,
    flag: Boolean,
    when: java.time.Instant,
    textSet: Set[String],
    intList: List[Int],
    level: Level,
    maybeByte: Option[Byte]
  )
  object Numbers extends CompanionOptics[Numbers] {
    implicit val schema: Schema[Numbers]              = Schema.derived
    val byte: Lens[Numbers, Byte]                     = $(_.byte)
    val short: Lens[Numbers, Short]                   = $(_.short)
    val int: Lens[Numbers, Int]                       = $(_.int)
    val long: Lens[Numbers, Long]                     = $(_.long)
    val float: Lens[Numbers, Float]                   = $(_.float)
    val double: Lens[Numbers, Double]                 = $(_.double)
    val bigInt: Lens[Numbers, BigInt]                 = $(_.bigInt)
    val bigDecimal: Lens[Numbers, BigDecimal]         = $(_.bigDecimal)
    val byteSet: Lens[Numbers, Set[Byte]]             = $(_.byteSet)
    val shortSet: Lens[Numbers, Set[Short]]           = $(_.shortSet)
    val intSet: Lens[Numbers, Set[Int]]               = $(_.intSet)
    val longSet: Lens[Numbers, Set[Long]]             = $(_.longSet)
    val floatSet: Lens[Numbers, Set[Float]]           = $(_.floatSet)
    val doubleSet: Lens[Numbers, Set[Double]]         = $(_.doubleSet)
    val bigIntSet: Lens[Numbers, Set[BigInt]]         = $(_.bigIntSet)
    val bigDecimalSet: Lens[Numbers, Set[BigDecimal]] = $(_.bigDecimalSet)
    val text: Lens[Numbers, String]                   = $(_.text)
    val flag: Lens[Numbers, Boolean]                  = $(_.flag)
    val when: Lens[Numbers, java.time.Instant]        = $(_.when)
    val textSet: Lens[Numbers, Set[String]]           = $(_.textSet)
    val intList: Lens[Numbers, List[Int]]             = $(_.intList)
    val level: Lens[Numbers, Level]                   = $(_.level)
    val maybeByte: Lens[Numbers, Option[Byte]]        = $(_.maybeByte)
  }

  private val codec = Numbers.schema.deriving(DynamoDBCodecDeriver).derive

  // Writes a standalone Byte as a 1-byte Binary, as 2.x did.
  private val legacyByteCodec =
    Numbers.schema.deriving(DynamoDBCodecDeriver.withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteOld)).derive

  private def notStoredAsNumber(operation: String): Assertion[Action[Numbers]] =
    isSubtype[Action.Failure[_]](
      hasField(
        "message",
        _.problems.map(_.message).mkString("; "),
        containsString("'byte' is not stored as a Number") && containsString("Binary") &&
          containsString(s"can't be $operation")
      )
    )

  private val sample = Numbers(
    byte = 1.toByte,
    short = 2.toShort,
    int = 3,
    long = 4L,
    float = 1.5f,
    double = 2.5,
    bigInt = BigInt(7),
    bigDecimal = BigDecimal("9.99"),
    byteSet = Set(1.toByte),
    shortSet = Set(2.toShort),
    intSet = Set(3),
    longSet = Set(4L),
    floatSet = Set(1.5f),
    doubleSet = Set(2.5),
    bigIntSet = Set(BigInt(7)),
    bigDecimalSet = Set(BigDecimal("9.99")),
    text = "t",
    flag = true,
    when = java.time.Instant.EPOCH,
    textSet = Set("t"),
    intList = List(1),
    level = Level(1.toByte),
    maybeByte = Some(1.toByte)
  )

  private val scalarFields = List("byte", "short", "int", "long", "float", "double", "bigInt", "bigDecimal")

  private def num(n: String): AttributeValue                     = AttributeValue.Number(BigDecimal(n))
  private def numSet(n: String): AttributeValue                  = AttributeValue.NumberSet(Set(BigDecimal(n)))
  private def action(u: DdbUpdateExpr[Numbers]): Action[Numbers] = DdbUpdateExprInterpreter.toAction(u, codec)

  private def condition(
    e: DdbExpr[Numbers, Boolean]
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]] =
    DdbExprInterpreter.toConditionExpression(e, codec)

  private def stored(field: String): Option[AttributeValue] =
    codec.encoder(sample) match {
      case AttributeValue.Map(m) => m.get(AttributeValue.String(field))
      case _                     => None
    }

  private def valueOperand(expected: AttributeValue): Assertion[SetOperand[_]] =
    isSubtype[SetOperand.ValueOperand[_]](hasField("value", _.value, equalTo(expected)))

  private def incremented(expected: AttributeValue): Assertion[Action[Numbers]] =
    isSubtype[Action.SetAction[_, _]](
      hasField[Action.SetAction[_, _], SetOperand[_]](
        "operand",
        _.operand,
        isSubtype[SetOperand.Plus[_]](hasField("right", _.right, valueOperand(expected)))
      )
    )

  private def decremented(expected: AttributeValue): Assertion[Action[Numbers]] =
    isSubtype[Action.SetAction[_, _]](
      hasField[Action.SetAction[_, _], SetOperand[_]](
        "operand",
        _.operand,
        isSubtype[SetOperand.Minus[_]](hasField("right", _.right, valueOperand(expected)))
      )
    )

  private def added(expected: AttributeValue): Assertion[Action[Numbers]] =
    isSubtype[Action.AddAction[_]](hasField("value", _.value, equalTo(expected)))

  private def deleted(expected: AttributeValue): Assertion[Action[Numbers]] =
    isSubtype[Action.DeleteAction[_]](hasField("value", _.value, equalTo(expected)))

  private def between(
    lo: AttributeValue,
    hi: AttributeValue
  ): Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]] =
    isRight(
      isSubtype[ConditionExpression.Between[_]](
        hasField[ConditionExpression.Between[_], AttributeValue]("minValue", _.minValue, equalTo(lo)) &&
          hasField[ConditionExpression.Between[_], AttributeValue]("maxValue", _.maxValue, equalTo(hi))
      )
    )

  private def contains(
    expected: AttributeValue
  ): Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]] =
    isRight(isSubtype[ConditionExpression.Contains[_]](hasField("value", _.value, equalTo(expected))))

  private val rejectedByGrammar: Assertion[Either[String, Unit]] = isLeft(
    hasField("lower", _.toLowerCase, containsString("allows"))
  )

  def spec = suite("DdbExpr - every numeric field type in numeric and set operators")(
    test("compile time: increment, between and addSet accept every numeric type (and a Set of each)") {
      ZIO
        .collectAll(
          List(
            typeCheck("Numbers.byte.increment(1.toByte)"),
            typeCheck("Numbers.short.increment(1.toShort)"),
            typeCheck("Numbers.int.increment(1)"),
            typeCheck("Numbers.long.increment(1L)"),
            typeCheck("Numbers.float.increment(1.0f)"),
            typeCheck("Numbers.double.increment(1.0)"),
            typeCheck("Numbers.bigInt.increment(BigInt(1))"),
            typeCheck("Numbers.bigDecimal.increment(BigDecimal(1))"),
            typeCheck("Numbers.byte.between(1.toByte, 2.toByte)"),
            typeCheck("Numbers.short.between(1.toShort, 2.toShort)"),
            typeCheck("Numbers.int.between(1, 2)"),
            typeCheck("Numbers.long.between(1L, 2L)"),
            typeCheck("Numbers.float.between(1.0f, 2.0f)"),
            typeCheck("Numbers.double.between(1.0, 2.0)"),
            typeCheck("Numbers.bigInt.between(BigInt(1), BigInt(2))"),
            typeCheck("Numbers.bigDecimal.between(BigDecimal(1), BigDecimal(2))"),
            typeCheck("Numbers.byteSet.addSet(Set(1.toByte))"),
            typeCheck("Numbers.shortSet.addSet(Set(1.toShort))"),
            typeCheck("Numbers.intSet.addSet(Set(1))"),
            typeCheck("Numbers.longSet.addSet(Set(1L))"),
            typeCheck("Numbers.floatSet.addSet(Set(1.0f))"),
            typeCheck("Numbers.doubleSet.addSet(Set(1.0))"),
            typeCheck("Numbers.bigIntSet.addSet(Set(BigInt(1)))"),
            typeCheck("Numbers.bigDecimalSet.addSet(Set(BigDecimal(1)))")
          )
        )
        .map(results => assert(results)(forall(isRight(anything))))
    },
    test("compile time: numeric and set operators reject non-numeric fields") {
      ZIO
        .collectAll(
          List(
            typeCheck("""Numbers.text.increment("x")"""),
            typeCheck("Numbers.flag.add(true)"),
            typeCheck("Numbers.when.increment(java.time.Instant.EPOCH)"),
            typeCheck("Numbers.flag.between(false, true)"),
            typeCheck("Numbers.int.addSet(1)"),
            typeCheck("Numbers.intList.addSet(List(1))")
          )
        )
        .map(results => assert(results)(forall(rejectedByGrammar)))
    },
    test("the codec stores each numeric type as a Number, and a Set of each as a NumberSet") {
      assert(scalarFields.map(stored))(forall(isSome(isSubtype[AttributeValue.Number](anything)))) &&
      assert(scalarFields.map(f => stored(s"${f}Set")))(forall(isSome(isSubtype[AttributeValue.NumberSet](anything))))
    },
    test("increment encodes the delta as a Number") {
      assert(action(Numbers.byte.increment(1.toByte)))(incremented(num("1"))) &&
      assert(action(Numbers.short.increment(2.toShort)))(incremented(num("2"))) &&
      assert(action(Numbers.int.increment(3)))(incremented(num("3"))) &&
      assert(action(Numbers.long.increment(4L)))(incremented(num("4"))) &&
      assert(action(Numbers.float.increment(1.5f)))(incremented(num("1.5"))) &&
      assert(action(Numbers.double.increment(2.5)))(incremented(num("2.5"))) &&
      assert(action(Numbers.bigInt.increment(BigInt(7))))(incremented(num("7"))) &&
      assert(action(Numbers.bigDecimal.increment(BigDecimal("0.01"))))(incremented(num("0.01")))
    },
    test("decrement encodes the delta as a Number") {
      assert(action(Numbers.byte.decrement(1.toByte)))(decremented(num("1"))) &&
      assert(action(Numbers.short.decrement(2.toShort)))(decremented(num("2"))) &&
      assert(action(Numbers.int.decrement(3)))(decremented(num("3"))) &&
      assert(action(Numbers.long.decrement(4L)))(decremented(num("4"))) &&
      assert(action(Numbers.float.decrement(1.5f)))(decremented(num("1.5"))) &&
      assert(action(Numbers.double.decrement(2.5)))(decremented(num("2.5"))) &&
      assert(action(Numbers.bigInt.decrement(BigInt(7))))(decremented(num("7"))) &&
      assert(action(Numbers.bigDecimal.decrement(BigDecimal("0.01"))))(decremented(num("0.01")))
    },
    test("add encodes the value as a Number") {
      assert(action(Numbers.byte.add(1.toByte)))(added(num("1"))) &&
      assert(action(Numbers.short.add(2.toShort)))(added(num("2"))) &&
      assert(action(Numbers.int.add(3)))(added(num("3"))) &&
      assert(action(Numbers.long.add(4L)))(added(num("4"))) &&
      assert(action(Numbers.float.add(1.5f)))(added(num("1.5"))) &&
      assert(action(Numbers.double.add(2.5)))(added(num("2.5"))) &&
      assert(action(Numbers.bigInt.add(BigInt(7))))(added(num("7"))) &&
      assert(action(Numbers.bigDecimal.add(BigDecimal("2.5"))))(added(num("2.5")))
    },
    test("between encodes both bounds as Numbers") {
      assert(condition(Numbers.byte.between(1.toByte, 5.toByte)))(between(num("1"), num("5"))) &&
      assert(condition(Numbers.short.between(1.toShort, 5.toShort)))(between(num("1"), num("5"))) &&
      assert(condition(Numbers.int.between(1, 5)))(between(num("1"), num("5"))) &&
      assert(condition(Numbers.long.between(1L, 5L)))(between(num("1"), num("5"))) &&
      assert(condition(Numbers.float.between(0.5f, 1.5f)))(between(num("0.5"), num("1.5"))) &&
      assert(condition(Numbers.double.between(0.5, 2.5)))(between(num("0.5"), num("2.5"))) &&
      assert(condition(Numbers.bigInt.between(BigInt(1), BigInt(5))))(between(num("1"), num("5"))) &&
      assert(condition(Numbers.bigDecimal.between(BigDecimal("1"), BigDecimal("9.99"))))(between(num("1"), num("9.99")))
    },
    test("addSet encodes the elements as a NumberSet") {
      assert(action(Numbers.byteSet.addSet(Set(1.toByte))))(added(numSet("1"))) &&
      assert(action(Numbers.shortSet.addSet(Set(2.toShort))))(added(numSet("2"))) &&
      assert(action(Numbers.intSet.addSet(Set(3))))(added(numSet("3"))) &&
      assert(action(Numbers.longSet.addSet(Set(4L))))(added(numSet("4"))) &&
      assert(action(Numbers.floatSet.addSet(Set(1.5f))))(added(numSet("1.5"))) &&
      assert(action(Numbers.doubleSet.addSet(Set(2.5))))(added(numSet("2.5"))) &&
      assert(action(Numbers.bigIntSet.addSet(Set(BigInt(7)))))(added(numSet("7"))) &&
      assert(action(Numbers.bigDecimalSet.addSet(Set(BigDecimal("9.99")))))(added(numSet("9.99")))
    },
    test("deleteFromSet encodes the elements as a NumberSet") {
      assert(action(Numbers.byteSet.deleteFromSet(Set(1.toByte))))(deleted(numSet("1"))) &&
      assert(action(Numbers.shortSet.deleteFromSet(Set(2.toShort))))(deleted(numSet("2"))) &&
      assert(action(Numbers.intSet.deleteFromSet(Set(3))))(deleted(numSet("3"))) &&
      assert(action(Numbers.longSet.deleteFromSet(Set(4L))))(deleted(numSet("4"))) &&
      assert(action(Numbers.floatSet.deleteFromSet(Set(1.5f))))(deleted(numSet("1.5"))) &&
      assert(action(Numbers.doubleSet.deleteFromSet(Set(2.5))))(deleted(numSet("2.5"))) &&
      assert(action(Numbers.bigIntSet.deleteFromSet(Set(BigInt(7)))))(deleted(numSet("7"))) &&
      assert(action(Numbers.bigDecimalSet.deleteFromSet(Set(BigDecimal("9.99")))))(deleted(numSet("9.99")))
    },
    test("containsElement encodes the element as a Number") {
      assert(condition(Numbers.byteSet.containsElement(1.toByte)))(contains(num("1"))) &&
      assert(condition(Numbers.shortSet.containsElement(2.toShort)))(contains(num("2"))) &&
      assert(condition(Numbers.intSet.containsElement(3)))(contains(num("3"))) &&
      assert(condition(Numbers.longSet.containsElement(4L)))(contains(num("4"))) &&
      assert(condition(Numbers.floatSet.containsElement(1.5f)))(contains(num("1.5"))) &&
      assert(condition(Numbers.doubleSet.containsElement(2.5)))(contains(num("2.5"))) &&
      assert(condition(Numbers.bigIntSet.containsElement(BigInt(7))))(contains(num("7"))) &&
      assert(condition(Numbers.bigDecimalSet.containsElement(BigDecimal("9.99"))))(contains(num("9.99")))
    },
    test("increment, decrement and add fail before sending when the field's codec doesn't write a Number") {
      assert(DdbUpdateExprInterpreter.toAction(Numbers.byte.increment(1.toByte), legacyByteCodec))(
        notStoredAsNumber("incremented")
      ) &&
      assert(DdbUpdateExprInterpreter.toAction(Numbers.byte.decrement(1.toByte), legacyByteCodec))(
        notStoredAsNumber("decremented")
      ) &&
      assert(DdbUpdateExprInterpreter.toAction(Numbers.byte.add(1.toByte), legacyByteCodec))(
        notStoredAsNumber("added to")
      ) &&
      assert(DdbUpdateExprInterpreter.toAction(Numbers.int.increment(1), legacyByteCodec))(incremented(num("1")))
    },
    test("an update built outside an effect fails in F with that message when run") {
      val table  = DdbExprApi.Table("numbers", legacyByteCodec)
      val query  = DdbExprApi.update(table)(Numbers.text.partitionKey === "k")(Numbers.byte.increment(1.toByte))
      val thrown = scala.util.Try(DummyIOInterpreter.run(query).unsafeRun()).failed.toOption
      assert(thrown)(
        isSome(
          hasProblem[DynamoDBError.QueryBuilderError.UnsupportedOperation](
            hasField("message", _.message, containsString("'byte' is not stored as a Number"))
          )
        )
      )
    },
    test("addSet and deleteFromSet fail before sending when the field's codec doesn't write a set") {
      def notStoredAsSet(operation: String): Assertion[Action[Numbers]] =
        isSubtype[Action.Failure[_]](
          hasField(
            "message",
            _.problems.map(_.message).mkString("; "),
            containsString("'byteSet' is not stored as a set") && containsString("List") &&
              containsString(s"can't be $operation")
          )
        )
      assert(DdbUpdateExprInterpreter.toAction(Numbers.byteSet.addSet(Set(1.toByte)), legacyByteCodec))(
        notStoredAsSet("added to it")
      ) &&
      assert(DdbUpdateExprInterpreter.toAction(Numbers.byteSet.deleteFromSet(Set(1.toByte)), legacyByteCodec))(
        notStoredAsSet("deleted from it")
      ) &&
      assert(DdbUpdateExprInterpreter.toAction(Numbers.intSet.addSet(Set(3)), legacyByteCodec))(added(numSet("3")))
    },
    test("containsElement on a Set[Byte] stored as 2.x's List encodes the element as a single-byte Binary") {
      assert(DdbExprInterpreter.toConditionExpression(Numbers.byteSet.containsElement(1.toByte), legacyByteCodec))(
        isRight(
          isSubtype[ConditionExpression.Contains[_]](
            hasField(
              "value",
              _.value,
              isSubtype[AttributeValue.Binary](hasField("value", _.value.toList, equalTo(List(1.toByte))))
            )
          )
        )
      )
    },
    test("ordering comparisons fail when the field's codec stores the number as Binary; equality doesn't") {
      def legacy(
        e: DdbExpr[Numbers, Boolean]
      ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]                          =
        DdbExprInterpreter.toConditionExpression(e, legacyByteCodec)
      val unorderable: Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]] =
        isRight(
          isSubtype[ConditionExpression.Failure[_]](
            hasField("message", _.problem.message, containsString("'byte' stores a number as Binary"))
          )
        )
      assert(legacy(Numbers.byte.between((-1).toByte, 1.toByte)))(unorderable) &&
      assert(legacy(Numbers.byte > 0.toByte))(unorderable) &&
      assert(legacy(Numbers.byte >= 0.toByte))(unorderable) &&
      assert(legacy(Numbers.byte < 0.toByte))(unorderable) &&
      assert(legacy(Numbers.byte <= 0.toByte))(unorderable) &&
      assert(legacy(Numbers.byte === 1.toByte))(isRight(isSubtype[ConditionExpression.Equals[_]](anything))) &&
      assert(legacy(Numbers.byte != 1.toByte))(isRight(isSubtype[ConditionExpression.NotEqual[_]](anything))) &&
      assert(legacy(Numbers.int > 1))(isRight(isSubtype[ConditionExpression.GreaterThan[_]](anything))) &&
      assert(legacy(Numbers.int.between(1, 2)))(isRight(isSubtype[ConditionExpression.Between[_]](anything)))
    },
    test("field-to-field ordering fails when either field's codec stores a Byte as Binary; equality doesn't") {
      def legacy(
        e: DdbExpr[Numbers, Boolean]
      ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]                          =
        DdbExprInterpreter.toConditionExpression(e, legacyByteCodec)
      val unorderable: Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]] =
        isRight(
          isSubtype[ConditionExpression.Failure[_]](
            hasField("message", _.problem.message, containsString("'byte' stores a number as Binary"))
          )
        )
      assert(legacy(Numbers.byte > Numbers.byte))(unorderable) &&
      assert(legacy(Numbers.byte <= Numbers.byte))(unorderable) &&
      assert(legacy(Numbers.byte === Numbers.byte))(isRight(isSubtype[ConditionExpression.Equals[_]](anything))) &&
      assert(legacy(Numbers.int > Numbers.int))(isRight(isSubtype[ConditionExpression.GreaterThan[_]](anything))) &&
      assert(condition(Numbers.byte > Numbers.byte))(isRight(isSubtype[ConditionExpression.GreaterThan[_]](anything)))
    },
    test("a scan filtered by such a comparison fails in F with that message when run") {
      val table  = DdbExprApi.Table("numbers", legacyByteCodec)
      val query  = DdbExprApi.scan(table, 10).filter(Numbers.byte > 0.toByte)
      val thrown = scala.util.Try(DummyIOInterpreter.run(query.toQuery).unsafeRun()).failed.toOption
      assert(thrown)(isSome(hasField("message", _.getMessage, containsString("'byte' stores a number as Binary"))))
    },
    test("a range on a sort key stored as Binary fails; equality doesn't") {
      def key(
        sk: DdbKeyExpr.SortKeyRange[Numbers]
      ): Either[DynamoDBError.QueryBuilderError, KeyConditionExpr[Numbers]]                          =
        DdbKeyExprInterpreter.toKeyConditionExpr(Numbers.text.partitionKey === "t" && sk, legacyByteCodec)
      val unorderable: Assertion[Either[DynamoDBError.QueryBuilderError, KeyConditionExpr[Numbers]]] =
        isLeft(
          hasProblem[DynamoDBError.QueryBuilderError.UnsupportedOperation](
            hasField("message", _.message, containsString("'byte' stores a number as Binary"))
          )
        )
      val equality                                                                                   =
        DdbKeyExprInterpreter.toKeyConditionExpr(
          Numbers.text.partitionKey === "t" && Numbers.byte.sortKey === 1.toByte,
          legacyByteCodec
        )
      assert(key(Numbers.byte.sortKey > 0.toByte))(unorderable) &&
      assert(key(Numbers.byte.sortKey >= 0.toByte))(unorderable) &&
      assert(key(Numbers.byte.sortKey < 0.toByte))(unorderable) &&
      assert(key(Numbers.byte.sortKey <= 0.toByte))(unorderable) &&
      assert(key(Numbers.byte.sortKey.between((-1).toByte, 1.toByte)))(unorderable) &&
      assert(equality)(isRight(anything)) &&
      assert(key(Numbers.int.sortKey > 1))(isRight(anything))
    },
    test("a query with such a sort key range fails in F with that message when run") {
      val table  = DdbExprApi.Table("numbers", legacyByteCodec)
      val query  =
        DdbExprApi.query(table, 10).whereKey(Numbers.text.partitionKey === "t" && Numbers.byte.sortKey > 0.toByte)
      val thrown = scala.util.Try(DummyIOInterpreter.run(query.toQuery).unsafeRun()).failed.toOption
      assert(thrown)(isSome(hasField("message", _.getMessage, containsString("'byte' stores a number as Binary"))))
    },
    test("the same holds for a Byte inside a boxed wrapper or an Option") {
      def legacy(
        e: DdbExpr[Numbers, Boolean]
      ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]            =
        DdbExprInterpreter.toConditionExpression(e, legacyByteCodec)
      def unorderable(
        field: String
      ): Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Numbers]]] =
        isRight(
          isSubtype[ConditionExpression.Failure[_]](
            hasField("message", _.problem.message, containsString(s"'$field' stores a number as Binary"))
          )
        )
      assert(legacy(Numbers.level > Level(0.toByte)))(unorderable("level")) &&
      assert(legacy(Numbers.level < Numbers.level))(unorderable("level")) &&
      assert(legacy(Numbers.maybeByte > Option(0.toByte)))(unorderable("maybeByte")) &&
      assert(legacy(Numbers.maybeByte >= Numbers.maybeByte))(unorderable("maybeByte")) &&
      assert(legacy(Numbers.level === Level(1.toByte)))(isRight(isSubtype[ConditionExpression.Equals[_]](anything))) &&
      assert(condition(Numbers.level > Level(0.toByte)))(
        isRight(isSubtype[ConditionExpression.GreaterThan[_]](anything))
      )
    }
  )
}
