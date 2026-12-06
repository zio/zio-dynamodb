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

/* https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.OperatorsAndFunctions.html

In the following syntax summary, an operand can be the following:
1) A top-level attribute name, such as Id, Title, Description, or ProductCategory
2) A document path that references a nested attribute
ALso, my observation is that operand can be an AttributeValue


condition-expression ::=
      operand comparator operand
    | operand BETWEEN operand AND operand
    | operand IN ( operand (',' operand (, ...) ))
    | function
    | condition AND condition
    | condition OR condition
    | NOT condition
    | ( condition )

comparator ::=
    =
    | <>
    | <
    | <=
    | >
    | >=

function ::=
    attribute_exists (path)
    | attribute_not_exists (path)
    | attribute_type (path, type)
    | begins_with (path, substr)
    | contains (path, operand)
    | size (path)
 */

/**
 * A DynamoDB condition expression — attached via `.where(...)` to `PutItem`/`UpdateItem`/
 * `DeleteItem` (gated at compile time by [[proofs.CanWhere]]) to make the request fail
 * server-side, rather than throwing client-side, unless the condition holds against the
 * item's current server state. Built with `$("field") === value`-style operators on the
 * Low-Level API (see `ProjectionExpression`'s `ProjectionExpressionSyntax`), or the
 * equivalent `Order.field === value` optic syntax on the High-Level API. Combine with `&&`/
 * `||`/`unary_!`; render to the DynamoDB expression string plus its alias map via `.render`.
 */
sealed trait ConditionExpression[-From] extends Renderable { self =>
  import ConditionExpression._

  def &&[From1 <: From](that: ConditionExpression[From1]): ConditionExpression[From1] =
    And(self, that)
  def ||[From1 <: From](that: ConditionExpression[From1]): ConditionExpression[From1] =
    Or(self, that)
  def unary_![From1 <: From]: ConditionExpression[From1]                              = Not(self)

  def render: AliasMapRender[String] =
    self match {
      case between: Between[_]         =>
        AliasMapRender.getOrInsert(between.minValue)
        for {
          l   <- between.left.render
          min <- AliasMapRender.getOrInsert(between.minValue)
          max <- AliasMapRender.getOrInsert(between.maxValue)
        } yield s"$l BETWEEN $min AND $max"
      case in: In[_]                   =>
        for {
          l    <- in.left.render
          vals <- in.values
                    .foldLeft(AliasMapRender.empty.map(_ => "")) { case (acc, value) =>
                      acc.zipWith(AliasMapRender.getOrInsert(value)) { case (acc, action) =>
                        if (acc.isEmpty) action
                        else s"$acc, $action"
                      }
                    }
        } yield s"$l IN ($vals)"
      case ae: AttributeExists[_]      => AliasMapRender.getOrInsert(ae.path).map(n => s"attribute_exists($n)")
      case ane: AttributeNotExists[_]  => AliasMapRender.getOrInsert(ane.path).map(n => s"attribute_not_exists($n)")
      case at: AttributeType[_]        =>
        for {
          v <- at.attributeType.render
          n <- AliasMapRender.getOrInsert(at.path)
        } yield s"attribute_type($n, $v)"
      case c: Contains[_]              =>
        for {
          v <- AliasMapRender.getOrInsert(c.value)
          n <- AliasMapRender.getOrInsert(c.path)
        } yield s"contains($n, $v)"
      case bw: BeginsWith[_]           =>
        for {
          v <- AliasMapRender.getOrInsert(bw.value)
          n <- AliasMapRender.getOrInsert(bw.path)
        } yield s"begins_with($n, $v)"
      case and: And[_]                 => and.left.render.zipWith(and.right.render) { case (l, r) => s"($l) AND ($r)" }
      case or: Or[_]                   => or.left.render.zipWith(or.right.render) { case (l, r) => s"($l) OR ($r)" }
      case not: Not[_]                 => not.exprn.render.map(v => s"NOT ($v)")
      case eq: Equals[_]               => eq.left.render.zipWith(eq.right.render) { case (l, r) => s"($l) = ($r)" }
      case neq: NotEqual[_]            =>
        neq.left.render.zipWith(neq.right.render) { case (l, r) => s"($l) <> ($r)" }
      case lt: LessThan[_]             => lt.left.render.zipWith(lt.right.render) { case (l, r) => s"($l) < ($r)" }
      case gt: GreaterThan[_]          =>
        gt.left.render.zipWith(gt.right.render) { case (l, r) => s"($l) > ($r)" }
      case lteq: LessThanOrEqual[_]    =>
        lteq.left.render.zipWith(lteq.right.render) { case (l, r) => s"($l) <= ($r)" }
      case gteq: GreaterThanOrEqual[_] =>
        gteq.left.render.zipWith(gteq.right.render) { case (l, r) => s"($l) >= ($r)" }
      case f: Failure[_]               =>
        throw new IllegalStateException(
          s"ConditionExpression.Failure reached render — validation pass was skipped: ${f.problem.message}"
        )
    }

}

/**
 * Every [[ConditionExpression]] case (`Equals`, `Between`, `In`, `AttributeExists`, `And`,
 * ...) and their `Operand`s.
 */
// BNF  https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.OperatorsAndFunctions.html
object ConditionExpression {
  sealed trait Operand[-From, +To] { self =>
    def between[A](minValue: A, maxValue: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From] =
      Between(self.asInstanceOf[Operand[From, To]], t.toAttributeValue(minValue), t.toAttributeValue(maxValue))
    def inSet[A](values: Set[A])(implicit t: ToAttributeValue[A]): ConditionExpression[From]             =
      In(self.asInstanceOf[Operand[From, To]], values.map(t.toAttributeValue))
    def in[A](value: A, values: A*)(implicit t: ToAttributeValue[A]): ConditionExpression[From]          =
      inSet(values.toSet + value)

    def ===[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2] =
      Equals(self.asInstanceOf[Operand[From2, To2]], that)
    def <>[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2]  =
      NotEqual(self.asInstanceOf[Operand[From, To2]], that)
    def <[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2]   =
      LessThan(self.asInstanceOf[Operand[From2, To2]], that)
    def <=[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2]  =
      LessThanOrEqual(self.asInstanceOf[Operand[From2, To2]], that)
    def >[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2]   =
      GreaterThan(self.asInstanceOf[Operand[From2, To2]], that)
    def >=[From2 <: From, To2 >: To](that: Operand[From2, To2]): ConditionExpression[From2]  =
      GreaterThanOrEqual(self.asInstanceOf[Operand[From2, To2]], that)

    def ===[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2] =
      Equals(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))
    def <>[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2]  =
      NotEqual(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))
    def <[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2]   =
      LessThan(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))
    def <=[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2]  =
      LessThanOrEqual(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))

    def >[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2]  =
      GreaterThan(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))
    def >=[From2 <: From, A](that: A)(implicit t: ToAttributeValue[A]): ConditionExpression[From2] =
      GreaterThanOrEqual(self.asInstanceOf[Operand[From, To]], Operand.ValueOperand(t.toAttributeValue(that)))

    private[dynamodb] def render: AliasMapRender[String] =
      self match {
        case op: Operand.ProjectionExpressionOperand[_] => AliasMapRender.getOrInsert(op.pe)
        case op: Operand.ValueOperand[_]                => AliasMapRender.getOrInsert(op.value).map(identity)
        case op: Operand.Size[_, _]                     => AliasMapRender.getOrInsert(op.path).map(s => s"size($s)")
      }
  }

  object Operand {

    private[dynamodb] final case class ProjectionExpressionOperand[From](pe: ProjectionExpression[From, _])
        extends Operand[From, Any] // TODO: Avi is Any OK?
    private[dynamodb] final case class ValueOperand[From](value: AttributeValue)
        extends Operand[From, Any] // TODO: Avi is Any OK?
    private[dynamodb] final case class Size[-From, To](path: ProjectionExpression[From, To]) extends Operand[From, Long]

  }

  private[dynamodb] final case class Between[From](
    left: Operand[From, Any],
    minValue: AttributeValue,
    maxValue: AttributeValue
  ) extends ConditionExpression[From]
  private[dynamodb] final case class In[From](left: Operand[From, Any], values: Set[AttributeValue])
      extends ConditionExpression[From]

  // functions
  private[dynamodb] final case class AttributeExists[From](path: ProjectionExpression[From, _])
      extends ConditionExpression[From]
  private[dynamodb] final case class AttributeNotExists[From](path: ProjectionExpression[From, _])
      extends ConditionExpression[From]
  private[dynamodb] final case class AttributeType[From](
    path: ProjectionExpression[From, _],
    attributeType: AttributeValueType
  ) extends ConditionExpression[From]
  private[dynamodb] final case class Contains[From](path: ProjectionExpression[From, _], value: AttributeValue)
      extends ConditionExpression[From]
  private[dynamodb] final case class BeginsWith[From](path: ProjectionExpression[From, _], value: AttributeValue)
      extends ConditionExpression[From]

  // logical operators
  private[dynamodb] final case class And[From](left: ConditionExpression[From], right: ConditionExpression[From])
      extends ConditionExpression[From]
  private[dynamodb] final case class Or[From](left: ConditionExpression[From], right: ConditionExpression[From])
      extends ConditionExpression[From]
  private[dynamodb] final case class Not[From](exprn: ConditionExpression[From]) extends ConditionExpression[From]

  // comparators
  private[dynamodb] final case class Equals[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]
  private[dynamodb] final case class NotEqual[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]
  private[dynamodb] final case class LessThan[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]
  private[dynamodb] final case class GreaterThan[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]
  private[dynamodb] final case class LessThanOrEqual[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]
  private[dynamodb] final case class GreaterThanOrEqual[From](left: Operand[From, Any], right: Operand[From, Any])
      extends ConditionExpression[Any]

  // Sentinel for expressions that could not be converted (e.g. unrecognised SchemaExpr variants).
  // Never sent to AWS; the interpreter collects these and raises F.fail before building a request.
  private[dynamodb] final case class Failure[-From](problem: DynamoDBError.QueryBuilderError.Problem)
      extends ConditionExpression[From]

  // Walks the expression tree and returns all Failure problems, accumulating across And/Or/Not branches.
  def collectFailures(ce: ConditionExpression[_]): List[DynamoDBError.QueryBuilderError.Problem] =
    ce match {
      case f: Failure[_] => List(f.problem)
      case a: And[_]     => collectFailures(a.left) ++ collectFailures(a.right)
      case o: Or[_]      => collectFailures(o.left) ++ collectFailures(o.right)
      case n: Not[_]     => collectFailures(n.exprn)
      case _             => Nil
    }

  def collectFailures(ce: Option[ConditionExpression[_]]): List[DynamoDBError.QueryBuilderError.Problem] =
    ce.toList.flatMap(collectFailures)
}
