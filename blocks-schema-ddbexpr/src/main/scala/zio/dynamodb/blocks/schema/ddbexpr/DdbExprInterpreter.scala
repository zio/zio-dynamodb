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

package zio.dynamodb.blocks.schema.ddbexpr

import scala.util.control.NonFatal
import zio.blocks.schema.{ DynamicSchemaExpr, DynamicValue, Optic, Schema }
import zio.dynamodb.blocks.CodecNavigator
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.{ AttributeValue, ConditionExpression, ProjectionExpression }
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ InvalidPath, Problem, UnencodableValue, UnsupportedOperation }

/**
 * Interprets a [[DdbExpr]][S, Boolean] into a [[ConditionExpression]][S].
 *
 * Field paths and values are resolved through an [[ExprCtx]] - per-[[Table]] on the configured
 * path, so `.filter` / `.where` see the same attribute names and encoding rules as the item body.
 * Function nodes ([[DdbExpr.Between]], [[DdbExpr.In]], etc.) encode their values with the codec the
 * optic resolves to. A [[DdbExpr.Builtin]] literal (a [[zio.blocks.schema.SchemaExpr]] comparison)
 * carries its [[Schema]], which turns it back into a value before that same codec encodes it. The
 * `ExprCtx` memoises resolved projections and literal codecs, so construction allocates neither
 * cache keys nor a context object.
 */
private[dynamodb] object DdbExprInterpreter {

  def toConditionExpression[S](expr: DdbExpr[S, Boolean], ctx: ExprCtx): Either[Problem, ConditionExpression[S]] =
    interp[S](expr, ctx)

  // For callers without a `Table` (tests); allocates a one-off `ExprCtx`, unlike the `Table` path.
  def toConditionExpression[S](
    expr: DdbExpr[S, Boolean],
    codec: DynamoDBCodec[S]
  ): Either[Problem, ConditionExpression[S]] =
    interp[S](expr, new ExprCtx(codec))

  private def interp[S](expr: DdbExpr[S, Boolean], ctx: ExprCtx): Either[Problem, ConditionExpression[S]] =
    expr match {

      case DdbExpr.Builtin(se) =>
        Right(fromDynamicSchemaExpr[S](se.dynamic, ctx))

      // Both sides are interpreted even when one fails, so every problem in the expression is reported.
      case DdbExpr.And(l, r) =>
        Right(ConditionExpression.And(orFailure(interp(l, ctx)), orFailure(interp(r, ctx))))

      case DdbExpr.Or(l, r) =>
        Right(ConditionExpression.Or(orFailure(interp(l, ctx)), orFailure(interp(r, ctx))))

      case DdbExpr.Not(inner) =>
        interp(inner, ctx).map(ConditionExpression.Not(_))

      case DdbExpr.AttributeExists(optic) =>
        at(ctx, optic).map(r => ConditionExpression.AttributeExists(r.path.asInstanceOf[ProjectionExpression[S, Any]]))

      case DdbExpr.AttributeNotExists(optic) =>
        at(ctx, optic)
          .map(r => ConditionExpression.AttributeNotExists(r.path.asInstanceOf[ProjectionExpression[S, Any]]))

      case DdbExpr.Between(optic, lo, hi) =>
        at(ctx, optic).map { r =>
          if (r.codec.storesNumberAsBinary) ConditionExpression.Failure(numberStoredAsBinary(r.path))
          else between[S](r, encode(r.codec, r.path, lo), encode(r.codec, r.path, hi))
        }

      case DdbExpr.In(optic, rawValues) =>
        at(ctx, optic).map { r =>
          encodeAll(r, rawValues) match {
            case failure: ConditionExpression[_] => failure.asInstanceOf[ConditionExpression[S]]
            case encoded                         =>
              val values  = encoded.asInstanceOf[Set[AttributeValue]]
              val path    = r.path.asInstanceOf[ProjectionExpression[S, Any]]
              val present =
                if (values.exists(DynamoDBCodec.isEmptySet)) values.filterNot(DynamoDBCodec.isEmptySet) else values
              // Decided by the values themselves, not their encoding: a nested `Some(None)` also encodes to NULL but is
              // stored as NULL, and a field's own codec may write its empty value as something other than NULL.
              val empty   = if (r.missingIsNone) emptyOptionalIn(rawValues, r) else null
              if (empty ne null) {
                val emptyAv = r.codec.encoder(empty)
                val others  = present - emptyAv
                // A `None` also matches a missing attribute, which is how an empty set is stored.
                if (others.isEmpty) isNone(path, emptyAv)
                else
                  ConditionExpression.Or(
                    ConditionExpression.In(ConditionExpression.Operand.ProjectionExpressionOperand(path), others),
                    isNone(path, emptyAv)
                  )
              } else if (present eq values)
                ConditionExpression.In(ConditionExpression.Operand.ProjectionExpressionOperand(path), values)
              else if (!r.missingIsEmpty) ConditionExpression.Failure(emptySet(path))
              else if (present.isEmpty) ConditionExpression.AttributeNotExists(path)
              else
                ConditionExpression.Or(
                  ConditionExpression.In(ConditionExpression.Operand.ProjectionExpressionOperand(path), present),
                  ConditionExpression.AttributeNotExists(path)
                )
          }
        }

      case DdbExpr.BeginsWith(optic, prefix) =>
        at(ctx, optic).map { r =>
          val p = r.path
          ConditionExpression.BeginsWith(p.asInstanceOf[ProjectionExpression[S, Any]], AttributeValue.String(prefix))
        }

      case DdbExpr.Contains(optic, value) =>
        at(ctx, optic).map { r =>
          val p = r.path
          ConditionExpression.Contains(p.asInstanceOf[ProjectionExpression[S, Any]], AttributeValue.String(value))
        }

      case DdbExpr.SizeCompare(optic, op, value) =>
        at(ctx, optic).map { r =>
          val p = r.path
          toRelational[S](
            ConditionExpression.Operand.Size(p.asInstanceOf[ProjectionExpression[S, Any]]),
            ConditionExpression.Operand.ValueOperand[S](AttributeValue.Number(BigDecimal(value))),
            op
          )
        }

      case DdbExpr.SizeBetween(optic, lo, hi) =>
        at(ctx, optic).map { r =>
          val p = r.path
          ConditionExpression.Between(
            ConditionExpression.Operand.Size(p.asInstanceOf[ProjectionExpression[S, Any]]),
            AttributeValue.Number(BigDecimal(lo)),
            AttributeValue.Number(BigDecimal(hi))
          )
        }

      case elem: DdbExpr.ContainsElement[S, _, b] =>
        for {
          r     <- at(ctx, elem.optic)
          codec <- path(ctx.elementCodec(r))
        } yield encode(codec, r.path, elem.element) match {
          case av: AttributeValue =>
            if (DynamoDBCodec.isEmptySet(av)) ConditionExpression.Failure(emptySet(r.path))
            else ConditionExpression.Contains(r.path.asInstanceOf[ProjectionExpression[S, Any]], av)
          case problem            => ConditionExpression.Failure(problem.asInstanceOf[Problem])
        }
    }

  private def orFailure[S](interpreted: Either[Problem, ConditionExpression[S]]): ConditionExpression[S] =
    interpreted match {
      case Right(ce)     => ce
      case Left(problem) => ConditionExpression.Failure(problem)
    }

  private def toRelational[A](
    l: ConditionExpression.Operand[A, _],
    r: ConditionExpression.Operand[A, _],
    op: DynamicSchemaExpr.RelationalOperator
  ): ConditionExpression[A] =
    op match {
      case DynamicSchemaExpr.RelationalOperator.Equal              => ConditionExpression.Equals(l, r)
      case DynamicSchemaExpr.RelationalOperator.NotEqual           => ConditionExpression.NotEqual(l, r)
      case DynamicSchemaExpr.RelationalOperator.LessThan           => ConditionExpression.LessThan(l, r)
      case DynamicSchemaExpr.RelationalOperator.LessThanOrEqual    => ConditionExpression.LessThanOrEqual(l, r)
      case DynamicSchemaExpr.RelationalOperator.GreaterThan        => ConditionExpression.GreaterThan(l, r)
      case DynamicSchemaExpr.RelationalOperator.GreaterThanOrEqual => ConditionExpression.GreaterThanOrEqual(l, r)
    }

  // Folds a DynamicSchemaExpr (from zio-blocks-schema) into a ConditionExpression directly.
  private def fromDynamicSchemaExpr[A](dse: DynamicSchemaExpr, ctx: ExprCtx): ConditionExpression[A] =

    dse match {
      case DynamicSchemaExpr.Relational(
            DynamicSchemaExpr.Select(path),
            DynamicSchemaExpr.Literal(dynValue, schema),
            op
          ) =>
        ctx.at(path) match {
          case Left(msg) => ConditionExpression.Failure(new InvalidPath(msg))
          case Right(r)  => literalComparison[A](r, dynValue, schema, op)
        }

      case DynamicSchemaExpr.Relational(DynamicSchemaExpr.Select(l), DynamicSchemaExpr.Select(r), op) =>
        (ctx.at(l), ctx.at(r)) match {
          case (Right(lr), Right(rr)) =>
            val lOpd = ConditionExpression.Operand
              .ProjectionExpressionOperand[A](lr.path.asInstanceOf[ProjectionExpression[A, Any]])
            val rOpd = ConditionExpression.Operand
              .ProjectionExpressionOperand[A](rr.path.asInstanceOf[ProjectionExpression[A, Any]])
            if (isOrdering(op) && lr.codec.storesNumberAsBinary)
              ConditionExpression.Failure(numberStoredAsBinary(lr.path))
            else if (isOrdering(op) && rr.codec.storesNumberAsBinary)
              ConditionExpression.Failure(numberStoredAsBinary(rr.path))
            else if (!isOrdering(op) && emptySetsDiffer(lr, rr)) orBothEmpty[A](lr.path, rr.path, op)
            else if (!isOrdering(op) && emptySetsDiffer(rr, lr)) orBothEmpty[A](rr.path, lr.path, op)
            else if (!isOrdering(op) && nullsDiffer(lr, rr)) negatedFor(op)(equalExceptNull[A](lOpd, rOpd))
            else if (!isOrdering(op) && nullsDiffer(rr, lr)) negatedFor(op)(equalExceptNull[A](rOpd, lOpd))
            else toRelational[A](lOpd, rOpd, op)
          case (Left(l), Left(r))     =>
            ConditionExpression.And(
              ConditionExpression.Failure(new InvalidPath(l)),
              ConditionExpression.Failure(new InvalidPath(r))
            )
          case (Left(msg), _)         => ConditionExpression.Failure(new InvalidPath(msg))
          case (_, Left(msg))         => ConditionExpression.Failure(new InvalidPath(msg))
        }

      case DynamicSchemaExpr.Logical(left, right, op) =>
        val leftCE  = fromDynamicSchemaExpr[A](left, ctx)
        val rightCE = fromDynamicSchemaExpr[A](right, ctx)
        op match {
          case DynamicSchemaExpr.LogicalOperator.And => ConditionExpression.And(leftCE, rightCE)
          case DynamicSchemaExpr.LogicalOperator.Or  => ConditionExpression.Or(leftCE, rightCE)
        }

      case DynamicSchemaExpr.Not(inner) =>
        ConditionExpression.Not(fromDynamicSchemaExpr[A](inner, ctx))

      case other =>
        ConditionExpression.Failure(new UnsupportedOperation(s"unexpected DynamicSchemaExpr: $other"))
    }

  private def emptySetsDiffer(field: CodecNavigator.Resolved, nested: CodecNavigator.Resolved): Boolean =
    field.missingIsEmpty && DynamoDBCodec.mayStoreEmptySetAsNull(nested.codec) &&
      !DynamoDBCodec.mayStoreEmptySetAsNull(field.codec)

  // An empty set is a missing attribute as a field, but NULL inside a list, map, tuple or `Either`.
  private def orBothEmpty[A](
    field: ProjectionExpression[_, _],
    nested: ProjectionExpression[_, _],
    op: DynamicSchemaExpr.RelationalOperator
  ): ConditionExpression[A] = {
    val fieldPath = field.asInstanceOf[ProjectionExpression[A, Any]]
    val nestedOpd =
      ConditionExpression.Operand.ProjectionExpressionOperand[A](nested.asInstanceOf[ProjectionExpression[A, Any]])
    negatedFor(op)(
      ConditionExpression.Or(
        // An `Option` field can hold NULL too, for `None`.
        equalExceptNull[A](ConditionExpression.Operand.ProjectionExpressionOperand[A](fieldPath), nestedOpd),
        ConditionExpression.And(
          ConditionExpression.AttributeNotExists(fieldPath),
          ConditionExpression.Equals(nestedOpd, ConditionExpression.Operand.ValueOperand[A](AttributeValue.Null))
        )
      )
    )
  }

  // NULL is `None` on one side and an empty set on the other, so it isn't equal to itself.
  private def nullsDiffer(optional: CodecNavigator.Resolved, nested: CodecNavigator.Resolved): Boolean =
    optional.noneIsNull && !nested.inOption && DynamoDBCodec.mayStoreEmptySetAsNull(nested.codec)

  private def equalExceptNull[A](
    optional: ConditionExpression.Operand[A, _],
    nested: ConditionExpression.Operand[A, _]
  ): ConditionExpression[A] =
    ConditionExpression.And(
      ConditionExpression.Equals(optional, nested),
      ConditionExpression.NotEqual(nested, ConditionExpression.Operand.ValueOperand[A](AttributeValue.Null))
    )

  private def negatedFor[A](op: DynamicSchemaExpr.RelationalOperator)(
    equal: ConditionExpression[A]
  ): ConditionExpression[A] =
    if (op == DynamicSchemaExpr.RelationalOperator.NotEqual) ConditionExpression.Not(equal) else equal

  // DynamoDB orders a Binary as unsigned bytes: right for a byte sequence, wrong for a number stored as Binary (a Byte
  // under 2.x byte compatibility), where negative values would compare as large ones. Equality is unaffected.
  private[ddbexpr] def numberStoredAsBinary(path: ProjectionExpression[_, _]): Problem =
    new UnsupportedOperation(
      s"'$path' stores a number as Binary, which DynamoDB orders as unsigned bytes, so this ordering comparison " +
        "would give wrong results for negative values"
    )

  private[ddbexpr] def emptySet(path: ProjectionExpression[_, _]): Problem =
    new UnencodableValue(s"an empty set can't be used here for '$path': DynamoDB has no empty sets")

  // Both bounds are encoded before either is checked, so a range where both fail reports both.
  private def between[S](r: CodecNavigator.Resolved, lo: AnyRef, hi: AnyRef): ConditionExpression[S] =
    lo match {
      case loValue: AttributeValue =>
        hi match {
          case hiValue: AttributeValue =>
            ConditionExpression.Between(
              ConditionExpression.Operand.ProjectionExpressionOperand(
                r.path.asInstanceOf[ProjectionExpression[S, Any]]
              ),
              loValue,
              hiValue
            )
          case problem                 => ConditionExpression.Failure(problem.asInstanceOf[Problem])
        }
      case problem                 =>
        hi match {
          case other: Problem =>
            ConditionExpression.And(
              ConditionExpression.Failure(problem.asInstanceOf[Problem]),
              ConditionExpression.Failure(other)
            )
          case _              => ConditionExpression.Failure(problem.asInstanceOf[Problem])
        }
    }

  private def literalComparison[A](
    r: CodecNavigator.Resolved,
    dynValue: DynamicValue,
    schema: Schema[_],
    op: DynamicSchemaExpr.RelationalOperator
  ): ConditionExpression[A] =
    if (isOrdering(op) && r.codec.storesNumberAsBinary) ConditionExpression.Failure(numberStoredAsBinary(r.path))
    else if (r.missingIsNone && !isOrdering(op) && isEmptyLiteral(dynValue))
      encodeLiteral(dynValue, schema, r) match {
        case av: AttributeValue =>
          val path = r.path.asInstanceOf[ProjectionExpression[A, Any]]
          if (op == DynamicSchemaExpr.RelationalOperator.Equal) isNone(path, av)
          else ConditionExpression.Not(isNone(path, av))
        case problem            => ConditionExpression.Failure(problem.asInstanceOf[Problem])
      }
    else
      encodeLiteral(dynValue, schema, r) match {
        case AttributeValue.Null if isOrdering(op) && DynamoDBCodec.mayStoreEmptySetAsNull(r.codec) =>
          ConditionExpression.Failure(emptySet(r.path))
        case av: AttributeValue if DynamoDBCodec.isEmptySet(av)                                     =>
          val path = r.path.asInstanceOf[ProjectionExpression[A, Any]]
          if (!r.missingIsEmpty || isOrdering(op)) ConditionExpression.Failure(emptySet(path))
          else if (op == DynamicSchemaExpr.RelationalOperator.Equal) ConditionExpression.AttributeNotExists(path)
          else ConditionExpression.AttributeExists(path)
        case av: AttributeValue                                                                     =>
          toRelational[A](
            ConditionExpression.Operand
              .ProjectionExpressionOperand[A](r.path.asInstanceOf[ProjectionExpression[A, Any]]),
            ConditionExpression.Operand.ValueOperand[A](av),
            op
          )
        case problem                                                                                => ConditionExpression.Failure(problem.asInstanceOf[Problem])
      }

  // For a record field where a missing attribute reads back as `None`, a `None` is stored either way: left out, or as
  // what the field's codec writes for it (`NULL` for a derived codec: 2.x, or a setting that writes it). DynamoDB counts
  // a missing attribute as unequal to any value, so a comparison with `None` checks both.
  private def isNone[A](path: ProjectionExpression[A, Any], emptyAv: AttributeValue): ConditionExpression[A] =
    ConditionExpression.Or(
      ConditionExpression.AttributeNotExists(path),
      ConditionExpression.Equals(
        ConditionExpression.Operand.ProjectionExpressionOperand[A](path),
        ConditionExpression.Operand.ValueOperand[A](emptyAv)
      )
    )

  // Whether a literal is an optional's empty value itself (`None`, or an absent `Maybe`), from its case name: no
  // decoding, and a nested `Some(None)` is a `Some`.
  private def isEmptyLiteral(dv: DynamicValue): Boolean =
    dv match {
      case DynamicValue.Variant(name, _) => name == "None" || name == "Absent"
      case _                             => false
    }

  // The empty value among an `in`'s candidates, or null if there isn't one.
  private def emptyOptionalIn(values: Iterable[Any], r: CodecNavigator.Resolved): AnyRef = {
    val it = values.iterator
    while (it.hasNext) {
      val v = it.next()
      if (DynamoDBCodec.isEmptyOptional(v, r.nullSentinel)) return v.asInstanceOf[AnyRef]
    }
    null
  }

  // The encoders below return the encoded value, or an UnencodableValue when the encoder throws (an encoder has no
  // other way to fail). Untyped, so a value that encodes allocates nothing extra; each catch only hands off, which
  // keeps these methods small enough for the JIT to inline and remove the intermediate allocations.
  private[ddbexpr] def encode(codec: DynamoDBCodec[Any], path: ProjectionExpression[_, _], value: Any): AnyRef =
    try codec.encoder(value)
    catch { case e: Throwable => unencodable(path, e) }

  // The encoded values as a Set, or failure nodes for every value that can't be stored: each value is encoded on
  // its own, so an `in` with several such values reports all of them.
  private def encodeAll(r: CodecNavigator.Resolved, values: Iterable[Any]): AnyRef = {
    val encoded                           = Set.newBuilder[AttributeValue]
    var failure: ConditionExpression[Any] = null
    val it                                = values.iterator
    while (it.hasNext)
      encode(r.codec, r.path, it.next()) match {
        case av: AttributeValue => encoded += av
        case problem            =>
          val node = ConditionExpression.Failure[Any](problem.asInstanceOf[Problem])
          failure = if (failure eq null) node else ConditionExpression.And(failure, node)
      }
    if (failure eq null) encoded.result() else failure
  }

  private def encodeLiteral(dv: DynamicValue, schema: Schema[_], r: CodecNavigator.Resolved): AnyRef =
    try encodeFromSchema(dv, schema, r.codec)
    catch { case e: Throwable => unencodable(r.path, e) }

  // Turns an encoder's exception into the problem the query fails with in F; a fatal error is rethrown.
  private[ddbexpr] def unencodable(path: ProjectionExpression[_, _], e: Throwable): Problem =
    if (NonFatal(e)) new UnencodableValue(s"a value for '$path' can't be stored: ${e.getMessage}")
    else throw e

  // A path the table's codec can't resolve.
  private[ddbexpr] def path[A](resolved: Either[String, A]): Either[Problem, A] =
    resolved match {
      case Left(msg) => Left(new InvalidPath(msg))
      case right     => right.asInstanceOf[Either[Problem, A]]
    }

  private def at(ctx: ExprCtx, optic: Optic[_, _]): Either[Problem, CodecNavigator.Resolved] =
    path(ctx.at(optic))

  private def isOrdering(op: DynamicSchemaExpr.RelationalOperator): Boolean =
    op != DynamicSchemaExpr.RelationalOperator.Equal && op != DynamicSchemaExpr.RelationalOperator.NotEqual

  private def encodeFromSchema(dv: DynamicValue, schema: Schema[_], codec: DynamoDBCodec[Any]): AttributeValue =
    schema
      .asInstanceOf[Schema[Any]]
      .fromDynamicValue(dv)
      .fold(_ => DynamoDBCodecDeriver.dynamicValueCodec.encoder(dv), codec.encoder(_))
}
