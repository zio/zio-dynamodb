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

import zio.blocks.schema.{ DynamicOptic, Optic }
import zio.dynamodb.blocks.schema.DynamoDBCodec
import zio.dynamodb.{ AttributeValue, ProjectionExpression, UpdateExpression }
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.UpdateExpression.Action.{ AddAction, DeleteAction, RemoveAction, SetAction }
import zio.dynamodb.UpdateExpression.SetOperand
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ InvalidPath, Problem, UnsupportedOperation }

/**
 * Interprets a [[DdbUpdateExpr]][From] into `core`'s [[UpdateExpression.Action]][From] — the
 *  update-action counterpart of [[DdbExprInterpreter]].
 *
 *  Attribute paths are resolved and operand literals encoded through an [[ExprCtx]],
 *  per-[[Table]] on the configured path, so `update` writes the same attribute names and
 *  literal encodings as `put` does for the item body.
 *
 *  Path-resolution failures become [[UpdateExpression.Action.Failure]] nodes, surfaced at
 *  query execution by the interpreter's `validateAction` pass — the same treatment
 *  `ConditionExpression.Failure` gets.
 */
private[dynamodb] object DdbUpdateExprInterpreter {

  def toAction[From](expr: DdbUpdateExpr[From], ctx: ExprCtx): Action[From] =
    interp(expr, ctx)

  // For callers without a `Table` (tests); allocates a one-off `ExprCtx`, unlike the `Table` path.
  def toAction[From](expr: DdbUpdateExpr[From], codec: DynamoDBCodec[From]): Action[From] =
    interp(expr, new ExprCtx(codec))

  private def interp[From](expr: DdbUpdateExpr[From], ctx: ExprCtx): Action[From] =
    flatten(expr).map(leaf(_, ctx)) match {
      case Nil           => Action.Failure(new UnsupportedOperation("empty update expression"))
      case single :: Nil => single
      case many          => many.reduceLeft[Action[From]](combine(_, _))
    }

  private def combine[From](l: Action[From], r: Action[From]): Action[From] =
    r match {
      case Action.Actions(actions)                      => actions.foldLeft(l)(_ + _)
      case single: UpdateExpression.RenderableAction[_] =>
        l + single.asInstanceOf[UpdateExpression.RenderableAction[From]]
    }

  // An item still stored under a field's older name holds the old value there, and one stored under both names can't be
  // read, so replacing or removing the field removes the older names too.
  private def replacing[From](
    action: UpdateExpression.RenderableAction[From],
    aliasPaths: List[ProjectionExpression[_, _]]
  ): Action[From] =
    aliasPaths.foldLeft[Action[From]](action)((acc, p) =>
      acc + RemoveAction(p.asInstanceOf[ProjectionExpression[From, Any]])
    )

  // On an item holding the other side, DynamoDB would store both, and removing the side that's stored leaves neither:
  // the item couldn't be read again.
  private def eitherSide(path: ProjectionExpression[_, _], operation: String): Problem =
    new UnsupportedOperation(
      s"'$path' is one side of an Either, and $operation could leave the item with both sides or neither - `set` the " +
        "whole Either instead"
    )

  private def flatten[From](e: DdbUpdateExpr[From]): List[DdbUpdateExpr[From]] =
    e match {
      case DdbUpdateExpr.Combine(l, r) => flatten(l) ::: flatten(r)
      case other                       => other :: Nil
    }

  private def leaf[From](e: DdbUpdateExpr[From], ctx: ExprCtx): Action[From] = {
    // The attribute path and the codec that writes that position, from one lookup on the table's codec. `f`
    // encodes the action's values, and an encoder can only throw, so a failure becomes an UnencodableValue.
    //
    // `readsStored` names an operation that depends on the stored value, but that DynamoDB runs without an error when the
    // field is missing: on an item stored under an older name it would ignore the value there, so it isn't sent.
    def at[A](
      optic: Optic[_, _],
      readsStored: String = null
    )(f: (ProjectionExpression[From, A], DynamoDBCodec[Any]) => UpdateExpression.RenderableAction[From]) =
      ctx.at(optic) match {
        case Right(r) if (readsStored ne null) && r.eitherSide          =>
          Action.Failure[From](eitherSide(r.path, readsStored))
        case Right(r) if (readsStored ne null) && r.aliasPaths.nonEmpty =>
          Action.Failure[From](
            new UnsupportedOperation(
              s"'${r.path}' may still be stored under an older name (${r.aliasPaths.mkString("'", "', '", "'")}), which " +
                s"$readsStored can't take into account - use `set`, or remove the alias once every item is rewritten"
            )
          )
        case Right(r)                                                   =>
          try f(r.path.asInstanceOf[ProjectionExpression[From, A]], r.codec)
          catch { case e: Throwable => Action.Failure[From](DdbExprInterpreter.unencodable(r.path, e)) }
        case Left(msg)                                                  => Action.Failure[From](new InvalidPath(msg))
      }
    def items[A](
      optic: Optic[_, _]
    )(f: (ProjectionExpression[From, A], DynamoDBCodec[Any]) => UpdateExpression.RenderableAction[From]) =
      ctx.at(optic).flatMap(r => ctx.elementCodec(r).map(c => (r, c))) match {
        case Right((r, elem)) =>
          try f(r.path.asInstanceOf[ProjectionExpression[From, A]], elem)
          catch { case e: Throwable => Action.Failure[From](DdbExprInterpreter.unencodable(r.path, e)) }
        case Left(msg)        => Action.Failure[From](new InvalidPath(msg))
      }
    // DynamoDB's `+` / `-` and numeric ADD need a Number, but the field's codec decides what it writes (a 2.x
    // compatibility mode or a hand-written codec may not write one), so fail before the request is sent.
    def numeric(optic: Optic[_, _], value: Any, operation: String, readsStored: String = null)(
      f: (ProjectionExpression[From, Any], AttributeValue) => UpdateExpression.RenderableAction[From]
    )                                                                                                    =
      at[Any](optic, readsStored) { (p, c) =>
        c.encoder(value) match {
          case n: AttributeValue.Number => f(p, n)
          case other                    =>
            Action.Failure(
              new UnsupportedOperation(
                s"'$p' is not stored as a Number (its codec writes ${other.showType}), so it can't be $operation"
              )
            )
        }
      }

    // DynamoDB's ADD / DELETE of elements need a set; a 2.x compatibility mode or a hand-written codec may write the
    // field as something else (e.g. a List), so fail before the request is sent.
    def set(optic: Optic[_, _], value: Any, operation: String, readsStored: String = null)(
      f: (ProjectionExpression[From, Any], AttributeValue) => UpdateExpression.RenderableAction[From]
    ) =
      at[Any](optic, readsStored) { (p, c) =>
        c.encoder(value) match {
          case s
              if DynamoDBCodec
                .isEmptySet(s) || ((s eq AttributeValue.Null) && DynamoDBCodec.mayStoreEmptySetAsNull(c)) =>
            Action.Failure(DdbExprInterpreter.emptySet(p))
          case s @ (_: AttributeValue.NumberSet | _: AttributeValue.StringSet | _: AttributeValue.BinarySet) => f(p, s)
          case other                                                                                         =>
            Action.Failure(
              new UnsupportedOperation(
                s"'$p' is not stored as a set (its codec writes ${other.showType}), so elements can't be $operation"
              )
            )
        }
      }

    e match {
      case DdbUpdateExpr.SetValue(optic, value)   =>
        ctx.at(optic) match {
          case Right(r) if r.eitherSide => Action.Failure[From](eitherSide(r.path, "set"))
          case Right(r)                 =>
            val p = r.path.asInstanceOf[ProjectionExpression[From, Any]]
            // `put` leaves such a field out when it's empty, without calling its codec, so the update removes it the
            // same way. Only the empty value itself: a `Some(None)` also encodes to NULL, but `put` stores that as NULL.
            if (r.omitsNone && DynamoDBCodec.isEmptyOptional(value, r.nullSentinel))
              replacing(RemoveAction(p), r.aliasPaths)
            else
              try {
                val av = r.codec.encoder(value)
                if (!DynamoDBCodec.isEmptySet(av))
                  replacing(SetAction(p, SetOperand.ValueOperand(av)), r.aliasPaths)
                // Only where a missing attribute reads back as empty: removing a list element would move
                // the later ones, and a field with a non-empty default would read back as that default.
                else if (r.missingIsEmpty) replacing(RemoveAction(p), r.aliasPaths)
                else Action.Failure[From](DdbExprInterpreter.emptySet(p))
              } catch { case e: Throwable => Action.Failure[From](DdbExprInterpreter.unencodable(r.path, e)) }
          case Left(msg)                => Action.Failure[From](new InvalidPath(msg))
        }
      case DdbUpdateExpr.SetPath(optic, other)    =>
        (ctx.at(optic), ctx.at(other)) match {
          case (Right(p), source) if p.eitherSide                                                          =>
            val target = eitherSide(p.path, "set")
            Action.Failure[From](::(target, source.left.toOption.map(new InvalidPath(_)).toList))
          case (Right(p), Right(op))
              if DynamoDBCodec.mayStoreEmptySetAsNull(op.codec) && !DynamoDBCodec.mayStoreEmptySetAsNull(p.codec) =>
            Action.Failure[From](
              new UnsupportedOperation(
                s"'${op.path}' holds NULL when its set is empty, which '${p.path}' couldn't be read with, so it can't be " +
                  "copied there - `set` the value itself instead"
              )
            )
          case (Right(p), Right(op)) if op.noneIsNull && !p.inOption && (op.codec.emptySetForNull ne null) =>
            Action.Failure[From](
              new UnsupportedOperation(
                s"'${op.path}' holds NULL for None, which would be lost or unreadable in '${p.path}', so it can't be copied " +
                  "there - `set` the value itself instead"
              )
            )
          case (Right(p), Right(op))                                                                       =>
            replacing(
              SetAction(
                p.path.asInstanceOf[ProjectionExpression[From, Any]],
                SetOperand.PathOperand(op.path.asInstanceOf[ProjectionExpression[From, Any]])
              ),
              p.aliasPaths
            )
          case (Left(target), Left(source))                                                                =>
            Action.Failure[From](::(new InvalidPath(target), new InvalidPath(source) :: Nil))
          case (Left(msg), _)                                                                              => Action.Failure(new InvalidPath(msg))
          case (_, Left(msg))                                                                              => Action.Failure(new InvalidPath(msg))
        }
      case DdbUpdateExpr.SetIfNotExists(optic, v) =>
        at(optic, "setIfNotExists") { (p, c) =>
          val av = c.encoder(v)
          if (DynamoDBCodec.isEmptySet(av)) Action.Failure(DdbExprInterpreter.emptySet(p))
          else SetAction(p, SetOperand.IfNotExists(p, av))
        }
      case DdbUpdateExpr.Remove(optic)            =>
        ctx.at(optic) match {
          case Right(r) if r.eitherSide => Action.Failure[From](eitherSide(r.path, "remove"))
          case Right(r)                 => replacing(RemoveAction(r.path.asInstanceOf[ProjectionExpression[From, Any]]), r.aliasPaths)
          case Left(msg)                => Action.Failure[From](new InvalidPath(msg))
        }
      case DdbUpdateExpr.RemoveAt(optic, index)   =>
        // `path[index]` only exists if the field's codec stores a list (a hand-written codec may not); asking
        // for its elements answers that without allocating, as list codecs prebuild the result.
        at(optic)((p, c) =>
          if (c.codecAt(DynamicOptic.Node.Elements).isRight) RemoveAction(ProjectionExpression.ListElement(p, index))
          else
            Action.Failure(
              new UnsupportedOperation(s"'$p' is not stored as a list, so it has no element $index to remove")
            )
        )
      case DdbUpdateExpr.Increment(optic, delta)  =>
        numeric(optic, delta, "incremented")((p, n) =>
          SetAction(p, SetOperand.PathOperand(p) + SetOperand.ValueOperand(n))
        )
      case DdbUpdateExpr.Decrement(optic, delta)  =>
        numeric(optic, delta, "decremented")((p, n) =>
          SetAction(p, SetOperand.PathOperand(p) - SetOperand.ValueOperand(n))
        )
      case DdbUpdateExpr.Add(optic, value)        =>
        numeric(optic, value, "added to", "add")((p, n) => AddAction(p, n))
      case DdbUpdateExpr.AddToSet(optic, value)   =>
        set(optic, value, "added to it", "addSet")((p, s) => AddAction(p, s))
      case DdbUpdateExpr.DeleteFromSet(optic, v)  =>
        set(optic, v, "deleted from it", "deleteFromSet")((p, s) => DeleteAction(p, s))
      case DdbUpdateExpr.AppendList(optic, xs)    =>
        items(optic)((p, c) =>
          encodeElements[From](p, c, xs) match {
            case list: AttributeValue.List => SetAction(p, SetOperand.ListAppend(p, list))
            case failure                   => failure.asInstanceOf[Action.Failure[From]]
          }
        )
      case DdbUpdateExpr.PrependList(optic, xs)   =>
        items(optic)((p, c) =>
          encodeElements[From](p, c, xs) match {
            case list: AttributeValue.List => SetAction(p, SetOperand.ListPrepend(p, list))
            case failure                   => failure.asInstanceOf[Action.Failure[From]]
          }
        )
      case _: DdbUpdateExpr.Combine[From]         =>
        Action.Failure(
          new UnsupportedOperation("internal: unflattened Combine")
        ) // unreachable — flatten strips Combine nodes
    }
  }

  // The encoded list, or one failure holding a problem for every element that can't be stored: each element is
  // encoded on its own, so all of them are reported.
  private def encodeElements[From](
    p: ProjectionExpression[From, _],
    c: DynamoDBCodec[Any],
    xs: Iterable[Any]
  ): AnyRef = {
    val encoded                 = List.newBuilder[AttributeValue]
    var problems: List[Problem] = Nil
    val it                      = xs.iterator
    while (it.hasNext)
      DdbExprInterpreter.encode(c, p, it.next()) match {
        case av: AttributeValue =>
          if (DynamoDBCodec.isEmptySet(av)) problems = DdbExprInterpreter.emptySet(p) :: problems else encoded += av
        case problem            => problems = problem.asInstanceOf[Problem] :: problems
      }
    problems.reverse match {
      case head :: tail => Action.Failure[From](::(head, tail))
      case Nil          => AttributeValue.List(encoded.result())
    }
  }
}
