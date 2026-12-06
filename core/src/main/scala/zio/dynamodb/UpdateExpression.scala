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

import zio.blocks.chunk.{ Chunk, ChunkBuilder }
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.UpdateExpression.Action.Actions

/*

https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.UpdateExpressions.html
-------------------------------------------------------------
update-expression ::=
    [ SET action [, action] ... ]
    [ REMOVE action [, action] ...]
    [ ADD action [, action] ... ]
    [ DELETE action [, action] ...]
-------------------------------------------------------------
set-action ::=
    path = value

value ::=
    operand
    | operand '+' operand
    | operand '-' operand

operand ::=
    path | function

function
    list_append (list1, list2)   // applies only to lists
    if_not_exists (path, value)
-------------------------------------------------------------
remove-action ::=
    path
-------------------------------------------------------------
add-action ::=   // Note: The ADD action supports only number and set data types.
    path value
-------------------------------------------------------------
delete-action ::=
    path value
-------------------------------------------------------------
 */

/**
 * A DynamoDB update expression, wrapping one composed [[UpdateExpression.Action]] —
 * `updateItem`'s second argument. Built by combining `ProjectionExpression`/`Lens`-attached
 * operators (`.set`, `.add`, `.appendList`, `.deleteFromSet`, `.remove`, ...) with `+`; never
 * constructed directly.
 */
final case class UpdateExpression[-A](action: Action[A]) extends Renderable { self =>
  def render: AliasMapRender[String] =
    action.render
}

/**
 * Every [[UpdateExpression.Action]] case (`SetAction`, `AddAction`, `RemoveAction`,
 * `DeleteAction`, `Actions`) and their operands.
 */
object UpdateExpression {

  def collectFailures(action: Action[_]): List[DynamoDBError.QueryBuilderError.Problem] =
    action match {
      case Action.Failure(problems) => problems
      case Action.Actions(chunk)    => chunk.toList.flatMap(collectFailures)
      case _                        => Nil
    }

  sealed trait Action[-From] { self =>

    def +[A1 <: From](that: RenderableAction[A1]): Action[A1]

    def render: AliasMapRender[String] = {
      def generateActionsStatements[A <: RenderableAction[_]](chunk: Chunk[A]) =
        chunk.foldLeft(AliasMapRender.empty.map(_ => "")) { case (acc, action) =>
          acc.zipWith(action.miniRender) { case (acc, action) =>
            if (acc.isEmpty) action
            else acc ++ "," ++ action
          }
        }

      self match {
        case Actions(actions)                 =>
          val (sets, removes, adds, deletes) = collectActions(actions)

          for {
            set    <- generateActionsStatements(sets)
                        .map(s => if (s.isEmpty) s else "set " ++ s)
            remove <- generateActionsStatements(removes)
                        .map(s => if (s.isEmpty) s else "remove " ++ s)
            add    <- generateActionsStatements(adds)
                        .map(s => if (s.isEmpty) s else "add " ++ s)
            delete <- generateActionsStatements(deletes)
                        .map(s => if (s.isEmpty) s else "delete " ++ s)
          } yield List(set, remove, add, delete).filter(_.nonEmpty).mkString(" ")
        case Action.SetAction(path, operand)  =>
          for {
            s    <- operand.render
            path <- AliasMapRender.getOrInsert(path)
          } yield s"set $path = $s"
        case Action.RemoveAction(path)        => AliasMapRender.getOrInsert(path).map(path => s"remove $path")
        case Action.AddAction(path, value)    =>
          for {
            path <- AliasMapRender.getOrInsert(path)
            v    <- AliasMapRender.getOrInsert(value)
          } yield s"add $path $v"
        case Action.DeleteAction(path, value) =>
          for {
            path <- AliasMapRender.getOrInsert(path)
            v    <- AliasMapRender.getOrInsert(value)
          } yield s"delete $path $v"
        case Action.Failure(_)                => AliasMapRender.succeed("")
      }
    }

    def collectActions(actions: Chunk[RenderableAction[_]]) = {
      val sets    = ChunkBuilder.make[Action.SetAction[_, _]]()
      val removes = ChunkBuilder.make[Action.RemoveAction[_]]()
      val adds    = ChunkBuilder.make[Action.AddAction[_]]()
      val deletes = ChunkBuilder.make[Action.DeleteAction[_]]()

      actions.foreach {
        case set: Action.SetAction[_, _]    => sets += set
        case remove: Action.RemoveAction[_] => removes += remove
        case add: Action.AddAction[_]       => adds += add
        case delete: Action.DeleteAction[_] => deletes += delete
        case _: Action.Failure[_]           => () // guarded by validateAction in the interpreter
      }
      (sets.result(), removes.result(), adds.result(), deletes.result())
    }

  }

  sealed trait RenderableAction[-A] extends Action[A] { self =>
    override def +[A1 <: A](that: RenderableAction[A1]): Action[A1] = Actions(Chunk(self, that))

    def miniRender: AliasMapRender[String] =
      self match {
        case Action.SetAction(path, operand)  =>
          for {
            path <- AliasMapRender.getOrInsert(path)
            s    <- operand.render
          } yield s"$path = $s"
        case Action.RemoveAction(path)        => AliasMapRender.getOrInsert(path)
        case Action.AddAction(path, value)    =>
          for {
            path <- AliasMapRender.getOrInsert(path)
            v    <- AliasMapRender.getOrInsert(value)
          } yield s"$path $v"
        case Action.DeleteAction(path, value) =>
          for {
            path <- AliasMapRender.getOrInsert(path)
            v    <- AliasMapRender.getOrInsert(value)
          } yield s"$path $v"
        case Action.Failure(_)                => AliasMapRender.succeed("")
      }

  }
  object Action {

    private[dynamodb] final case class Actions[A](actions: Chunk[RenderableAction[A]]) extends Action[A] { self =>
      override def +[A1 <: A](that: RenderableAction[A1]): Action[A1] = Actions(actions :+ that)

      def ++[A1 <: A](that: Actions[A1]): Actions[A1] = Actions(actions ++ that.actions)
    }

    /**
     * Modifying or Adding item Attributes
     */
    private[dynamodb] final case class SetAction[From, A](path: ProjectionExpression[From, A], operand: SetOperand[A])
        extends RenderableAction[From]

    /**
     * Removing Attributes from an item
     */
    private[dynamodb] final case class RemoveAction[A](path: ProjectionExpression[A, _]) extends RenderableAction[A]

    /**
     * Updating Numbers and Sets
     */
    private[dynamodb] final case class AddAction[A](path: ProjectionExpression[A, _], value: AttributeValue)
        extends RenderableAction[A]

    /**
     * Delete Elements from a Set
     */
    private[dynamodb] final case class DeleteAction[A](path: ProjectionExpression[A, _], value: AttributeValue)
        extends RenderableAction[A]

    // Holds a list so one action can report several problems, e.g. every list element that can't be stored.
    private[dynamodb] final case class Failure[-From](problems: ::[DynamoDBError.QueryBuilderError.Problem])
        extends RenderableAction[From] {
      override def miniRender: AliasMapRender[String] = AliasMapRender.succeed("")
    }

    private[dynamodb] object Failure {
      def apply[From](problem: DynamoDBError.QueryBuilderError.Problem): Failure[From] = Failure(::(problem, Nil))
    }
  }

  sealed trait SetOperand[-To] { self =>
    import SetOperand._

    def +[A <: To](that: SetOperand[A]): SetOperand[A] = Plus(self, that)
    def -[A <: To](that: SetOperand[A]): SetOperand[A] = Minus(self, that)

    def render: AliasMapRender[String] =
      self match {
        case Minus(left, right)                                                   =>
          left.render
            .zipWith(right.render) { case (l, r) => s"$l - $r" }
        case Plus(left, right)                                                    =>
          left.render
            .zipWith(right.render) { case (l, r) => s"$l + $r" }
        case ValueOperand(value)                                                  => AliasMapRender.getOrInsert(value).map(identity)
        case PathOperand(path)                                                    => AliasMapRender.getOrInsert(path)
        case ListAppend(projectionExpression, list)                               =>
          for {
            pe   <- AliasMapRender.getOrInsert(projectionExpression)
            list <- AliasMapRender.getOrInsert(list)
          } yield s"list_append($pe, $list)"
        case ListPrepend(projectionExpression, list)                              =>
          for {
            pe   <- AliasMapRender.getOrInsert(projectionExpression)
            list <- AliasMapRender.getOrInsert(list)
          } yield s"list_append($list, $pe)"
        case IfNotExists(projectionExpression: ProjectionExpression[_, _], value) =>
          for {
            pe <- AliasMapRender.getOrInsert(projectionExpression)
            v  <- AliasMapRender.getOrInsert(value)
          } yield s"if_not_exists($pe, $v)"
      }

  }
  object SetOperand {

    private[dynamodb] final case class Minus[A](left: SetOperand[A], right: SetOperand[A]) extends SetOperand[A]
    private[dynamodb] final case class Plus[A](left: SetOperand[A], right: SetOperand[A])  extends SetOperand[A]
    private[dynamodb] final case class ValueOperand[A](value: AttributeValue)              extends SetOperand[A]
    private[dynamodb] final case class PathOperand[A](path: ProjectionExpression[_, A])    extends SetOperand[A]

    // functions
    // list_append takes two arguments, currently just assuming that we'll be using this to append to an existing item
    private[dynamodb] final case class ListAppend[A](
      projectionExpression: ProjectionExpression[_, A],
      list: AttributeValue.List
    ) extends SetOperand[A]
    private[dynamodb] final case class ListPrepend[A](
      projectionExpression: ProjectionExpression[_, A],
      list: AttributeValue.List
    ) extends SetOperand[A]
    private[dynamodb] final case class IfNotExists[A](path: ProjectionExpression[_, A], value: AttributeValue)
        extends SetOperand[A]
  }

}
