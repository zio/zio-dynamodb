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

import zio.blocks.chunk.Chunk
import zio.dynamodb.ConditionExpression.Operand
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ Problem, UnencodableValue }
import zio.dynamodb.KeyConditionExpr.SortKeyRange
import zio.dynamodb.UpdateExpression.{ Action, SetOperand }

// Gathers the empty sets a leaf query can't send, so the interpreter fails it with one `UnencodableValue` each before
// building a request. DynamoDB has no empty sets, and the AWS conversion leaves them out: harmless for a top-level
// attribute, but it would lose an element of a list or an entry of a map, and leave a condition or update without its value.
private[dynamodb] object EmptySets {

  def isEmptySet(av: AttributeValue): Boolean =
    av match {
      case s: AttributeValue.StringSet => s.value.isEmpty
      case s: AttributeValue.NumberSet => s.value.isEmpty
      case s: AttributeValue.BinarySet => s.value.isEmpty
      case _                           => false
    }

  def apply(query: DynamoDBQuery[_, _]): List[Problem] =
    query match {
      case q: DynamoDBQuery.PutItem            => item(q.item) ::: condition(q.conditionExpression)
      case q: DynamoDBQuery.UpdateItem         => action(q.updateExpression.action) ::: condition(q.conditionExpression)
      case q: DynamoDBQuery.DeleteItem         => condition(q.conditionExpression)
      case q: DynamoDBQuery.ConditionCheck     => condition(q.conditionExpression)
      case q: DynamoDBQuery.Query              => key(q.keyConditionExpr) ::: condition(q.filterExpression)
      case q: DynamoDBQuery.Scan               => condition(q.filterExpression)
      case q: DynamoDBQuery.BatchWriteItem     =>
        var problems: List[Problem] = Nil
        val tables                  = q.requestItems.valuesIterator
        while (tables.hasNext) problems = problems ::: each(tables.next())(batchWriteProblems)
        problems
      case q: DynamoDBQuery.TransactWriteItems => each(q.writeItems)(writeItemProblems)
      case _                                   => Nil
    }

  // Transaction write items can be wrapped, e.g. a High-Level put; check the leaf write inside.
  @scala.annotation.tailrec
  private def writeItem(q: DynamoDBQuery[_, _]): List[Problem] =
    q match {
      case DynamoDBQuery.Map(inner, _) => writeItem(inner)
      case w: WriteNode[_, _]          => writeItem(w.write)
      case c: ConditionCheckBuilder[_] => writeItem(c.check)
      case leaf                        => apply(leaf)
    }

  // Held in vals so passing them to `each` doesn't allocate a closure per call.
  private val writeItemProblems: DynamoDBQuery[Any, Any] => List[Problem] = q => writeItem(q)
  private val batchWriteProblems: Batch.Write => List[Problem]            = {
    case Batch.Put(putItem) => item(putItem)
    case _: Batch.Delete    => Nil
  }
  private val actionProblems: Action[Nothing] => List[Problem]            = a => action(a)

  private def each[A](as: Chunk[A])(f: A => List[Problem]): List[Problem] = {
    var problems: List[Problem] = Nil
    var i                       = 0
    while (i < as.length) {
      val p = f(as(i))
      if (p.nonEmpty) problems = problems ::: p
      i += 1
    }
    problems
  }

  // Every item sent is checked, so this only looks; the paths are worked out once one is found.
  private def item(item: Item): List[Problem] =
    if (!anyInside(item.map)) Nil
    else
      item.map.toList.flatMap { case (name, av) => pathsInside(name, av) }
        .map(path => new UnencodableValue(s"'$path' is an empty set inside a list or map, which DynamoDB can't store"))

  private def anyInside(map: scala.collection.immutable.Map[_, AttributeValue]): Boolean =
    map match {
      case jmap: JMapView[_, _] =>
        val it    = jmap.underlying.values.iterator
        var found = false
        while (!found && it.hasNext) found = holdsEmptySet(it.next().asInstanceOf[AttributeValue])
        found
      case _                    => map.valuesIterator.exists(holdsEmptySet)
    }

  private def holdsEmptySet(av: AttributeValue): Boolean =
    av match {
      case l: AttributeValue.List =>
        val it    = l.value.iterator
        var found = false
        while (!found && it.hasNext) found = isOrHoldsEmptySet(it.next())
        found
      case m: AttributeValue.Map  =>
        if (m.value.isEmpty) false
        else {
          val search = new Search
          m.value.foreachEntry(search)
          search.found
        }
      case _                      => false
    }

  // foreachEntry with this allocates less than the map's iterator.
  private final class Search extends ((AttributeValue.String, AttributeValue) => Unit) {
    var found: Boolean                                              = false
    def apply(key: AttributeValue.String, av: AttributeValue): Unit = if (!found) found = isOrHoldsEmptySet(av)
  }

  private def isOrHoldsEmptySet(av: AttributeValue): Boolean = isEmptySet(av) || holdsEmptySet(av)

  private def pathsInside(path: String, av: AttributeValue): List[String] =
    av match {
      case l: AttributeValue.List =>
        l.value.toList.zipWithIndex.flatMap { case (e, i) => paths(s"$path[$i]", e) }
      case m: AttributeValue.Map  =>
        m.value.toList.flatMap { case (k, v) => paths(s"$path.${k.value}", v) }
      case _                      => Nil
    }

  private def paths(path: String, av: AttributeValue): List[String] =
    if (isEmptySet(av)) List(path) else pathsInside(path, av)

  private def value(what: => String, av: AttributeValue): List[Problem] =
    if (isOrHoldsEmptySet(av))
      List(new UnencodableValue(s"$what uses an empty set, which DynamoDB doesn't have"))
    else Nil

  def inCondition(ce: ConditionExpression[_]): List[Problem] = condition(ce)

  private def condition(ce: Option[ConditionExpression[_]]): List[Problem] =
    ce match {
      case Some(c) => condition(c)
      case None    => Nil
    }

  private def condition(ce: ConditionExpression[_]): List[Problem] =
    ce match {
      case c: ConditionExpression.Between[_]            =>
        value(on(c.left), c.minValue) ::: value(on(c.left), c.maxValue)
      case c: ConditionExpression.In[_]                 => c.values.toList.flatMap(value(on(c.left), _))
      case c: ConditionExpression.Contains[_]           => value(on(c.path), c.value)
      case c: ConditionExpression.BeginsWith[_]         => value(on(c.path), c.value)
      case c: ConditionExpression.And[_]                => condition(c.left) ::: condition(c.right)
      case c: ConditionExpression.Or[_]                 => condition(c.left) ::: condition(c.right)
      case c: ConditionExpression.Not[_]                => condition(c.exprn)
      case c: ConditionExpression.Equals[_]             => comparison(c.left, c.right)
      case c: ConditionExpression.NotEqual[_]           => comparison(c.left, c.right)
      case c: ConditionExpression.LessThan[_]           => comparison(c.left, c.right)
      case c: ConditionExpression.GreaterThan[_]        => comparison(c.left, c.right)
      case c: ConditionExpression.LessThanOrEqual[_]    => comparison(c.left, c.right)
      case c: ConditionExpression.GreaterThanOrEqual[_] => comparison(c.left, c.right)
      case _: ConditionExpression.AttributeExists[_]    => Nil
      case _: ConditionExpression.AttributeNotExists[_] => Nil
      case _: ConditionExpression.AttributeType[_]      => Nil
      case _: ConditionExpression.Failure[_]            => Nil
    }

  private def key(kce: Option[KeyConditionExpr[_]]): List[Problem] =
    kce match {
      case Some(k: KeyConditionExpr.PartitionKeyEquals[_])      => keyValue(k.pk.keyName, k.value)
      case Some(k: KeyConditionExpr.CompositePrimaryKeyExpr[_]) =>
        keyValue(k.pk.pk.keyName, k.pk.value) ::: keyValue(k.sk.sortKey.keyName, k.sk.value)
      case Some(k: KeyConditionExpr.KeyRangeExpr[_])            => keyValue(k.pk.pk.keyName, k.pk.value) ::: sortKey(k.sk)
      case Some(_: KeyConditionExpr.Failure[_])                 => Nil
      case None                                                 => Nil
    }

  private def sortKey(sk: SortKeyRange[_, _]): List[Problem] =
    sk match {
      case e: SortKeyRange.GreaterThan[_, _]        => keyValue(e.sortKey.keyName, e.value)
      case e: SortKeyRange.LessThan[_, _]           => keyValue(e.sortKey.keyName, e.value)
      case e: SortKeyRange.LessThanOrEqual[_, _]    => keyValue(e.sortKey.keyName, e.value)
      case e: SortKeyRange.GreaterThanOrEqual[_, _] => keyValue(e.sortKey.keyName, e.value)
      case e: SortKeyRange.Between[_, _]            =>
        keyValue(e.sortKey.keyName, e.min) ::: keyValue(e.sortKey.keyName, e.max)
      case e: SortKeyRange.BeginsWith[_, _]         => keyValue(e.sortKey.keyName, e.value)
    }

  private def keyValue(name: String, av: AttributeValue): List[Problem] = value(s"the key condition on '$name'", av)

  private def on(path: ProjectionExpression[_, _]): String = s"a condition on '$path'"

  private def on(operand: Operand[_, _]): String =
    operand match {
      case o: Operand.ProjectionExpressionOperand[_] => on(o.pe)
      case o: Operand.Size[_, _]                     => on(o.path)
      case _: Operand.ValueOperand[_]                => "a condition"
    }

  private def comparison(left: Operand[_, _], right: Operand[_, _]): List[Problem] =
    operand(left, right) ::: operand(right, left)

  private def operand(op: Operand[_, _], other: Operand[_, _]): List[Problem] =
    op match {
      case v: Operand.ValueOperand[_] => value(on(other), v.value)
      case _                          => Nil
    }

  private def action(a: Action[_]): List[Problem] =
    a match {
      case Action.Actions(actions)      => each(actions)(actionProblems)
      case Action.SetAction(path, op)   => setOperand(path, op)
      case Action.AddAction(path, v)    => value(s"the update of '$path'", v)
      case Action.DeleteAction(path, v) => value(s"the update of '$path'", v)
      case Action.RemoveAction(_)       => Nil
      case Action.Failure(_)            => Nil
    }

  private def setOperand(path: ProjectionExpression[_, _], op: SetOperand[_]): List[Problem] =
    op match {
      case SetOperand.Minus(l, r)       => setOperand(path, l) ::: setOperand(path, r)
      case SetOperand.Plus(l, r)        => setOperand(path, l) ::: setOperand(path, r)
      case SetOperand.ValueOperand(v)   => value(s"the update of '$path'", v)
      case SetOperand.ListAppend(_, v)  => value(s"the update of '$path'", v)
      case SetOperand.ListPrepend(_, v) => value(s"the update of '$path'", v)
      case SetOperand.IfNotExists(_, v) => value(s"the update of '$path'", v)
      case SetOperand.PathOperand(_)    => Nil
    }
}
