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
import zio.blocks.schema.{ DynamicOptic, Optic }
import zio.dynamodb.blocks.schema.DynamoDBCodec
import zio.dynamodb.{ AttributeValue, KeyConditionExpr, PartitionKey, ProjectionExpression, SortKey }
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ InvalidPath, Problem, UnencodableValue, UnsupportedOperation }

/**
 * Interprets a [[DdbKeyExpr]][S] into a [[KeyConditionExpr]][S].
 *
 *  Field references and literal values are both resolved against the calling table's codec
 *  through its [[ExprCtx]], as `.where` / `.filter` are, so key conditions, filters and the
 *  stored item agree on names and encodings by construction.
 *
 *  Only single-segment optics (top-level fields) are valid as partition or sort keys; a
 *  multi-segment path returns a Left with an `InvalidPath` problem.
 */
private[dynamodb] object DdbKeyExprInterpreter {

  // -- PrimaryKey -------------------------------------------------------------

  // Each key shape is its own small method, so the JIT can inline the one a call site uses and remove the
  // intermediate allocations. Every component is interpreted even when another fails, so a `Left` holds all of
  // the key's problems.
  def toPrimaryKeyExpr[S](
    expr: DdbKeyExpr.PrimaryKey[S],
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr.PrimaryKeyExpr[S]] =
    expr match {
      case DdbKeyExpr.PartitionKeyEquals(optic, value) => partitionKeyEquals(optic, value, ctx)
      case DdbKeyExpr.Composite(pkExpr, skEq)          => composite(pkExpr, skEq, ctx)
    }

  private def partitionKeyEquals[S](
    optic: Optic[S, _],
    value: Any,
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr.PartitionKeyEquals[S]] =
    keyField(optic, ctx) match {
      case Right(pk) =>
        encode(pk, value) match {
          case av: AttributeValue =>
            Right(KeyConditionExpr.PartitionKeyEquals[S](PartitionKey[S, Any](keyName(pk)), av))
          case problem            => Left(QueryBuilderError(problem.asInstanceOf[Problem]))
        }
      case left      => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
    }

  private def sortKeyEquals[S](
    optic: Optic[S, _],
    value: Any,
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr.SortKeyEquals[S]] =
    keyField(optic, ctx) match {
      case Right(sk) =>
        encode(sk, value) match {
          case av: AttributeValue => Right(KeyConditionExpr.SortKeyEquals[S](SortKey[S, Any](keyName(sk)), av))
          case problem            => Left(QueryBuilderError(problem.asInstanceOf[Problem]))
        }
      case left      => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
    }

  private def composite[S](
    pkExpr: DdbKeyExpr.PartitionKeyEquals[S, _],
    skEq: DdbKeyExpr.SortKeyEquals[S, _],
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr.PrimaryKeyExpr[S]] = {
    val pk = partitionKeyEquals(pkExpr.optic, pkExpr.value, ctx)
    val sk = sortKeyEquals(skEq.optic, skEq.value, ctx)
    pk match {
      case Right(pkNode) =>
        sk match {
          case Right(skNode) => Right(KeyConditionExpr.CompositePrimaryKeyExpr[S](pkNode, skNode))
          case left          => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
        }
      case Left(error)   => Left(withProblemsOf(error, sk))
    }
  }

  // -- Full DdbKeyExpr (adds KeyRange) --------------------------------------

  def toKeyConditionExpr[S](expr: DdbKeyExpr[S], ctx: ExprCtx): Either[QueryBuilderError, KeyConditionExpr[S]] =
    expr match {
      case pk: DdbKeyExpr.PrimaryKey[S]         => toPrimaryKeyExpr(pk, ctx)
      case DdbKeyExpr.KeyRange(pkExpr, skRange) => keyRange(pkExpr, skRange, ctx)
    }

  private def keyRange[S](
    pkExpr: DdbKeyExpr.PartitionKeyEquals[S, _],
    skRange: DdbKeyExpr.SortKeyRange[S],
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr[S]] = {
    val pk = partitionKeyEquals(pkExpr.optic, pkExpr.value, ctx)
    val sk = toSortKeyRange[S](skRange, ctx)
    pk match {
      case Right(pkNode) =>
        sk match {
          case Right(skNode) => Right(KeyConditionExpr.KeyRangeExpr[S](pkNode, skNode))
          case left          => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
        }
      case Left(error)   => Left(withProblemsOf(error, sk))
    }
  }

  // For callers without a `Table` (tests); allocates a one-off `ExprCtx`, unlike the `Table` path.
  def toKeyConditionExpr[S](
    expr: DdbKeyExpr[S],
    codec: DynamoDBCodec[S]
  ): Either[QueryBuilderError, KeyConditionExpr[S]] =
    toKeyConditionExpr(expr, new ExprCtx(codec))

  // -- Helpers -------------------------------------------------------------

  // A key optic's attribute name (always a `Name` segment) and the codec its value encodes
  // with. A valid key optic is a single top-level field, so the common case returns the table codec's
  // prebuilt `CodecAtSegment` as is - no allocation. Anything else resolves the full path and is rejected unless it
  // came out as a single top-level attribute.
  private def keyField[S, A](
    optic: Optic[S, A],
    ctx: ExprCtx
  ): Either[QueryBuilderError, DynamoDBCodec.CodecAtSegment] =
    keyFieldOrMessage(optic, ctx) match {
      case Left(message) => Left(QueryBuilderError(new InvalidPath(message)))
      case right         => right.asInstanceOf[Either[QueryBuilderError, DynamoDBCodec.CodecAtSegment]]
    }

  private def keyFieldOrMessage[S, A](
    optic: Optic[S, A],
    ctx: ExprCtx
  ): Either[String, DynamoDBCodec.CodecAtSegment] = {
    val nodes = optic.toDynamic.nodes
    if (nodes.length == 1)
      nodes.head match {
        case field: DynamicOptic.Node.Field =>
          val atSegment = ctx.topLevelField(field)
          atSegment match {
            case Right(st) if !st.segment.isInstanceOf[DynamoDBCodec.Segment.Name] =>
              Left(s"key field must be a single top-level field, got: $optic")
            case _                                                                 => atSegment
          }
        case _                              => fallback(optic, ctx)
      }
    else fallback(optic, ctx)
  }

  private def fallback[S, A](optic: Optic[S, A], ctx: ExprCtx): Either[String, DynamoDBCodec.CodecAtSegment] =
    ctx.at(optic) match {
      case Right(r)    =>
        r.path match {
          case ProjectionExpression.MapElement(ProjectionExpression.Root, key) =>
            DynamoDBCodec.codecAtSegment(DynamoDBCodec.Segment.Name(key), r.codec)
          case pe                                                              =>
            Left(s"key field must be a single top-level field, got path: $pe")
        }
      case Left(error) => Left(error)
    }

  private def keyName(atSegment: DynamoDBCodec.CodecAtSegment): String =
    atSegment.segment match {
      case DynamoDBCodec.Segment.Name(name) => name
      case other                            => other.toString // unreachable: keyField only returns Name segments
    }

  // A range needs the stored key to sort as its values do.
  private def orderedKeyField[S, A](
    optic: Optic[S, A],
    ctx: ExprCtx
  ): Either[QueryBuilderError, DynamoDBCodec.CodecAtSegment] =
    keyField(optic, ctx) match {
      case Right(sk) if sk.codec.storesNumberAsBinary =>
        val path = ProjectionExpression.MapElement(ProjectionExpression.Root, keyName(sk))
        Left(QueryBuilderError(DdbExprInterpreter.numberStoredAsBinary(path)))
      case other                                      => other
    }

  private def toSortKeyRange[S](
    sortKey: DdbKeyExpr.SortKeyRange[S],
    ctx: ExprCtx
  ): Either[QueryBuilderError, KeyConditionExpr.SortKeyRange[S, _]] =
    sortKey match {
      case DdbKeyExpr.SortKeyRange.Gt(optic, value)          =>
        range[S](orderedKeyField(optic, ctx), value)((sk, v) => KeyConditionExpr.SortKeyRange.GreaterThan(sk, v))
      case DdbKeyExpr.SortKeyRange.Gte(optic, value)         =>
        range[S](orderedKeyField(optic, ctx), value)((sk, v) => KeyConditionExpr.SortKeyRange.GreaterThanOrEqual(sk, v))
      case DdbKeyExpr.SortKeyRange.Lt(optic, value)          =>
        range[S](orderedKeyField(optic, ctx), value)((sk, v) => KeyConditionExpr.SortKeyRange.LessThan(sk, v))
      case DdbKeyExpr.SortKeyRange.Lte(optic, value)         =>
        range[S](orderedKeyField(optic, ctx), value)((sk, v) => KeyConditionExpr.SortKeyRange.LessThanOrEqual(sk, v))
      case DdbKeyExpr.SortKeyRange.Between(optic, lo, hi)    =>
        orderedKeyField(optic, ctx) match {
          case Right(sk) => between[S](sk, lo, hi)
          case left      => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
        }
      case DdbKeyExpr.SortKeyRange.BeginsWith(optic, prefix) =>
        keyField(optic, ctx) match {
          case Right(sk) =>
            Right(KeyConditionExpr.SortKeyRange.BeginsWith(SortKey[S, Any](keyName(sk)), AttributeValue.String(prefix)))
          case left      => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
        }
    }

  // Both bounds are encoded, so a range where both fail reports both.
  private def between[S](
    sk: DynamoDBCodec.CodecAtSegment,
    lo: Any,
    hi: Any
  ): Either[QueryBuilderError, KeyConditionExpr.SortKeyRange[S, _]] = {
    val loValue = encode(sk, lo)
    val hiValue = encode(sk, hi)
    loValue match {
      case l: AttributeValue =>
        hiValue match {
          case h: AttributeValue => Right(KeyConditionExpr.SortKeyRange.Between(SortKey[S, Any](keyName(sk)), l, h))
          case problem           => Left(QueryBuilderError(problem.asInstanceOf[Problem]))
        }
      case problem           =>
        val error = QueryBuilderError(problem.asInstanceOf[Problem])
        Left(hiValue match {
          case other: Problem => error ++ QueryBuilderError(other)
          case _              => error
        })
    }
  }

  private def range[S](field: Either[QueryBuilderError, DynamoDBCodec.CodecAtSegment], value: Any)(
    node: (SortKey[S, Any], AttributeValue) => KeyConditionExpr.SortKeyRange[S, _]
  ): Either[QueryBuilderError, KeyConditionExpr.SortKeyRange[S, _]] =
    field match {
      case Right(sk) =>
        encode(sk, value) match {
          case av: AttributeValue => Right(node(SortKey[S, Any](keyName(sk)), av))
          case problem            => Left(QueryBuilderError(problem.asInstanceOf[Problem]))
        }
      case left      => left.asInstanceOf[Either[QueryBuilderError, Nothing]]
    }

  // A failed component's error, with the other component's problems added when it failed too.
  private def withProblemsOf(error: QueryBuilderError, other: Either[QueryBuilderError, Any]): QueryBuilderError =
    other match {
      case Left(more) => error ++ more
      case _          => error
    }

  // The encoded value, or a problem: an UnencodableValue when the encoder throws, or an UnsupportedOperation when the
  // field is stored as anything but a string, number or binary, the only key types DynamoDB accepts. Untyped, so a key
  // that encodes to one of those allocates nothing extra.
  private def encode(key: DynamoDBCodec.CodecAtSegment, value: Any): AnyRef =
    encodeValue(key, value) match {
      case av @ (_: AttributeValue.String | _: AttributeValue.Number | _: AttributeValue.Binary) => av
      case av: AttributeValue                                                                    => notAKeyType(key, av)
      case null                                                                                  => codecReturnedNull(key)
      case problem                                                                               => problem
    }

  // Only a broken hand-written codec returns null; without this it would surface later as a NullPointerException.
  private def codecReturnedNull(key: DynamoDBCodec.CodecAtSegment): Problem =
    new UnencodableValue(s"the value for key '${keyName(key)}' can't be stored: its codec returned null")

  // An encoder has no other way to fail than throwing; the catch only hands off, keeping this method small.
  private def encodeValue(key: DynamoDBCodec.CodecAtSegment, value: Any): AnyRef =
    try key.codec.encoder(value)
    catch { case e: Throwable => unencodable(key, e) }

  private def unencodable(key: DynamoDBCodec.CodecAtSegment, e: Throwable): Problem =
    if (NonFatal(e)) new UnencodableValue(s"the value for key '${keyName(key)}' can't be stored: ${e.getMessage}")
    else throw e

  private def notAKeyType(key: DynamoDBCodec.CodecAtSegment, av: AttributeValue): Problem =
    new UnsupportedOperation(
      s"key '${keyName(key)}' is stored as ${storedAs(av)}; a DynamoDB key must be a string, number or binary"
    )

  private def storedAs(av: AttributeValue): String =
    av match {
      case _: AttributeValue.Map                                                                   => "a map"
      case _: AttributeValue.List                                                                  => "a list"
      case _: AttributeValue.Bool                                                                  => "a boolean"
      case AttributeValue.Null                                                                     => "null"
      case _: AttributeValue.StringSet | _: AttributeValue.NumberSet | _: AttributeValue.BinarySet => "a set"
      case other                                                                                   => other.getClass.getSimpleName
    }
}
