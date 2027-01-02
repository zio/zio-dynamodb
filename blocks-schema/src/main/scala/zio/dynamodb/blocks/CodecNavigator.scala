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

package zio.dynamodb.blocks

import zio.blocks.schema.DynamicOptic
import zio.dynamodb.ProjectionExpression
import zio.dynamodb.blocks.schema.DynamoDBCodec

/**
 * Resolves an optic path against the codec that writes the item: the DynamoDB attribute path and the
 * codec at that position. Names, discriminators and per-position overrides therefore always match what
 * the codec encodes.
 */
private[dynamodb] object CodecNavigator {

  // As on `DynamoDBCodec.CodecAtSegment`: `missingIsEmpty` and `aliasPaths` (the same attribute under its older names)
  // when the path ends at a record field or inside its value (e.g. `Some(...).value`), the other flags when it ends
  // exactly at a record field. `oneOfCases` when it ends at a sealed trait's case or a side of an `Either`, or inside its value. `inOption` when it
  // ends inside an `Option`'s value, and `noneIsNull` if the attribute then holds NULL for `None`, rather than being absent.
  final class Resolved(
    val path: ProjectionExpression[_, _],
    val codec: DynamoDBCodec[Any],
    val missingIsEmpty: Boolean,
    val omitsNone: Boolean,
    val missingIsNone: Boolean,
    val nullSentinel: Boolean,
    val aliasPaths: List[ProjectionExpression[_, _]],
    val oneOfCases: Boolean,
    val inOption: Boolean,
    val noneIsNull: Boolean
  )

  def resolve(codec: DynamoDBCodec[_], optic: DynamicOptic): Either[String, Resolved] = {
    var path: ProjectionExpression[_, _] = ProjectionExpression.Root
    var current: DynamoDBCodec[Any]      = codec.asInstanceOf[DynamoDBCodec[Any]]
    val nodes                            = optic.nodes
    var error: String                    = null
    var missingIsEmpty                   = false
    var omitsNone                        = false
    var missingIsNone                    = false
    var nullSentinel                     = false
    var aliasPaths                       = List.empty[ProjectionExpression[_, _]]
    var oneOfCases                       = false
    var inOption                         = false
    var leavesOutNone                    = false
    var idx                              = 0
    while (idx < nodes.length && (error eq null)) {
      val node = nodes(idx)
      // A traversal reaches every element, value or key at once, which no single attribute path names.
      if (
        (node eq DynamicOptic.Node.Elements) || (node eq DynamicOptic.Node.MapValues) ||
        (node eq DynamicOptic.Node.MapKeys)
      ) error = s"'$path' is followed by a traversal ($node), which has no single DynamoDB attribute path"
      else
        current.codecAt(node) match {
          case Right(atSegment) =>
            atSegment.segment match {
              case DynamoDBCodec.Segment.Name(name)   =>
                val parent = path
                aliasPaths = atSegment.aliases.map(ProjectionExpression.MapElement(parent, _))
                path = ProjectionExpression.MapElement(parent, name)
                missingIsEmpty = atSegment.missingIsEmpty
                omitsNone = atSegment.omitsNone
                leavesOutNone = atSegment.omitsNone
                inOption = false
                missingIsNone = atSegment.missingIsNone
                nullSentinel = atSegment.nullSentinel
                oneOfCases = atSegment.oneOfCases
              case DynamoDBCodec.Segment.Index(index) =>
                path = ProjectionExpression.ListElement(path, index)
                aliasPaths = Nil
                oneOfCases = false
                inOption = false
                leavesOutNone = false
                missingIsEmpty = false
                omitsNone = false
                missingIsNone = false
                nullSentinel = false
              // Inside the field's value (e.g. `Some(...).value`), so the path no longer ends at the field itself.
              case DynamoDBCodec.Segment.Transparent  =>
                if (current.nullIsNone) {
                  inOption = true
                  // An `Option` inside another: only the outer `None` is left out of the item, the inner one is NULL.
                  if (atSegment.codec.nullIsNone && (atSegment.codec ne current)) leavesOutNone = false
                }
                omitsNone = false
                missingIsNone = false
                nullSentinel = false
            }
            current = atSegment.codec
          case Left(msg)        => error = msg
        }
      idx += 1
    }
    if (error ne null) Left(error)
    else
      Right(
        new Resolved(
          path,
          current,
          missingIsEmpty,
          omitsNone,
          missingIsNone,
          nullSentinel,
          aliasPaths,
          oneOfCases,
          inOption,
          noneIsNull = inOption && !leavesOutNone
        )
      )
  }
}
