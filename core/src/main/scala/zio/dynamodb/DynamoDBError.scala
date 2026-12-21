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
import scala.util.control.NoStackTrace

/**
 * Root of every typed error this library can raise in an interpreter's effect channel.
 * Extends `RuntimeException` (so it composes with each interpreter's own effect type — `Task`, CE's
 * `IO`, `Future` — and is caught by `case e: Exception` handlers, like the AWS SDK's own
 * exceptions) but mixes in `NoStackTrace`, since these are expected, structured failures
 * rather than exceptional JVM conditions — a stack trace would be noise, not signal.
 *
 * Cases: [[DynamoDBError.QueryBuilderError]] (the query was built wrongly; raised before the
 * request is sent), [[DynamoDBError.ConditionFailed]] (a write's condition was false),
 * [[DynamoDBError.DecodingError]] (a stored item doesn't decode) and
 * [[DynamoDBError.TransactionCancelled]] (DynamoDB cancelled a transaction). Batch
 * operations deliberately don't raise `DynamoDBError` for partial failure — see
 * `Batch.GetResult`/`Batch.WriteResult`'s errors-as-values design instead.
 */
sealed trait DynamoDBError extends RuntimeException with NoStackTrace with Product with Serializable {
  def message: String
  override def getMessage: String = message
}

/**
 * The [[DynamoDBError]] cases and the types they hold.
 */
object DynamoDBError {

  /**
   * The query was built wrongly. The query still builds; this is raised when it's run, before that
   * operation's request is sent, and holds every problem found in the operation (each item, for a
   * batch or a transaction). The two sides of a `zipPar` are checked separately. New problem kinds
   * may be added, so match on the ones you handle and keep a fallback.
   */
  final case class QueryBuilderError(problems: ::[QueryBuilderError.Problem]) extends DynamoDBError {
    def message: String = problems.iterator.map(_.message).mkString("; ")

    def ++(that: QueryBuilderError): QueryBuilderError =
      QueryBuilderError(::(problems.head, problems.tail ::: that.problems))
  }

  object QueryBuilderError {

    private[dynamodb] def apply(problem: Problem): QueryBuilderError = QueryBuilderError(::(problem, Nil))

    private[dynamodb] def fromList(problems: List[Problem]): Option[QueryBuilderError] =
      problems match {
        case head :: tail => Some(QueryBuilderError(::(head, tail)))
        case Nil          => None
      }

    /**
     * One thing wrong with a query. Not a case class, so fields can be added to a kind later
     * without breaking code that matches on it: match on the type (`case p: InvalidPath`).
     */
    sealed abstract class Problem(val message: String) extends Serializable {
      override def equals(that: Any): Boolean =
        that match {
          case p: Problem => (p.getClass eq getClass) && p.message == message
          case _          => false
        }
      override def hashCode: Int              = getClass.hashCode * 31 + message.hashCode
      override def toString: String           = s"${getClass.getSimpleName}($message)"
    }

    /** A request parameter set on an operation it has no effect on, e.g. `.where` on a `scan`. */
    final class UnsupportedRequestParameter private[dynamodb] (message: String) extends Problem(message)

    /** A `query` with no `.whereKey`. */
    final class MissingKeyCondition private[dynamodb] (message: String) extends Problem(message)

    final class UnbatchableQuery private[dynamodb] (message: String) extends Problem(message)

    /** An attribute path or key name that is invalid, or doesn't exist in the table's codec. */
    final class InvalidPath private[dynamodb] (message: String) extends Problem(message)

    /** An operation that doesn't suit how the field is stored, e.g. `increment` on a field not stored as a number. */
    final class UnsupportedOperation private[dynamodb] (message: String) extends Problem(message)

    /** A value that can't be stored, e.g. a `NaN` number. */
    final class UnencodableValue private[dynamodb] (message: String) extends Problem(message)

    /** An invalid `.segment(index, total)`: `total` below 1, or `index` outside `[0, total)`. */
    final class InvalidScanSegment private[dynamodb] (message: String) extends Problem(message)

    /** A transaction that can't be sent: not 1 to 100 items, an item it can't hold, or a `conditionCheck` run on its own. */
    final class InvalidTransaction private[dynamodb] (message: String) extends Problem(message)

    /** A batch that can't be sent: more than 100 keys in a batch get, or more than 25 writes in a batch write. */
    final class InvalidBatch private[dynamodb] (message: String) extends Problem(message)
  }

  // Combines the errors of independent parts of one operation (batch or transaction items): every
  // `QueryBuilderError`'s problems are kept; any other error is raised as it is.
  private[dynamodb] def combine(first: DynamoDBError, second: DynamoDBError): DynamoDBError =
    (first, second) match {
      case (a: QueryBuilderError, b: QueryBuilderError) => a ++ b
      case (_: QueryBuilderError, other)                => other
      case (other, _)                                   => other
    }

  /**
   * DynamoDB cancelled a transaction. When raised by the library, the inherited `getCause` is the
   * AWS SDK `TransactionCanceledException` it was translated from.
   */
  final case class TransactionCancelled(reasons: Chunk[CancellationReason]) extends DynamoDBError {
    def message: String = reasons.map(_.describe).mkString("; ")
  }

  /**
   * One cancellation reason from a failed `TransactWriteItems` call. `item` is the item as it was, for
   * an action that returned it on failure (the default for conditional writes and condition checks).
   */
  final case class CancellationReason(
    code: CancellationCode,
    message: Option[String],
    item: Option[Item]
  ) {
    def describe: String = s"[${code.value}]${message.fold("")(m => s" $m")}"
  }

  /**
   * DynamoDB's documented transaction cancellation reason codes, with `Other` for any code added
   * later. `NoError` is the item-level `"None"` code: that action didn't cause the cancellation.
   */
  sealed abstract class CancellationCode(val value: String) extends Product with Serializable

  object CancellationCode {
    case object NoError                                extends CancellationCode("None")
    case object ConditionalCheckFailed                 extends CancellationCode("ConditionalCheckFailed")
    case object ItemCollectionSizeLimitExceeded        extends CancellationCode("ItemCollectionSizeLimitExceeded")
    case object TransactionConflict                    extends CancellationCode("TransactionConflict")
    case object ProvisionedThroughputExceeded          extends CancellationCode("ProvisionedThroughputExceeded")
    case object ThrottlingError                        extends CancellationCode("ThrottlingError")
    case object ValidationError                        extends CancellationCode("ValidationError")
    final case class Other(override val value: String) extends CancellationCode(value)

    private val known: Map[String, CancellationCode] =
      List(
        NoError,
        ConditionalCheckFailed,
        ItemCollectionSizeLimitExceeded,
        TransactionConflict,
        ProvisionedThroughputExceeded,
        ThrottlingError,
        ValidationError
      ).map(c => c.value -> c).toMap

    def fromString(code: String): CancellationCode = known.getOrElse(code, Other(code))
  }

  /**
   * A write's condition expression evaluated to false. `item` holds the item as it was when
   * the write asked for it, which conditional writes do by default. When raised by the
   * library, the inherited `getCause` is the AWS SDK `ConditionalCheckFailedException` it was
   * translated from.
   */
  final case class ConditionFailed(message: String, item: Option[Item]) extends DynamoDBError

  /**
   * Composite decoding failure: one or more [[DecodingError.Cause]] entries.
   *
   *  Backed by `Array[Cause]` so the codec deriver can convert an
   *  `ArrayBuffer[Cause]` to a `DecodingError` with a single `toArray` call
   *  and no cons-cell allocation.  Use `++` to merge two errors; use the
   *  companion factory methods to construct single-failure instances.
   */
  final class DecodingError private ( // TODO: should this be public????
    private[dynamodb] val underlying: Array[DecodingError.Cause]
  ) extends DynamoDBError
      with Product
      with Serializable {

    def causes: Chunk[DecodingError.Cause] = Chunk.fromArray(underlying)

    def message: String = underlying.iterator.map(_.message).mkString("; ")

    def ++(other: DecodingError): DecodingError =
      new DecodingError(underlying ++ other.underlying)

    // Put a segment in front of every cause's path, as an error passes out of a field, list element or map entry.
    // Called only when decoding has failed, so a successful decode pays nothing for paths.
    private[dynamodb] def atName(name: String): DecodingError = prefixed(DecodingError.PathSegment.Name(name))
    private[dynamodb] def atIndex(index: Int): DecodingError  = prefixed(DecodingError.PathSegment.Index(index))

    private def prefixed(segment: DecodingError.PathSegment): DecodingError = {
      val causes = new Array[DecodingError.Cause](underlying.length)
      var i      = 0
      while (i < causes.length) {
        causes(i) = underlying(i).prefixed(segment)
        i += 1
      }
      new DecodingError(causes)
    }

    // Product — required because DynamoDBError extends Product
    def canEqual(other: Any): Boolean  = other.isInstanceOf[DecodingError]
    def productArity: Int              = 1
    def productElement(n: Int): Any    = n match {
      case 0 => causes
      case _ => throw new IndexOutOfBoundsException(n.toString)
    }
    override def productPrefix: String = "DecodingError"
    override def toString: String      = s"DecodingError($message)"
  }

  object DecodingError {

    // Gathers the errors of a collection's elements into one error, each under its key or index. Every cause is copied
    // once; combining with ++ element by element would copy all the earlier causes again each time.
    private[dynamodb] final class Collector {
      private val causes = Array.newBuilder[Cause]

      def addAtName(error: DecodingError, name: String): Unit = add(error, PathSegment.Name(name))
      def addAtIndex(error: DecodingError, index: Int): Unit  = add(error, PathSegment.Index(index))

      // For an error whose causes already say where they are, such as a missing field.
      def add(error: DecodingError): Unit = causes ++= error.underlying

      private def add(error: DecodingError, segment: PathSegment): Unit = {
        var i = 0
        while (i < error.underlying.length) {
          causes += error.underlying(i).prefixed(segment)
          i += 1
        }
      }

      def result(): DecodingError = new DecodingError(causes.result())
    }

    /** One step of a [[Cause]]'s path: a field or map key, or a list index. */
    sealed trait PathSegment
    object PathSegment {
      final case class Name(name: String) extends PathSegment
      final case class Index(index: Int)  extends PathSegment

      /**
       * Renders a path as a DynamoDB document path (`address.city`, `orders[1].total`). A name that is empty or
       * contains `.`, `[` or `"` is quoted (`tags."a.b"`), with `"` and `\` escaped inside the quotes, so every path
       * reads back as the steps it was built from.
       */
      def render(path: List[PathSegment]): String = {
        val sb    = new java.lang.StringBuilder
        var first = true
        path.foreach {
          case Name(name)   =>
            if (!first) sb.append('.')
            if (needsQuotes(name)) appendQuoted(sb, name) else sb.append(name)
            first = false
          case Index(index) =>
            sb.append('[').append(index).append(']')
            first = false
        }
        sb.toString
      }

      private def needsQuotes(name: String): Boolean =
        name.isEmpty || name.indexOf('.') >= 0 || name.indexOf('[') >= 0 || name.indexOf('"') >= 0

      private def appendQuoted(sb: java.lang.StringBuilder, name: String): Unit = {
        sb.append('"')
        var i = 0
        while (i < name.length) {
          val c = name.charAt(i)
          if (c == '"' || c == '\\') sb.append('\\')
          sb.append(c)
          i += 1
        }
        sb.append('"')
      }
    }

    /**
     * One contributing cause within a composite [[DecodingError]]. `path` says where in the item the problem is (empty
     * for the value being decoded itself).
     */
    sealed trait Cause {
      def path: List[PathSegment]
      def message: String
      private[dynamodb] def prefixed(segment: PathSegment): Cause
    }

    /** A required field was absent; `path` ends with the field's name. */
    final case class MissingField(path: List[PathSegment]) extends Cause {
      def message: String                                         = s"missing field '${PathSegment.render(path)}'"
      private[dynamodb] def prefixed(segment: PathSegment): Cause = copy(path = segment :: path)
    }
    object MissingField {
      def apply(field: String): MissingField = MissingField(List(PathSegment.Name(field)))
    }

    /** A value was stored as a different DynamoDB type (`String`, `Number`, `Map`, ...) than the one expected. */
    final case class TypeMismatch(path: List[PathSegment], expected: String, found: String) extends Cause {
      def message: String                                         =
        if (path.isEmpty) s"expected $expected, found $found"
        else s"field '${PathSegment.render(path)}': expected $expected, found $found"
      private[dynamodb] def prefixed(segment: PathSegment): Cause = copy(path = segment :: path)
    }
    object TypeMismatch {
      def apply(field: String, expected: String, found: String): TypeMismatch =
        TypeMismatch(List(PathSegment.Name(field)), expected, found)
    }

    /** Any other decode failure, described by `detail` (an unknown enum value, a value that doesn't parse, ...). */
    final case class Failure(path: List[PathSegment], detail: String) extends Cause {
      def message: String                                         =
        if (path.isEmpty) detail else s"field '${PathSegment.render(path)}': $detail"
      private[dynamodb] def prefixed(segment: PathSegment): Cause = copy(path = segment :: path)
    }
    object Failure {
      def apply(detail: String): Failure = Failure(Nil, detail)
    }

    // -- Factories ---------------------------------------------------------

    /** Single free-form message — used by LL codecs and backward-compat sites. */
    def apply(message: String): DecodingError =
      new DecodingError(Array(Failure(message)))

    /**
     * Build from a pre-populated array — used by the codec deriver to finalize
     *  an `ArrayBuffer[Cause]` in one `toArray` call.
     */
    private[dynamodb] def apply(causes: Array[Cause]): DecodingError =
      new DecodingError(causes)

    def failure(detail: String): DecodingError =
      new DecodingError(Array(Failure(detail)))

    def missingField(field: String): DecodingError =
      new DecodingError(Array(MissingField(field)))

    def typeMismatch(
      field: String,
      expected: String,
      found: String
    ): DecodingError =
      new DecodingError(Array(TypeMismatch(field, expected, found)))

    /** A value of the wrong type, before anything outside it has added where it is. */
    def typeMismatch(expected: String, found: String): DecodingError =
      new DecodingError(Array(TypeMismatch(Nil, expected, found)))
  }
}
