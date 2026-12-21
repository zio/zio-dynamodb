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

import org.openjdk.jmh.annotations._
import zio.dynamodb.DynamoDBError.DecodingError

import java.util.concurrent.TimeUnit

/** Reading scalar and collection fields from a Low-Level `Item`. */
@State(Scope.Thread)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
class LowLevelReadBench {
  private val item = Item(
    "ids"    -> (1 to 20).toList,
    "scores" -> (1 to 20).map(i => s"k$i" -> i).toMap,
    "bytes"  -> zio.blocks.chunk.Chunk.fromArray(Array.tabulate[Byte](64)(_.toByte)),
    "name"   -> "alice",
    "age"    -> 42
  )

  @Benchmark def stringField: Either[DecodingError, String] =
    item.get[String]("name")

  @Benchmark def intField: Either[DecodingError, Int] =
    item.get[Int]("age")

  @Benchmark def findIntField: Either[DecodingError, Option[Int]] =
    item.find[Int]("age")

  @Benchmark def asTwoFields: Either[DecodingError, (String, Int)] =
    item.as("name", "age")((name: String, age: Int) => (name, age))

  @Benchmark def iterableOfInts: Either[DecodingError, Iterable[Int]] =
    item.get[Iterable[Int]]("ids")

  @Benchmark def mapOfInts: Either[DecodingError, Map[String, Int]] =
    item.get[Map[String, Int]]("scores")

  @Benchmark def iterableOfBytes: Either[DecodingError, Iterable[Byte]] =
    item.get[Iterable[Byte]]("bytes")
}
