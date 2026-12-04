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

import java.nio.charset.StandardCharsets
import java.time.{ Instant, LocalDateTime, ZoneOffset }
import java.time.format.DateTimeFormatterBuilder

// `Instant#toString` omits trailing zero fraction digits, so its strings don't sort in time order within a second.
// Writes `2026-01-01T00:00:00.000000000Z` directly, as a DateTimeFormatter is several times slower; years outside
// 0000 to 9999 use one; they have a sign, so they don't sort in time order.
private[dynamodb] object SortableInstant {
  private[this] val MinSecond = LocalDateTime.of(0, 1, 1, 0, 0).toEpochSecond(ZoneOffset.UTC)
  private[this] val MaxSecond = LocalDateTime.of(9999, 12, 31, 23, 59, 59).toEpochSecond(ZoneOffset.UTC)
  private[this] val formatter = new DateTimeFormatterBuilder().appendInstant(9).toFormatter

  def format(i: Instant): String = {
    val second = i.getEpochSecond
    if (second < MinSecond || second > MaxSecond) formatter.format(i)
    else {
      val t     = LocalDateTime.ofEpochSecond(second, i.getNano, ZoneOffset.UTC)
      val bytes = new Array[Byte](30)
      digits(bytes, 0, 4, t.getYear)
      bytes(4) = '-'
      digits(bytes, 5, 2, t.getMonthValue)
      bytes(7) = '-'
      digits(bytes, 8, 2, t.getDayOfMonth)
      bytes(10) = 'T'
      digits(bytes, 11, 2, t.getHour)
      bytes(13) = ':'
      digits(bytes, 14, 2, t.getMinute)
      bytes(16) = ':'
      digits(bytes, 17, 2, t.getSecond)
      bytes(19) = '.'
      digits(bytes, 20, 9, t.getNano)
      bytes(29) = 'Z'
      new String(bytes, StandardCharsets.ISO_8859_1)
    }
  }

  private[this] def digits(bytes: Array[Byte], from: Int, width: Int, value: Int): Unit = {
    var rest = value
    var idx  = from + width - 1
    while (idx >= from) {
      bytes(idx) = ('0' + rest % 10).toByte
      rest /= 10
      idx -= 1
    }
  }
}
