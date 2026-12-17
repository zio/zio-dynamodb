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

/**
 * Single-import facade over [[DdbExprApi]] (CRUD), [[DdbKeyExpr]] (partition/sort key
 *  expressions), and [[DdbExpr]] (condition/filter/update expressions) — the three objects
 *  every real call site ends up importing together anyway. Mirrors the pattern Cats
 *  (`cats.syntax.all`) and Doobie (`doobie.implicits`) use for the same problem: each piece
 *  of syntax lives in its own trait (`DdbExprApiSyntax`, `DdbKeyExprSyntax`, `DdbExprSyntax`),
 *  and this object just mixes all three in.
 *
 *  {{{
 *    import zio.dynamodb.blocks.schema.ddbexpr.dsl._
 *
 *    DdbExprApi.put("tickets", ticket)
 *    DdbExprApi.get[Ticket]("tickets")(Ticket.id.partitionKey === "t1")
 *    DdbExprApi.scan[Ticket]("tickets", 20).filter(Ticket.score > 0 && Ticket.priority === Priority.High)
 *  }}}
 *
 *  This is purely a convenience for the common case — `DdbExprApi`, `DdbKeyExpr`, and
 *  `DdbExpr` remain independently importable exactly as before for callers who want only
 *  one piece (e.g. a test exercising `DdbKeyExpr` in isolation).
 */
object dsl extends DdbExprApiSyntax with DdbKeyExprSyntax with DdbExprSyntax
