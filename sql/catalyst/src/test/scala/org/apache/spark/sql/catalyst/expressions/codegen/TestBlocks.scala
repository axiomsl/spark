/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst.expressions.codegen

/**
 * The strip-margin-remover compiler plugin strips the margin of each `code"..."` block in main
 * sources at compile time, so `Block.toString` does not strip it at runtime. Test sources are
 * compiled without the plugin, so a test that writes a margined block strips it with
 * `stripMarginForTests`, as the plugin does.
 */
object TestBlocks {
  implicit class TestBlockOps(val block: Block) extends AnyVal {
    def stripMarginForTests: Block = stripMarginForTests('|')

    /** This block with its code parts stripped of their margin; block inputs are kept as is. */
    def stripMarginForTests(marginChar: Char): Block = block match {
      case CodeBlock(codeParts, blockInputs) =>
        val stripped = codeParts.zipWithIndex.map {
          case (part, 0) => part.stripMargin(marginChar)
          case (part, _) =>
            // A part after a block input does not start a line, so its first line is kept as it is.
            val lineEnd = part.indexOf('\n')
            if (lineEnd < 0) {
              part
            } else {
              part.substring(0, lineEnd + 1) + part.substring(lineEnd + 1).stripMargin(marginChar)
            }
        }
        CodeBlock(stripped, blockInputs)
      case other => other
    }
  }
}
