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

package org.apache.spark.sql.internal

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests that `spark.sql.constraintPropagation.enabled` can be overridden for the current thread
 * with a `SparkContext` local property of the same key.
 */
class ConstraintPropagationLocalPropertySuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val key = SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key

  private def withLocalProperty(value: String)(f: => Unit): Unit = {
    val original = spark.sparkContext.getLocalProperty(key)
    spark.sparkContext.setLocalProperty(key, value)
    try {
      f
    } finally {
      spark.sparkContext.setLocalProperty(key, original)
    }
  }

  // Constraint propagation infers `isnotnull` filters below the inner join on nullable columns.
  // A new DataFrame is needed for each check because `constraints` is cached per plan node.
  private def joinQuery(): DataFrame = {
    val left = Seq(Some(1), Some(2), None).toDF("a")
    val right = Seq(Some(2), Some(3), None).toDF("b")
    left.join(right, $"a" === $"b")
  }

  private def hasInferredFilters(df: DataFrame): Boolean = {
    df.queryExecution.optimizedPlan.collect { case f: Filter => f }.nonEmpty
  }

  test("default: constraint propagation is applied") {
    assert(hasInferredFilters(joinQuery()))
  }

  test("local property false disables constraint propagation over the session conf") {
    withLocalProperty("false") {
      val df = joinQuery()
      assert(df.queryExecution.analyzed.constraints.isEmpty)
      assert(!hasInferredFilters(df))
    }
  }

  test("local property true enables constraint propagation over the session conf") {
    withSQLConf(key -> "false") {
      assert(!hasInferredFilters(joinQuery()))
      withLocalProperty("true") {
        assert(hasInferredFilters(joinQuery()))
      }
    }
  }

  test("unset local property follows the session conf") {
    withLocalProperty("false") {
      assert(!hasInferredFilters(joinQuery()))
    }
    assert(spark.sparkContext.getLocalProperty(key) == null)
    assert(hasInferredFilters(joinQuery()))
    withSQLConf(key -> "false") {
      assert(!hasInferredFilters(joinQuery()))
    }
  }

  test("local property wins over an explicit session conf when running an action") {
    withSQLConf(key -> "true") {
      withLocalProperty("false") {
        val df = joinQuery()
        checkAnswer(df, Row(2, 2))
        assert(!hasInferredFilters(df))
        // the previous local property value is restored after the action
        assert(spark.sparkContext.getLocalProperty(key) == "false")
      }
    }
  }

  test("session conf is still propagated to the local properties without an override") {
    withSQLConf(key -> "false") {
      val df = joinQuery()
      checkAnswer(df, Row(2, 2))
      assert(!hasInferredFilters(df))
      assert(spark.sparkContext.getLocalProperty(key) == null)
    }
  }

  test("local property is honored with adaptive query execution") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withLocalProperty("false") {
        val df = joinQuery()
        checkAnswer(df, Row(2, 2))
        assert(!hasInferredFilters(df))
      }
    }
  }

  test("invalid local property value fails with the key in the message") {
    withLocalProperty("maybe") {
      val e = intercept[IllegalArgumentException] {
        joinQuery().queryExecution.optimizedPlan
      }
      assert(e.getMessage.contains(key))
    }
  }
}
