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
package org.apache.spark.sql.execution.adaptive

import org.apache.spark.SparkContext
import org.apache.spark.util.Utils

/**
 * Per-query overrides of selected AQE settings. A `None` field means the `SQLConf` value is used.
 */
private[spark] case class LocalAQEOverrides(
    skewedPartitionThresholdInBytes: Option[Long] = None,
    skewedPartitionFactor: Option[Double] = None,
    advisoryPartitionSizeInBytes: Option[Long] = None)

/**
 * Namespaced `SparkContext` local properties that override selected AQE settings for the queries
 * submitted from the current thread.
 *
 * The values are captured by [[AdaptiveSparkPlanExec]] when it is created, so later changes to
 * the local property (or execution of AQE on another driver thread) do not affect a query that
 * has already been planned.
 */
private[spark] object LocalAQEProperties {
  private val Prefix = "axiom."

  // Overrides `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`.
  val SkewedPartitionThresholdInBytes: String =
    Prefix + "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"

  // Overrides `spark.sql.adaptive.skewJoin.skewedPartitionFactor`.
  val SkewedPartitionFactor: String =
    Prefix + "spark.sql.adaptive.skewJoin.skewedPartitionFactor"

  // Overrides `spark.sql.adaptive.advisoryPartitionSizeInBytes` in the AQE rules that size
  // partitions with it: `OptimizeSkewedJoin`, `CoalesceShufflePartitions` and
  // `OptimizeSkewInRebalancePartitions`. A size requested by a data source for the final write
  // stage still takes precedence.
  val AdvisoryPartitionSizeInBytes: String =
    Prefix + "spark.sql.adaptive.advisoryPartitionSizeInBytes"

  /**
   * Reads and parses the overrides from the calling thread's local properties.
   *
   * @throws IllegalArgumentException if a value is invalid.
   */
  def capture(sc: SparkContext, executionId: Option[Long] = None): LocalAQEOverrides = {
    LocalAQEOverrides(
      skewedPartitionThresholdInBytes =
        parse(sc, SkewedPartitionThresholdInBytes, executionId) { value =>
          Utils.byteStringAsBytes(value)
        },
      skewedPartitionFactor = parse(sc, SkewedPartitionFactor, executionId) { value =>
        val factor = value.trim.toDouble
        require(factor >= 0, "The skew factor cannot be negative.")
        factor
      },
      advisoryPartitionSizeInBytes = parse(sc, AdvisoryPartitionSizeInBytes, executionId) { value =>
        val size = Utils.byteStringAsBytes(value)
        require(size > 0, "The advisory partition size must be positive.")
        size
      })
  }

  private def parse[T](sc: SparkContext, key: String, executionId: Option[Long])(
      f: String => T): Option[T] = {
    Option(sc.getLocalProperty(key)).map { value =>
      try {
        f(value)
      } catch {
        case e: IllegalArgumentException =>
          val execution = executionId.map(id => s" (execution id: $id)").getOrElse("")
          throw new IllegalArgumentException(s"Invalid $key: '$value'$execution", e)
      }
    }
  }
}
