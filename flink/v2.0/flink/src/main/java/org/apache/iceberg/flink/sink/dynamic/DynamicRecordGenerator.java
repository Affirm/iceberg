/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink.sink.dynamic;

import java.io.Serializable;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.Collector;

/** A generator to yield {@link DynamicRecord} from the provided input. */
public interface DynamicRecordGenerator<T> extends Serializable {
  default void open(OpenContext openContext) throws Exception {}

  /**
   * Called once when the operator starts, with the operator's {@link MetricGroup} so that the
   * generator can register its own metrics. The default implementation delegates to {@link
   * #open(OpenContext)}, so generators that only override that method keep working unchanged.
   * Override this method instead of {@link #open(OpenContext)} to receive the metric group.
   */
  default void open(OpenContext openContext, MetricGroup metricGroup) throws Exception {
    open(openContext);
  }

  /**
   * Takes the user-defined input and yields zero, one, or multiple {@link DynamicRecord}s using the
   * {@link Collector}.
   */
  void generate(T inputRecord, Collector<DynamicRecord> out) throws Exception;
}
