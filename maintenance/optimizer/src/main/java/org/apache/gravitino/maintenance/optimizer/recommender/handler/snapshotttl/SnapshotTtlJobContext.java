/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.maintenance.optimizer.recommender.handler.snapshotttl;

import java.util.Map;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;

/** Job execution context for the Iceberg snapshot TTL cleanup strategy. */
@RequiredArgsConstructor
public class SnapshotTtlJobContext implements JobExecutionContext {

  private final NameIdentifier name;
  private final Map<String, String> jobOptions;
  private final String jobTemplateName;

  /** Timestamp boundary in {@code yyyy-MM-dd HH:mm:ss} format. */
  @Getter private final String olderThan;

  /** Minimum number of ancestor snapshots to keep. */
  @Getter private final long retainLast;

  /** Whether {@code expire_snapshots} should stream results from executors. */
  @Getter private final boolean streamResults;

  @Override
  public NameIdentifier nameIdentifier() {
    return name;
  }

  @Override
  public Map<String, String> jobOptions() {
    return jobOptions;
  }

  @Override
  public String jobTemplateName() {
    return jobTemplateName;
  }

  @Override
  public String toString() {
    return "SnapshotTtlJobContext{"
        + "name="
        + name
        + ", jobTemplateName='"
        + jobTemplateName
        + '\''
        + ", jobOptions="
        + jobOptions
        + ", olderThan='"
        + olderThan
        + '\''
        + ", retainLast="
        + retainLast
        + ", streamResults="
        + streamResults
        + '}';
  }
}
