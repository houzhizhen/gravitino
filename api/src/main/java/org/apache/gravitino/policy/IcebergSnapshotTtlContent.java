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
package org.apache.gravitino.policy;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.gravitino.MetadataObject;

/**
 * Built-in policy content for Iceberg snapshot TTL cleanup.
 *
 * <p>Snapshot TTL cleanup targets historical Iceberg snapshots that are older than the configured
 * retention window while keeping at least {@code retain-last} recent ancestor snapshots. The
 * effective procedure is Iceberg {@code expire_snapshots}, which also removes data files, delete
 * files, manifests, and manifest lists that are exclusively referenced by expired snapshots.
 */
public class IcebergSnapshotTtlContent implements PolicyContent {

  /** Property key for strategy type. */
  public static final String STRATEGY_TYPE_KEY = "strategy.type";

  /** Strategy type value for iceberg snapshot TTL cleanup. */
  public static final String STRATEGY_TYPE_VALUE = "iceberg-snapshot-ttl";

  /** Property key for job template name. */
  public static final String JOB_TEMPLATE_NAME_KEY = "job.template-name";

  /** Built-in job template name for Iceberg expire snapshots. */
  public static final String JOB_TEMPLATE_NAME_VALUE = "builtin-iceberg-expire-snapshots";

  /** Rule key for snapshot retention window in days. */
  public static final String RETENTION_DAYS_KEY = "retention-days";

  /** Rule key for the minimum number of ancestor snapshots to keep. */
  public static final String RETAIN_LAST_KEY = "retain-last";

  /** Rule key for whether the expire_snapshots procedure should stream results. */
  public static final String STREAM_RESULTS_KEY = "stream-results";

  /** Default snapshot retention window in days. */
  public static final long DEFAULT_RETENTION_DAYS = 90L;

  /** Default minimum number of ancestor snapshots to keep. */
  public static final long DEFAULT_RETAIN_LAST = 100L;

  /** Default flag for {@code stream_results}. */
  public static final boolean DEFAULT_STREAM_RESULTS = true;

  private static final Set<MetadataObject.Type> SUPPORTED_OBJECT_TYPES =
      ImmutableSet.of(
          MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA, MetadataObject.Type.TABLE);

  private final Long retentionDays;
  private final Long retainLast;
  private final Boolean streamResults;

  /** Default constructor for Jackson deserialization only. */
  private IcebergSnapshotTtlContent() {
    this(null, null, null);
  }

  IcebergSnapshotTtlContent(Long retentionDays, Long retainLast, Boolean streamResults) {
    // Nullable inputs are treated as "use default" to simplify policy creation.
    this.retentionDays = retentionDays == null ? DEFAULT_RETENTION_DAYS : retentionDays;
    this.retainLast = retainLast == null ? DEFAULT_RETAIN_LAST : retainLast;
    this.streamResults = streamResults == null ? DEFAULT_STREAM_RESULTS : streamResults;
  }

  /**
   * Returns the snapshot retention window in days.
   *
   * @return retention window in days
   */
  public Long retentionDays() {
    return retentionDays;
  }

  /**
   * Returns the minimum number of ancestor snapshots to keep.
   *
   * @return retain-last value
   */
  public Long retainLast() {
    return retainLast;
  }

  /**
   * Returns whether the {@code expire_snapshots} procedure should stream results.
   *
   * @return stream-results flag
   */
  public Boolean streamResults() {
    return streamResults;
  }

  @Override
  public Set<MetadataObject.Type> supportedObjectTypes() {
    return SUPPORTED_OBJECT_TYPES;
  }

  @Override
  public Map<String, String> properties() {
    // properties keep stable strategy/job identity; retention knobs belong to rules.
    return ImmutableMap.of(
        STRATEGY_TYPE_KEY, STRATEGY_TYPE_VALUE, JOB_TEMPLATE_NAME_KEY, JOB_TEMPLATE_NAME_VALUE);
  }

  @Override
  public Map<String, Object> rules() {
    Map<String, Object> rules = new LinkedHashMap<>();
    rules.put(RETENTION_DAYS_KEY, retentionDays);
    rules.put(RETAIN_LAST_KEY, retainLast);
    rules.put(STREAM_RESULTS_KEY, streamResults);
    return Collections.unmodifiableMap(rules);
  }

  @Override
  public void validate() throws IllegalArgumentException {
    PolicyContent.super.validate();
    Preconditions.checkArgument(retentionDays >= 1, "retentionDays must be >= 1");
    Preconditions.checkArgument(retainLast >= 1, "retainLast must be >= 1");
  }

  @Override
  public boolean equals(Object o) {
    if (!(o instanceof IcebergSnapshotTtlContent)) {
      return false;
    }
    IcebergSnapshotTtlContent that = (IcebergSnapshotTtlContent) o;
    return Objects.equals(retentionDays, that.retentionDays)
        && Objects.equals(retainLast, that.retainLast)
        && Objects.equals(streamResults, that.streamResults);
  }

  @Override
  public int hashCode() {
    return Objects.hash(retentionDays, retainLast, streamResults);
  }

  @Override
  public String toString() {
    return "IcebergSnapshotTtlContent{"
        + "retentionDays="
        + retentionDays
        + ", retainLast="
        + retainLast
        + ", streamResults="
        + streamResults
        + '}';
  }
}
