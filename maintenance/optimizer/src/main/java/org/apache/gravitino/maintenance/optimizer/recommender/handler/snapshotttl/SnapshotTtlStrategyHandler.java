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

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyEvaluation;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandler;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.policy.IcebergSnapshotTtlContent;

/**
 * Strategy handler that builds snapshot TTL cleanup job contexts from policy rules.
 *
 * <p>Unlike the metrics-driven compaction handler, snapshot TTL is a table-level policy that fires
 * whenever attached. It does not require table metadata or statistics; the retention window is
 * computed from {@link IcebergSnapshotTtlContent#RETENTION_DAYS_KEY} at evaluation time.
 */
public class SnapshotTtlStrategyHandler implements StrategyHandler {

  /** Strategy type identifier this handler supports. */
  public static final String NAME = IcebergSnapshotTtlContent.STRATEGY_TYPE_VALUE;

  private static final DateTimeFormatter OLDER_THAN_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT);
  private static final long DEFAULT_SCORE = 1L;

  private final Clock clock;

  private StrategyHandlerContext context;

  /** Create a handler with a system clock in the JVM default zone. */
  public SnapshotTtlStrategyHandler() {
    this(defaultClock());
  }

  SnapshotTtlStrategyHandler(Clock clock) {
    this.clock = clock;
  }

  @Override
  public Set<DataRequirement> dataRequirements() {
    // Snapshot TTL does not depend on table metadata or statistics.
    return Collections.unmodifiableSet(EnumSet.noneOf(DataRequirement.class));
  }

  @Override
  public void initialize(StrategyHandlerContext context) {
    this.context = context;
  }

  @Override
  public String strategyType() {
    return NAME;
  }

  @Override
  public boolean shouldTrigger() {
    // Snapshot TTL fires whenever the policy is attached; the retention window is
    // enforced by expire_snapshots itself using older_than / retain_last.
    return true;
  }

  @Override
  public StrategyEvaluation evaluate() {
    Strategy strategy = context.strategy();

    long retentionDays =
        readLongRule(
            strategy,
            IcebergSnapshotTtlContent.RETENTION_DAYS_KEY,
            IcebergSnapshotTtlContent.DEFAULT_RETENTION_DAYS);
    long retainLast =
        readLongRule(
            strategy,
            IcebergSnapshotTtlContent.RETAIN_LAST_KEY,
            IcebergSnapshotTtlContent.DEFAULT_RETAIN_LAST);
    boolean streamResults =
        readBoolRule(
            strategy,
            IcebergSnapshotTtlContent.STREAM_RESULTS_KEY,
            IcebergSnapshotTtlContent.DEFAULT_STREAM_RESULTS);

    String olderThan = computeOlderThan(retentionDays);

    SnapshotTtlJobContext jobContext =
        new SnapshotTtlJobContext(
            context.nameIdentifier(),
            strategy.jobOptions(),
            strategy.jobTemplateName(),
            olderThan,
            retainLast,
            streamResults);

    return new SnapshotTtlEvaluation(DEFAULT_SCORE, jobContext);
  }

  private String computeOlderThan(long retentionDays) {
    Instant now = clock.now();
    LocalDateTime boundary = LocalDateTime.ofInstant(now, clock.zone()).minusDays(retentionDays);
    return boundary.format(OLDER_THAN_FORMATTER);
  }

  private static long readLongRule(Strategy strategy, String key, long defaultValue) {
    Object value = strategy.rules().get(key);
    if (value == null) {
      return defaultValue;
    }
    if (value instanceof Number) {
      return ((Number) value).longValue();
    }
    String text = value.toString().trim();
    if (text.isEmpty()) {
      return defaultValue;
    }
    try {
      return Long.parseLong(text);
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  private static boolean readBoolRule(Strategy strategy, String key, boolean defaultValue) {
    Object value = strategy.rules().get(key);
    if (value == null) {
      return defaultValue;
    }
    if (value instanceof Boolean) {
      return (Boolean) value;
    }
    String text = value.toString().trim().toLowerCase(Locale.ROOT);
    if (text.isEmpty()) {
      return defaultValue;
    }
    if ("true".equals(text)) {
      return true;
    }
    if ("false".equals(text)) {
      return false;
    }
    return defaultValue;
  }

  private static Clock defaultClock() {
    ZoneId zone = ZoneId.systemDefault();
    return new Clock() {
      @Override
      public Instant now() {
        return Instant.now();
      }

      @Override
      public ZoneId zone() {
        return zone;
      }
    };
  }

  /** Minimal clock abstraction to make {@link #computeOlderThan(long)} testable. */
  interface Clock {
    /** Returns the current instant. */
    Instant now();

    /** Returns the zone used to format {@code older_than}. */
    ZoneId zone();
  }

  /**
   * Snapshot TTL evaluation wrapper. Kept package-private and local to this handler so we do not
   * widen the visibility of {@code StrategyEvaluationImpl}.
   */
  private static final class SnapshotTtlEvaluation implements StrategyEvaluation {
    private final long score;
    private final JobExecutionContext jobExecutionContext;

    SnapshotTtlEvaluation(long score, JobExecutionContext jobExecutionContext) {
      this.score = score;
      this.jobExecutionContext = jobExecutionContext;
    }

    @Override
    public long score() {
      return score;
    }

    @Override
    public Optional<JobExecutionContext> jobExecutionContext() {
      return Optional.ofNullable(jobExecutionContext);
    }
  }
}
