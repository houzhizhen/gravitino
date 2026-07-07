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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.api.common.Strategy;
import org.apache.gravitino.maintenance.optimizer.api.recommender.JobExecutionContext;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyEvaluation;
import org.apache.gravitino.maintenance.optimizer.api.recommender.StrategyHandlerContext;
import org.apache.gravitino.policy.IcebergSnapshotTtlContent;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestSnapshotTtlStrategyHandler {

  private static final DateTimeFormatter FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ROOT);
  private static final ZoneId ZONE = ZoneId.of("UTC");
  private static final Instant FIXED_INSTANT = Instant.parse("2026-07-06T10:00:00Z");

  @Test
  public void testDataRequirementsIsEmpty() {
    SnapshotTtlStrategyHandler handler = new SnapshotTtlStrategyHandler();
    Assertions.assertTrue(handler.dataRequirements().isEmpty());
  }

  @Test
  public void testStrategyType() {
    Assertions.assertEquals(
        "iceberg-snapshot-ttl", new SnapshotTtlStrategyHandler().strategyType());
  }

  @Test
  public void testShouldTriggerAlwaysTrue() {
    SnapshotTtlStrategyHandler handler = new SnapshotTtlStrategyHandler();
    handler.initialize(newContext(new HashMap<>()));
    Assertions.assertTrue(handler.shouldTrigger());
  }

  @Test
  public void testEvaluateWithDefaults() {
    SnapshotTtlStrategyHandler handler = fixedClockHandler();
    handler.initialize(newContext(new HashMap<>()));

    StrategyEvaluation evaluation = handler.evaluate();
    Assertions.assertEquals(1L, evaluation.score());

    JobExecutionContext ctx = evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertTrue(ctx instanceof SnapshotTtlJobContext);
    SnapshotTtlJobContext snapshotCtx = (SnapshotTtlJobContext) ctx;
    Assertions.assertEquals(
        IcebergSnapshotTtlContent.DEFAULT_RETAIN_LAST, snapshotCtx.getRetainLast());
    Assertions.assertEquals(
        IcebergSnapshotTtlContent.DEFAULT_STREAM_RESULTS, snapshotCtx.isStreamResults());

    LocalDateTime expected =
        LocalDateTime.ofInstant(FIXED_INSTANT, ZONE)
            .minusDays(IcebergSnapshotTtlContent.DEFAULT_RETENTION_DAYS);
    Assertions.assertEquals(expected.format(FORMATTER), snapshotCtx.getOlderThan());
  }

  @Test
  public void testEvaluateWithCustomRules() {
    SnapshotTtlStrategyHandler handler = fixedClockHandler();

    Map<String, Object> rules = new LinkedHashMap<>();
    rules.put(IcebergSnapshotTtlContent.RETENTION_DAYS_KEY, 30L);
    rules.put(IcebergSnapshotTtlContent.RETAIN_LAST_KEY, 5L);
    rules.put(IcebergSnapshotTtlContent.STREAM_RESULTS_KEY, false);
    handler.initialize(newContext(rules));

    StrategyEvaluation evaluation = handler.evaluate();
    SnapshotTtlJobContext snapshotCtx =
        (SnapshotTtlJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertEquals(5L, snapshotCtx.getRetainLast());
    Assertions.assertFalse(snapshotCtx.isStreamResults());

    LocalDateTime expected = LocalDateTime.ofInstant(FIXED_INSTANT, ZONE).minusDays(30L);
    Assertions.assertEquals(expected.format(FORMATTER), snapshotCtx.getOlderThan());
  }

  @Test
  public void testEvaluateWithStringRulesFromJackson() {
    // Jackson may deserialize rules() into strings; the handler should tolerate that.
    SnapshotTtlStrategyHandler handler = fixedClockHandler();

    Map<String, Object> rules = new LinkedHashMap<>();
    rules.put(IcebergSnapshotTtlContent.RETENTION_DAYS_KEY, "7");
    rules.put(IcebergSnapshotTtlContent.RETAIN_LAST_KEY, "50");
    rules.put(IcebergSnapshotTtlContent.STREAM_RESULTS_KEY, "false");
    handler.initialize(newContext(rules));

    StrategyEvaluation evaluation = handler.evaluate();
    SnapshotTtlJobContext snapshotCtx =
        (SnapshotTtlJobContext) evaluation.jobExecutionContext().orElseThrow();
    Assertions.assertEquals(50L, snapshotCtx.getRetainLast());
    Assertions.assertFalse(snapshotCtx.isStreamResults());
  }

  private static SnapshotTtlStrategyHandler fixedClockHandler() {
    return new SnapshotTtlStrategyHandler(
        new SnapshotTtlStrategyHandler.Clock() {
          @Override
          public Instant now() {
            return FIXED_INSTANT;
          }

          @Override
          public ZoneId zone() {
            return ZONE;
          }
        });
  }

  private static StrategyHandlerContext newContext(Map<String, Object> rules) {
    Strategy strategy = new StubStrategy(rules);
    return StrategyHandlerContext.builder(NameIdentifier.of("catalog", "db", "table"), strategy)
        .build();
  }

  private static final class StubStrategy implements Strategy {
    private final Map<String, Object> rules;

    StubStrategy(Map<String, Object> rules) {
      this.rules = rules;
    }

    @Override
    public String name() {
      return "test-snapshot-ttl";
    }

    @Override
    public String strategyType() {
      return IcebergSnapshotTtlContent.STRATEGY_TYPE_VALUE;
    }

    @Override
    public Map<String, String> properties() {
      return Map.of(
          IcebergSnapshotTtlContent.STRATEGY_TYPE_KEY,
          IcebergSnapshotTtlContent.STRATEGY_TYPE_VALUE,
          IcebergSnapshotTtlContent.JOB_TEMPLATE_NAME_KEY,
          IcebergSnapshotTtlContent.JOB_TEMPLATE_NAME_VALUE);
    }

    @Override
    public Map<String, Object> rules() {
      return rules;
    }

    @Override
    public Map<String, String> jobOptions() {
      return Map.of();
    }

    @Override
    public String jobTemplateName() {
      return IcebergSnapshotTtlContent.JOB_TEMPLATE_NAME_VALUE;
    }
  }
}
