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

package org.apache.gravitino.maintenance.optimizer.recommender.job;

import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.maintenance.optimizer.recommender.handler.snapshotttl.SnapshotTtlJobContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestGravitinoSnapshotTtlJobAdapter {

  @Test
  public void testJobConfigWithAllFields() {
    GravitinoSnapshotTtlJobAdapter adapter = new GravitinoSnapshotTtlJobAdapter();
    SnapshotTtlJobContext context =
        new SnapshotTtlJobContext(
            NameIdentifier.of("catalog", "db", "table"),
            Map.of(),
            "builtin-iceberg-expire-snapshots",
            "2026-04-01 00:00:00",
            100L,
            true);

    Map<String, String> jobConfig = adapter.jobConfig(context);

    Assertions.assertEquals(
        Map.of(
            "table_identifier", "db.table",
            "older_than", "2026-04-01 00:00:00",
            "retain_last", "100",
            "stream_results", "true"),
        jobConfig);
  }

  @Test
  public void testJobConfigWithoutOlderThan() {
    GravitinoSnapshotTtlJobAdapter adapter = new GravitinoSnapshotTtlJobAdapter();
    SnapshotTtlJobContext context =
        new SnapshotTtlJobContext(
            NameIdentifier.of("catalog", "db", "table"),
            Map.of(),
            "builtin-iceberg-expire-snapshots",
            null,
            50L,
            false);

    Map<String, String> jobConfig = adapter.jobConfig(context);

    Assertions.assertEquals("db.table", jobConfig.get("table_identifier"));
    Assertions.assertEquals("", jobConfig.get("older_than"));
    Assertions.assertEquals("50", jobConfig.get("retain_last"));
    Assertions.assertEquals("false", jobConfig.get("stream_results"));
  }

  @Test
  public void testJobConfigRejectsWrongContextType() {
    GravitinoSnapshotTtlJobAdapter adapter = new GravitinoSnapshotTtlJobAdapter();
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            adapter.jobConfig(
                new org.apache.gravitino.maintenance.optimizer.api.recommender
                    .JobExecutionContext() {
                  @Override
                  public NameIdentifier nameIdentifier() {
                    return NameIdentifier.of("catalog", "db", "table");
                  }

                  @Override
                  public Map<String, String> jobOptions() {
                    return Map.of();
                  }

                  @Override
                  public String jobTemplateName() {
                    return "some-template";
                  }
                }));
  }
}
