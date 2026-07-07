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

import com.google.common.collect.ImmutableSet;
import java.util.Map;
import org.apache.gravitino.MetadataObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestIcebergSnapshotTtlContent {

  @Test
  void testDefaultsAreApplied() {
    IcebergSnapshotTtlContent content =
        (IcebergSnapshotTtlContent) PolicyContents.icebergSnapshotTtl();

    Assertions.assertEquals(
        IcebergSnapshotTtlContent.DEFAULT_RETENTION_DAYS, content.retentionDays());
    Assertions.assertEquals(IcebergSnapshotTtlContent.DEFAULT_RETAIN_LAST, content.retainLast());
    Assertions.assertEquals(
        IcebergSnapshotTtlContent.DEFAULT_STREAM_RESULTS, content.streamResults());
  }

  @Test
  void testPropertiesReturnStableIdentity() {
    IcebergSnapshotTtlContent content =
        (IcebergSnapshotTtlContent) PolicyContents.icebergSnapshotTtl();

    Map<String, String> properties = content.properties();
    Assertions.assertEquals("iceberg-snapshot-ttl", properties.get("strategy.type"));
    Assertions.assertEquals(
        "builtin-iceberg-expire-snapshots", properties.get("job.template-name"));
    Assertions.assertEquals(2, properties.size());
  }

  @Test
  void testRulesContainAllFields() {
    IcebergSnapshotTtlContent content =
        (IcebergSnapshotTtlContent) PolicyContents.icebergSnapshotTtl(30L, 5L, false);

    Map<String, Object> rules = content.rules();
    Assertions.assertEquals(30L, rules.get("retention-days"));
    Assertions.assertEquals(5L, rules.get("retain-last"));
    Assertions.assertEquals(false, rules.get("stream-results"));
    Assertions.assertEquals(3, rules.size());
  }

  @Test
  void testSupportedObjectTypes() {
    IcebergSnapshotTtlContent content =
        (IcebergSnapshotTtlContent) PolicyContents.icebergSnapshotTtl();

    Assertions.assertEquals(
        ImmutableSet.of(
            MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA, MetadataObject.Type.TABLE),
        content.supportedObjectTypes());
  }

  @Test
  void testValidateAcceptsPositiveValues() {
    IcebergSnapshotTtlContent content =
        (IcebergSnapshotTtlContent) PolicyContents.icebergSnapshotTtl(1L, 1L, true);

    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testValidateRejectsZeroRetentionDays() {
    IcebergSnapshotTtlContent content = new IcebergSnapshotTtlContent(0L, 1L, true);

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("retentionDays"));
  }

  @Test
  void testValidateRejectsZeroRetainLast() {
    IcebergSnapshotTtlContent content = new IcebergSnapshotTtlContent(1L, 0L, true);

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("retainLast"));
  }

  @Test
  void testEqualsAndHashCode() {
    IcebergSnapshotTtlContent left = new IcebergSnapshotTtlContent(30L, 10L, false);
    IcebergSnapshotTtlContent right = new IcebergSnapshotTtlContent(30L, 10L, false);
    IcebergSnapshotTtlContent different = new IcebergSnapshotTtlContent(31L, 10L, false);

    Assertions.assertEquals(left, right);
    Assertions.assertEquals(left.hashCode(), right.hashCode());
    Assertions.assertNotEquals(left, different);
  }
}
