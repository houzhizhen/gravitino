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
package org.apache.gravitino.maintenance.jobs.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.Map;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.junit.jupiter.api.Test;

public class TestIcebergExpireSnapshotsJob {

  @Test
  public void testJobTemplateHasCorrectName() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template);
    assertEquals("builtin-iceberg-expire-snapshots", template.name());
  }

  @Test
  public void testJobTemplateHasComment() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template.comment());
    assertFalse(template.comment().trim().isEmpty());
    assertTrue(template.comment().contains("Iceberg"));
  }

  @Test
  public void testJobTemplateHasExecutable() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template.executable());
    assertFalse(template.executable().trim().isEmpty());
  }

  @Test
  public void testJobTemplateHasMainClass() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template.className());
    assertEquals(IcebergExpireSnapshotsJob.class.getName(), template.className());
  }

  @Test
  public void testJobTemplateHasArguments() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertNotNull(template.arguments());
    assertEquals(12, template.arguments().size()); // 6 flags * 2 (flag + value)

    assertTrue(template.arguments().contains("--catalog"));
    assertTrue(template.arguments().contains("{{catalog_name}}"));
    assertTrue(template.arguments().contains("--table"));
    assertTrue(template.arguments().contains("{{table_identifier}}"));
    assertTrue(template.arguments().contains("--older-than"));
    assertTrue(template.arguments().contains("{{older_than}}"));
    assertTrue(template.arguments().contains("--retain-last"));
    assertTrue(template.arguments().contains("{{retain_last}}"));
    assertTrue(template.arguments().contains("--stream-results"));
    assertTrue(template.arguments().contains("{{stream_results}}"));
    assertTrue(template.arguments().contains("--spark-conf"));
    assertTrue(template.arguments().contains("{{spark_conf}}"));
  }

  @Test
  public void testJobTemplateHasSparkConfigs() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    Map<String, String> configs = template.configs();
    assertNotNull(configs);
    assertFalse(configs.isEmpty());

    // Verify Spark runtime configs
    assertTrue(configs.containsKey("spark.master"));
    assertTrue(configs.containsKey("spark.executor.instances"));
    assertTrue(configs.containsKey("spark.executor.cores"));
    assertTrue(configs.containsKey("spark.executor.memory"));
    assertTrue(configs.containsKey("spark.driver.memory"));

    // Verify Iceberg catalog configs
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.type"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.uri"));
    assertTrue(configs.containsKey("spark.sql.catalog.{{catalog_name}}.warehouse"));

    // Verify Iceberg extensions
    assertTrue(configs.containsKey("spark.sql.extensions"));
    assertEquals(
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        configs.get("spark.sql.extensions"));
  }

  @Test
  public void testJobTemplateHasVersion() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    Map<String, String> customFields = template.customFields();
    assertNotNull(customFields);
    assertTrue(customFields.containsKey(JobTemplateProvider.PROPERTY_VERSION_KEY));

    String version = customFields.get(JobTemplateProvider.PROPERTY_VERSION_KEY);
    assertEquals("v1", version);
    assertTrue(version.matches(JobTemplateProvider.VERSION_VALUE_PATTERN));
  }

  @Test
  public void testJobTemplateNameMatchesBuiltInPattern() {
    IcebergExpireSnapshotsJob job = new IcebergExpireSnapshotsJob();
    SparkJobTemplate template = job.jobTemplate();

    assertTrue(template.name().matches(JobTemplateProvider.BUILTIN_NAME_PATTERN));
    assertTrue(template.name().startsWith(JobTemplateProvider.BUILTIN_NAME_PREFIX));
  }

  // parseArguments

  @Test
  public void testParseArgumentsWithAllRequired() {
    String[] args = {"--catalog", "iceberg_prod", "--table", "db.sample"};
    Map<String, String> result = IcebergExpireSnapshotsJob.parseArguments(args);

    assertEquals(2, result.size());
    assertEquals("iceberg_prod", result.get("catalog"));
    assertEquals("db.sample", result.get("table"));
  }

  @Test
  public void testParseArgumentsWithOptional() {
    String[] args = {
      "--catalog", "iceberg_prod",
      "--table", "db.sample",
      "--older-than", "2026-04-01 00:00:00",
      "--retain-last", "100",
      "--stream-results", "true"
    };
    Map<String, String> result = IcebergExpireSnapshotsJob.parseArguments(args);

    assertEquals(5, result.size());
    assertEquals("iceberg_prod", result.get("catalog"));
    assertEquals("db.sample", result.get("table"));
    assertEquals("2026-04-01 00:00:00", result.get("older-than"));
    assertEquals("100", result.get("retain-last"));
    assertEquals("true", result.get("stream-results"));
  }

  @Test
  public void testParseArgumentsWithEmptyValues() {
    String[] args = {"--catalog", "iceberg_prod", "--table", "db.sample", "--retain-last", ""};
    Map<String, String> result = IcebergExpireSnapshotsJob.parseArguments(args);

    // Empty values should be ignored
    assertEquals(2, result.size());
    assertEquals("iceberg_prod", result.get("catalog"));
    assertEquals("db.sample", result.get("table"));
    assertFalse(result.containsKey("retain-last"));
  }

  // validateRetainLast

  @Test
  public void testValidateRetainLastWithNull() {
    IcebergExpireSnapshotsJob.validateRetainLast(null);
  }

  @Test
  public void testValidateRetainLastWithPositive() {
    IcebergExpireSnapshotsJob.validateRetainLast("10");
  }

  @Test
  public void testValidateRetainLastWithZeroThrows() {
    try {
      IcebergExpireSnapshotsJob.validateRetainLast("0");
      fail("Expected IllegalArgumentException for zero retain-last");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Invalid retain-last"));
    }
  }

  @Test
  public void testValidateRetainLastWithNonNumericThrows() {
    try {
      IcebergExpireSnapshotsJob.validateRetainLast("abc");
      fail("Expected IllegalArgumentException for non-numeric retain-last");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Invalid retain-last"));
    }
  }

  // validateStreamResults

  @Test
  public void testValidateStreamResultsWithNull() {
    IcebergExpireSnapshotsJob.validateStreamResults(null);
  }

  @Test
  public void testValidateStreamResultsAcceptsTrue() {
    IcebergExpireSnapshotsJob.validateStreamResults("true");
    IcebergExpireSnapshotsJob.validateStreamResults("TRUE");
  }

  @Test
  public void testValidateStreamResultsAcceptsFalse() {
    IcebergExpireSnapshotsJob.validateStreamResults("false");
    IcebergExpireSnapshotsJob.validateStreamResults("False");
  }

  @Test
  public void testValidateStreamResultsRejectsInvalid() {
    try {
      IcebergExpireSnapshotsJob.validateStreamResults("yes");
      fail("Expected IllegalArgumentException for invalid stream-results");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Invalid stream-results"));
    }
  }

  // buildProcedureCall

  @Test
  public void testBuildProcedureCallMinimal() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall("iceberg_prod", "db.sample", null, null, null);

    assertEquals("CALL iceberg_prod.system.expire_snapshots(table => 'db.sample')", sql);
  }

  @Test
  public void testBuildProcedureCallWithOlderThan() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            "iceberg_prod", "db.sample", "2026-04-01 00:00:00", null, null);

    assertEquals(
        "CALL iceberg_prod.system.expire_snapshots(table => 'db.sample', "
            + "older_than => TIMESTAMP '2026-04-01 00:00:00')",
        sql);
  }

  @Test
  public void testBuildProcedureCallWithRetainLast() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall("iceberg_prod", "db.sample", null, "50", null);

    assertEquals(
        "CALL iceberg_prod.system.expire_snapshots(table => 'db.sample', retain_last => 50)", sql);
  }

  @Test
  public void testBuildProcedureCallWithStreamResults() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            "iceberg_prod", "db.sample", null, null, "true");

    assertEquals(
        "CALL iceberg_prod.system.expire_snapshots(table => 'db.sample', stream_results => true)",
        sql);
  }

  @Test
  public void testBuildProcedureCallStreamResultsLowerCasesValue() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            "iceberg_prod", "db.sample", null, null, "TRUE");

    assertTrue(sql.contains("stream_results => true"));
  }

  @Test
  public void testBuildProcedureCallWithAllParameters() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            "iceberg_prod", "db.sample", "2026-04-01 00:00:00", "100", "true");

    assertEquals(
        "CALL iceberg_prod.system.expire_snapshots(table => 'db.sample', "
            + "older_than => TIMESTAMP '2026-04-01 00:00:00', "
            + "retain_last => 100, "
            + "stream_results => true)",
        sql);
  }

  @Test
  public void testBuildProcedureCallEscapesSingleQuotesInTable() {
    String maliciousTable = "db.table' OR '1'='1";
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            "iceberg_catalog", maliciousTable, null, null, null);

    assertTrue(sql.contains("db.table'' OR ''1''=''1"));
    assertFalse(sql.contains("' OR '1'='1"));
  }

  @Test
  public void testBuildProcedureCallEscapesBackticksInCatalog() {
    String maliciousCatalog = "catalog`; DROP TABLE users; --";
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            maliciousCatalog, "db.table", null, null, null);

    assertTrue(sql.contains("catalog``; DROP TABLE users; --"));
  }

  @Test
  public void testEscapeSqlString() {
    assertEquals("O''Brien", IcebergExpireSnapshotsJob.escapeSqlString("O'Brien"));
    assertEquals("normal_string", IcebergExpireSnapshotsJob.escapeSqlString("normal_string"));
    assertEquals(null, IcebergExpireSnapshotsJob.escapeSqlString(null));
    assertEquals("", IcebergExpireSnapshotsJob.escapeSqlString(""));
  }

  @Test
  public void testEscapeSqlIdentifier() {
    assertEquals("cat``alog", IcebergExpireSnapshotsJob.escapeSqlIdentifier("cat`alog"));
    assertEquals("normal_catalog", IcebergExpireSnapshotsJob.escapeSqlIdentifier("normal_catalog"));
    assertEquals(null, IcebergExpireSnapshotsJob.escapeSqlIdentifier(null));
  }

  // parseCustomSparkConfigs

  @Test
  public void testParseCustomSparkConfigsWithValidJson() {
    String json = "{\"spark.sql.shuffle.partitions\":\"200\",\"spark.executor.memory\":\"4g\"}";
    Map<String, String> configs = IcebergExpireSnapshotsJob.parseCustomSparkConfigs(json);

    assertEquals(2, configs.size());
    assertEquals("200", configs.get("spark.sql.shuffle.partitions"));
    assertEquals("4g", configs.get("spark.executor.memory"));
  }

  @Test
  public void testParseCustomSparkConfigsWithNull() {
    Map<String, String> configs = IcebergExpireSnapshotsJob.parseCustomSparkConfigs(null);
    assertTrue(configs.isEmpty());
  }

  @Test
  public void testParseCustomSparkConfigsWithInvalidJsonThrows() {
    try {
      IcebergExpireSnapshotsJob.parseCustomSparkConfigs("{invalid json}");
      fail("Expected IllegalArgumentException for invalid JSON");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Failed to parse Spark configurations JSON"));
    }
  }
}
