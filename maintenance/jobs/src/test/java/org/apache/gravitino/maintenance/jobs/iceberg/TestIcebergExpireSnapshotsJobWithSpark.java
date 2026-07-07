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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Integration tests for IcebergExpireSnapshotsJob that use a real Spark session to verify the
 * generated SQL procedure calls.
 */
public class TestIcebergExpireSnapshotsJobWithSpark {

  @TempDir static File tempDir;

  private static SparkSession spark;
  private static String catalogName;
  private static String warehousePath;

  @BeforeAll
  public static void setUp() {
    warehousePath = new File(tempDir, "warehouse").getAbsolutePath();
    catalogName = "test_catalog";

    spark =
        SparkSession.builder()
            .appName("TestIcebergExpireSnapshotsJob")
            .master("local[2]")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog." + catalogName, "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".type", "hadoop")
            .config("spark.sql.catalog." + catalogName + ".warehouse", warehousePath)
            .getOrCreate();

    spark.sql("CREATE NAMESPACE IF NOT EXISTS " + catalogName + ".db");
  }

  @BeforeEach
  public void seedTable() {
    // Drop & recreate so every test starts from three snapshots.
    spark.sql("DROP TABLE IF EXISTS " + catalogName + ".db.test_table");
    spark.sql("CREATE TABLE " + catalogName + ".db.test_table (id INT, name STRING) USING iceberg");
    spark.sql("INSERT INTO " + catalogName + ".db.test_table VALUES (1, 'Alice')");
    spark.sql("INSERT INTO " + catalogName + ".db.test_table VALUES (2, 'Bob')");
    spark.sql("INSERT INTO " + catalogName + ".db.test_table VALUES (3, 'Charlie')");
  }

  @AfterAll
  public static void tearDown() {
    if (spark != null) {
      spark.sql("DROP TABLE IF EXISTS " + catalogName + ".db.test_table");
      spark.sql("DROP NAMESPACE IF EXISTS " + catalogName + ".db");
      spark.stop();
    }
  }

  private long countSnapshots() {
    Row row = spark.sql("SELECT COUNT(*) FROM " + catalogName + ".db.test_table.snapshots").first();
    return row.getLong(0);
  }

  @Test
  public void testBuildProcedureCallGeneratesValidSQL() {
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(catalogName, "db.test_table", null, "1", null);

    assertNotNull(sql);
    assertTrue(sql.startsWith("CALL " + catalogName + ".system.expire_snapshots("));
    assertTrue(sql.contains("table => 'db.test_table'"));
    assertTrue(sql.contains("retain_last => 1"));
  }

  @Test
  public void testExecuteExpireSnapshotsRetainLastOnly() {
    assertEquals(3L, countSnapshots(), "Expected three snapshots before expire");

    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            catalogName, "db.test_table", null, "1", "true");
    Dataset<Row> result = spark.sql(sql);
    Row[] rows = (Row[]) result.collect();

    assertNotNull(rows);
    assertTrue(rows.length > 0);

    long remaining = countSnapshots();
    assertEquals(1L, remaining, "Expected only the current snapshot to remain");
  }

  @Test
  public void testExecuteExpireSnapshotsWithFutureOlderThan() {
    assertEquals(3L, countSnapshots());

    // Pick a timestamp far enough in the future to expire everything except the required
    // ancestor snapshots.
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            catalogName, "db.test_table", "9999-01-01 00:00:00", "1", null);
    Row[] rows = (Row[]) spark.sql(sql).collect();
    assertNotNull(rows);

    long remaining = countSnapshots();
    assertEquals(1L, remaining);
  }

  @Test
  public void testExecuteExpireSnapshotsRetainAll() {
    assertEquals(3L, countSnapshots());

    // retain_last greater than current snapshot count should keep everything.
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(
            catalogName, "db.test_table", null, "10", null);
    spark.sql(sql).collect();

    long remaining = countSnapshots();
    assertEquals(3L, remaining);
  }

  @Test
  public void testTableDataIntegrityAfterExpire() {
    long initialCount =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".db.test_table").first().getLong(0);
    assertEquals(3L, initialCount);

    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(catalogName, "db.test_table", null, "1", null);
    spark.sql(sql).collect();

    long finalCount =
        spark.sql("SELECT COUNT(*) FROM " + catalogName + ".db.test_table").first().getLong(0);
    assertEquals(initialCount, finalCount, "Row count should not change after expire");
  }

  @Test
  public void testSqlInjectionInTableNameIsEscaped() {
    // Verify escaping keeps SQL syntactically valid — expected to fail with table-not-found,
    // not to execute the injected fragment.
    String maliciousTable = "db_test.special_table' OR '1'='1";
    String sql =
        IcebergExpireSnapshotsJob.buildProcedureCall(catalogName, maliciousTable, null, "1", null);

    assertTrue(sql.contains("db_test.special_table'' OR ''1''=''1"));

    try {
      spark.sql(sql);
    } catch (Exception e) {
      String errorMsg = e.getMessage().toLowerCase();
      assertTrue(
          errorMsg.contains("table")
              || errorMsg.contains("not found")
              || errorMsg.contains("identifier"),
          "Error should be about table not found: " + errorMsg);
    }
  }
}
