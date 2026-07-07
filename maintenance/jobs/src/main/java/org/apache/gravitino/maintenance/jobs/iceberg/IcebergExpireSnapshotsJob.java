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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.maintenance.jobs.BuiltInJob;
import org.apache.gravitino.maintenance.optimizer.common.util.IcebergSparkConfigUtils;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Built-in job for expiring Iceberg table snapshots.
 *
 * <p>This job leverages Iceberg's {@code expire_snapshots} procedure to remove historical snapshots
 * older than the configured threshold while keeping at least {@code retain_last} recent ancestor
 * snapshots. Physical data files, delete files, manifests, and manifest lists that are exclusively
 * referenced by the expired snapshots are also deleted.
 */
public class IcebergExpireSnapshotsJob implements BuiltInJob {

  private static final String NAME =
      JobTemplateProvider.BUILTIN_NAME_PREFIX + "iceberg-expire-snapshots";
  private static final String VERSION = "v1";

  @Override
  public SparkJobTemplate jobTemplate() {
    return SparkJobTemplate.builder()
        .withName(NAME)
        .withComment("Built-in Iceberg expire snapshots job template for snapshot TTL cleanup")
        .withExecutable(resolveExecutable(IcebergExpireSnapshotsJob.class))
        .withClassName(IcebergExpireSnapshotsJob.class.getName())
        .withArguments(buildArguments())
        .withConfigs(buildSparkConfigs())
        .withCustomFields(
            Collections.singletonMap(JobTemplateProvider.PROPERTY_VERSION_KEY, VERSION))
        .build();
  }

  /**
   * Main entry point for the expire snapshots job.
   *
   * <p>Uses named arguments for flexibility:
   *
   * <ul>
   *   <li>--catalog &lt;catalog_name&gt; Required. Iceberg catalog name.
   *   <li>--table &lt;table_identifier&gt; Required. Table name (db.table)
   *   <li>--older-than &lt;yyyy-MM-dd HH:mm:ss&gt; Optional. Timestamp boundary; snapshots older
   *       than this are candidates for expiration.
   *   <li>--retain-last &lt;N&gt; Optional. Minimum ancestor snapshots to keep.
   *   <li>--stream-results &lt;true|false&gt; Optional. Stream delete-file results from executors
   *       instead of collecting to the driver.
   *   <li>--spark-conf &lt;spark_conf_json&gt; Optional. JSON map of custom Spark configurations.
   * </ul>
   *
   * <p><b>Important Notes on Special Characters:</b>
   *
   * <ul>
   *   <li><b>Via Gravitino API:</b> Pass values as-is without shell escaping. Example: {@code
   *       jobConf.put("older_than", "2026-04-01 00:00:00")} - Gravitino handles escaping internally
   *       via ProcessBuilder.
   *   <li><b>Via Command Line:</b> Use shell quoting. Example: {@code --older-than '2026-04-01
   *       00:00:00'}
   * </ul>
   */
  public static void main(String[] args) {
    if (args.length < 4) {
      printUsage();
      System.exit(1);
    }

    // Parse named arguments
    Map<String, String> argMap = parseArguments(args);

    // Validate required arguments
    String catalogName = argMap.get("catalog");
    String tableIdentifier = argMap.get("table");

    if (catalogName == null || tableIdentifier == null) {
      System.err.println("Error: --catalog and --table are required arguments");
      printUsage();
      System.exit(1);
    }

    // Optional arguments
    String olderThan = argMap.get("older-than");
    String retainLast = argMap.get("retain-last");
    String streamResults = argMap.get("stream-results");
    String sparkConfJson = argMap.get("spark-conf");

    // Validate optional numeric argument
    try {
      validateRetainLast(retainLast);
      validateStreamResults(streamResults);
    } catch (IllegalArgumentException e) {
      System.err.println("Error: " + e.getMessage());
      printUsage();
      System.exit(1);
    }

    // Build Spark session with custom configs if provided
    SparkSession.Builder sparkBuilder =
        SparkSession.builder().appName("Gravitino Built-in Iceberg Expire Snapshots");

    // Apply custom Spark configurations if provided
    if (sparkConfJson != null && !sparkConfJson.isEmpty()) {
      try {
        Map<String, String> customConfigs = parseCustomSparkConfigs(sparkConfJson);
        for (Map.Entry<String, String> entry : customConfigs.entrySet()) {
          sparkBuilder.config(entry.getKey(), entry.getValue());
        }
        System.out.println("Applied custom Spark configurations: " + customConfigs);
      } catch (IllegalArgumentException e) {
        System.err.println("Error: " + e.getMessage());
        printUsage();
        System.exit(1);
      }
    }

    SparkSession spark = sparkBuilder.getOrCreate();

    try {
      // Build the procedure call SQL
      String sql =
          buildProcedureCall(catalogName, tableIdentifier, olderThan, retainLast, streamResults);

      System.out.println("Executing Iceberg expire_snapshots procedure: " + sql);

      // Execute the procedure
      Row[] results = (Row[]) spark.sql(sql).collect();

      // Print results
      if (results.length > 0) {
        Row result = results[0];
        // Iceberg 1.11.0 returns 5 columns:
        // deleted_data_files_count,
        // deleted_position_delete_files_count,
        // deleted_equality_delete_files_count,
        // deleted_manifest_files_count,
        // deleted_manifest_lists_count
        if (result.size() >= 5) {
          System.out.printf(
              "Expire Snapshots Results:%n"
                  + "  Deleted data files: %d%n"
                  + "  Deleted position delete files: %d%n"
                  + "  Deleted equality delete files: %d%n"
                  + "  Deleted manifest files: %d%n"
                  + "  Deleted manifest lists: %d%n",
              result.getLong(0),
              result.getLong(1),
              result.getLong(2),
              result.getLong(3),
              result.getLong(4));
        } else {
          // Older Iceberg versions may only return deleted_data_files_count and
          // deleted_manifests_count
          System.out.printf("Expire Snapshots Results (%d columns):%n", result.size());
          for (int i = 0; i < result.size(); i++) {
            Object value = result.get(i);
            System.out.printf("  Column %d: %s%n", i, value);
          }
        }
      }

      System.out.println("Expire snapshots job completed successfully");
    } catch (Exception e) {
      System.err.println("Error executing expire snapshots job: " + e.getMessage());
      e.printStackTrace();
      System.exit(1);
    } finally {
      spark.stop();
    }
  }

  /**
   * Build the SQL CALL statement for the expire_snapshots procedure.
   *
   * @param catalogName Iceberg catalog name
   * @param tableIdentifier Fully qualified table name
   * @param olderThan Timestamp boundary in {@code yyyy-MM-dd HH:mm:ss} format; may be null
   * @param retainLast Minimum ancestor snapshots to keep; may be null
   * @param streamResults Whether to stream delete-file results; may be null
   * @return SQL CALL statement
   */
  static String buildProcedureCall(
      String catalogName,
      String tableIdentifier,
      String olderThan,
      String retainLast,
      String streamResults) {

    StringBuilder sql = new StringBuilder();
    sql.append("CALL ")
        .append(escapeSqlIdentifier(catalogName))
        .append(".system.expire_snapshots(");
    sql.append("table => '").append(escapeSqlString(tableIdentifier)).append("'");

    if (olderThan != null && !olderThan.isEmpty()) {
      sql.append(", older_than => TIMESTAMP '").append(escapeSqlString(olderThan)).append("'");
    }

    if (retainLast != null && !retainLast.isEmpty()) {
      sql.append(", retain_last => ").append(retainLast.trim());
    }

    if (streamResults != null && !streamResults.isEmpty()) {
      sql.append(", stream_results => ").append(streamResults.trim().toLowerCase());
    }

    sql.append(")");
    return sql.toString();
  }

  /**
   * Escape single quotes in SQL string literals by replacing ' with ''.
   *
   * @param value the string value to escape
   * @return escaped string safe for use in SQL string literals
   */
  static String escapeSqlString(String value) {
    if (value == null) {
      return null;
    }
    return value.replace("'", "''");
  }

  /**
   * Escape SQL identifiers by replacing backticks.
   *
   * @param identifier the SQL identifier to escape
   * @return escaped identifier safe for use in SQL
   */
  static String escapeSqlIdentifier(String identifier) {
    if (identifier == null) {
      return null;
    }
    // Replace backticks to prevent breaking out of identifier quotes
    return identifier.replace("`", "``");
  }

  /**
   * Parse command line arguments in --key value format.
   *
   * @param args command line arguments
   * @return map of argument names to values
   */
  static Map<String, String> parseArguments(String[] args) {
    Map<String, String> argMap = new HashMap<>();

    for (int i = 0; i < args.length; i++) {
      if (args[i].startsWith("--")) {
        String key = args[i].substring(2); // Remove "--" prefix

        // Check if there's a value for this key
        if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
          String value = args[i + 1];
          // Only add non-empty values
          if (value != null && !value.trim().isEmpty()) {
            argMap.put(key, value);
          }
          i++; // Skip the value in next iteration
        } else {
          System.err.println("Warning: Flag " + args[i] + " has no value, ignoring");
        }
      }
    }

    return argMap;
  }

  /**
   * Validate the retain-last parameter value.
   *
   * @param retainLast the retain-last value to validate
   * @throws IllegalArgumentException if retainLast is not a positive integer
   */
  static void validateRetainLast(String retainLast) {
    if (retainLast == null || retainLast.isEmpty()) {
      return; // retain-last is optional
    }
    long parsed;
    try {
      parsed = Long.parseLong(retainLast.trim());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "Invalid retain-last '" + retainLast + "'. Must be a positive integer.");
    }
    if (parsed < 1) {
      throw new IllegalArgumentException(
          "Invalid retain-last '" + retainLast + "'. Must be a positive integer.");
    }
  }

  /**
   * Validate the stream-results parameter value.
   *
   * @param streamResults the stream-results value to validate
   * @throws IllegalArgumentException if streamResults is not a valid boolean literal
   */
  static void validateStreamResults(String streamResults) {
    if (streamResults == null || streamResults.isEmpty()) {
      return; // stream-results is optional
    }
    String normalized = streamResults.trim().toLowerCase();
    if (!"true".equals(normalized) && !"false".equals(normalized)) {
      throw new IllegalArgumentException(
          "Invalid stream-results '" + streamResults + "'. Valid values are: 'true', 'false'");
    }
  }

  /**
   * Parse custom Spark configurations from JSON string.
   *
   * @param sparkConfJson JSON string containing Spark configurations
   * @return map of Spark configuration keys to values
   * @throws IllegalArgumentException if JSON parsing fails
   */
  static Map<String, String> parseCustomSparkConfigs(String sparkConfJson) {
    if (sparkConfJson == null || sparkConfJson.isEmpty()) {
      return new HashMap<>();
    }

    try {
      ObjectMapper mapper = new ObjectMapper();
      Map<String, Object> parsedMap =
          mapper.readValue(sparkConfJson, new TypeReference<Map<String, Object>>() {});

      Map<String, String> configs = new HashMap<>();
      for (Map.Entry<String, Object> entry : parsedMap.entrySet()) {
        String key = entry.getKey();
        Object value = entry.getValue();
        configs.put(key, value == null ? "" : value.toString());
      }
      return configs;
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "Failed to parse Spark configurations JSON: "
              + sparkConfJson
              + ". Error: "
              + e.getMessage(),
          e);
    }
  }

  /** Print usage information. */
  private static void printUsage() {
    System.err.println(
        "Usage: IcebergExpireSnapshotsJob [OPTIONS]\n"
            + "\n"
            + "Required Options:\n"
            + "  --catalog <name>          Iceberg catalog name registered in Spark\n"
            + "  --table <identifier>      Fully qualified table name (e.g., db.table_name)\n"
            + "\n"
            + "Optional Options:\n"
            + "  --older-than <ts>         Timestamp in 'yyyy-MM-dd HH:mm:ss' format;\n"
            + "                              snapshots older than this are candidates for expiration\n"
            + "  --retain-last <N>         Minimum ancestor snapshots to keep (positive integer)\n"
            + "  --stream-results <bool>   'true' or 'false'. Stream delete-file results\n"
            + "                              from executors instead of collecting to the driver\n"
            + "  --spark-conf <json>       JSON map of custom Spark configurations\n"
            + "                              Example: '{\"spark.sql.shuffle.partitions\":\"200\"}'\n"
            + "                              Note: Cannot override catalog, extensions, or app name configs\n"
            + "\n"
            + "Examples:\n"
            + "  # Retain last 100 snapshots and remove everything older than the timestamp\n"
            + "  --catalog iceberg_prod --table db.sample \\\n"
            + "    --older-than '2026-04-01 00:00:00' --retain-last 100 --stream-results true\n"
            + "\n"
            + "  # Retain last 5 snapshots regardless of time\n"
            + "  --catalog iceberg_prod --table db.sample --retain-last 5\n"
            + "\n"
            + "  # With custom Spark configurations\n"
            + "  --catalog iceberg_prod --table db.sample --retain-last 10 \\\n"
            + "    --spark-conf '{\"spark.sql.shuffle.partitions\":\"200\",\"spark.executor.memory\":\"4g\"}'");
  }

  /**
   * Build template arguments list with named argument format.
   *
   * @return list of template arguments
   */
  private static List<String> buildArguments() {
    return Arrays.asList(
        "--catalog",
        "{{catalog_name}}",
        "--table",
        "{{table_identifier}}",
        "--older-than",
        "{{older_than}}",
        "--retain-last",
        "{{retain_last}}",
        "--stream-results",
        "{{stream_results}}",
        "--spark-conf",
        "{{spark_conf}}");
  }

  /**
   * Build Spark configuration template.
   *
   * @return map of Spark configuration keys to template values
   */
  private static Map<String, String> buildSparkConfigs() {
    return IcebergSparkConfigUtils.buildTemplateSparkConfigs();
  }
}
