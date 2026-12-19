/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.apache.spark

import java.sql.{Date, Timestamp}

import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest.RefreshPolicy
import org.opensearch.client.RequestOptions
import org.opensearch.client.indices.{GetIndexRequest, PutMappingRequest}
import org.opensearch.common.xcontent.XContentType
import org.opensearch.flint.OpenSearchSuite

import org.apache.spark.sql.{DataFrame, ExplainSuiteHelper, QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.flint.config.FlintSparkConf
import org.apache.spark.sql.flint.config.FlintSparkConf.{DOC_ID_COLUMN_NAME, IGNORE_DOC_ID_COLUMN}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, StreamTest}
import org.apache.spark.util.Utils

/**
 * OpenSearch related integration test.
 */
class FlintDataSourceV2ITSuite
    extends QueryTest
    with StreamTest
    with FlintSuite
    with OpenSearchSuite
    with ExplainSuiteHelper {

  import testImplicits._

  test("create dataframe from flint datasource with provided schema ") {
    val indexName = "t0001"
    withIndexName(indexName) {
      simpleIndex(indexName)
      val df = spark.sqlContext.read
        .format("flint")
        .options(openSearchOptions)
        .schema("accountId STRING, eventName STRING, eventSource STRING")
        .load(indexName)

      assert(df.count() == 1)
      checkAnswer(df, Row("123", "event", "source"))
    }
  }

  test("scroll api test, force scroll_size = 1") {
    val indexName = "t0002"
    withIndexName(indexName) {
      multipleDocIndex(indexName, 5)

      val df = spark.sqlContext.read
        .format("flint")
        .options(openSearchOptions + (s"${FlintSparkConf.SCROLL_SIZE.optionKey}" -> "1"))
        .load(indexName)
        .sort(asc("id"))

      assert(df.count() == 5)
      checkAnswer(df, (1 to 5).map(i => Row(i)))
    }
  }

  test("scan with filter push-down") {
    val indexName = "t0003"
    withIndexName(indexName) {
      val mappings = """{
                       |  "properties": {
                       |    "aInt": {
                       |      "type": "integer"
                       |    },
                       |    "aString": {
                       |      "type": "keyword"
                       |    },
                       |    "aText": {
                       |      "type": "text"
                       |    }
                       |  }
                       |}""".stripMargin
      val docs = Seq(
        """{
          |  "aInt": 1,
          |  "aString": "a",
          |  "aText": "i am first"
          |}""".stripMargin,
        """{
          |  "aInt": 2,
          |  "aString": "b",
          |  "aText": "i am second"
          |}""".stripMargin)
      index(indexName, oneNodeSetting, mappings, docs)

      val df = spark.sqlContext.read
        .format("flint")
        .options(openSearchOptions)
        .load(indexName)
        .select("aInt", "aString", "aText")

      val df1 = df.filter($"aInt" > 1)
      checkFiltersRemoved(df1)
      checkPushedInfo(df1, "PushedPredicates: [aInt IS NOT NULL, aInt > 1]")
      checkAnswer(df1, Row(2, "b", "i am second"))

      val df2 = df.filter($"aText".contains("second"))
      checkFiltersRemoved(df2)
      checkPushedInfo(
        df2,
        "PushedPredicates: [aText IS NOT NULL, aText LIKE '%second%' ESCAPE '\\']")
      checkAnswer(df2, Row(2, "b", "i am second"))

      val df3 =
        df.filter($"aInt" === 1 || $"aString" === "b").sort(asc("aInt"))
      checkFiltersRemoved(df3, removed = false)
      checkPushedInfo(df3, "PushedPredicates: []")
      checkAnswer(df3, Seq(Row(1, "a", "i am first"), Row(2, "b", "i am second")))

      val df4 = df.filter($"aInt" > 1 && $"aText".contains("second"))
      checkFiltersRemoved(df4)
      checkPushedInfo(
        df4,
        "PushedPredicates: [aInt IS NOT NULL, aText IS NOT NULL, aInt > 1, aText LIKE '%second%' ESCAPE '\\']")
      checkAnswer(df4, Row(2, "b", "i am second"))
    }
  }

  test("scan with equality on a text field with keyword ignore_above") {
    val indexName = "text-keyword-ignore-above"
    val mappings =
      """{
        |  "properties": {
        |    "keyword_city": { "type": "keyword", "ignore_above": 3 },
        |    "city": {
        |      "type": "text",
        |      "fields": {
        |        "raw": { "type": "keyword", "ignore_above": 3 }
        |      }
        |    }
        |  }
        |}""".stripMargin
    withIndexName(indexName) {
      val docs = Seq(
        """{"city":"Berlin","keyword_city":"Berlin"}""",
        """{"city":"BER","keyword_city":"BER"}""")
      index(indexName, oneNodeSetting, mappings, docs)
      val df = spark.read.format("flint").options(openSearchOptions).load(indexName)

      val aboveLimit = df.filter($"city" === "Berlin").select("city")
      checkAnswer(aboveLimit, Row("Berlin"))
      checkFiltersRemoved(aboveLimit, removed = false)
      checkPushedInfo(aboveLimit, "PushedPredicates: [city IS NOT NULL]")

      val atLimit = df.filter($"city" === "BER").select("city")
      checkAnswer(atLimit, Row("BER"))
      checkFiltersRemoved(atLimit, removed = false)

      val raisedLimit = mappings.replace("\"ignore_above\": 3", "\"ignore_above\": 6")
      openSearchClient
        .indices()
        .putMapping(
          new PutMappingRequest(indexName).source(raisedLimit, XContentType.JSON),
          RequestOptions.DEFAULT)
      val afterMappingChange = spark.read
        .format("flint")
        .options(openSearchOptions)
        .load(indexName)
        .filter($"city" === "Berlin")
        .select("city")
      checkAnswer(afterMappingChange, Row("Berlin"))
      checkFiltersRemoved(afterMappingChange, removed = false)

      val directKeyword = df.filter($"keyword_city" === "Berlin").select("keyword_city")
      checkAnswer(directKeyword, Row("Berlin"))
      checkPushedInfo(directKeyword, "PushedPredicates: []")
    }
  }

  test("keep keyword filters in Spark after resetting ignore_above to its default") {
    val indexName = "keyword-limit-reset"
    def mappings(limit: Int): String =
      s"""{
         |  "properties": {
         |    "id": { "type": "integer" },
         |    "keyword_city": { "type": "keyword", "ignore_above": $limit },
         |    "address": {
         |      "properties": { "city": { "type": "keyword", "ignore_above": $limit } }
         |    },
         |    "city": {
         |      "type": "text",
         |      "fields": { "raw": { "type": "keyword", "ignore_above": $limit } }
         |    }
         |  }
         |}""".stripMargin

    withIndexName(indexName) {
      index(
        indexName,
        oneNodeSetting,
        mappings(3),
        Seq(
          """{"id":1,"city":"Berlin","keyword_city":"Berlin","address":{"city":"Berlin"}}""",
          """{"id":3,"city":"BER","keyword_city":"BER"}""",
          """{"id":4}"""))
      openSearchClient
        .indices()
        .putMapping(
          new PutMappingRequest(indexName).source(mappings(Int.MaxValue), XContentType.JSON),
          RequestOptions.DEFAULT)
      openSearchClient.index(
        new IndexRequest(indexName)
          .source(
            """{"id":2,"city":"Berlin","keyword_city":"Berlin","address":{"city":"Berlin"}}""",
            XContentType.JSON)
          .setRefreshPolicy(RefreshPolicy.WAIT_UNTIL),
        RequestOptions.DEFAULT)
      val currentMapping =
        openSearchClient.indices().get(new GetIndexRequest(indexName), RequestOptions.DEFAULT)
      assert(
        !currentMapping.getMappings.get(indexName).source().string().contains("ignore_above"))

      val df = spark.read.format("flint").options(openSearchOptions).load(indexName)
      Seq("city", "keyword_city").foreach { field =>
        val filtered = df.filter(col(field) === "Berlin").select("id")
        checkAnswer(filtered, Seq(Row(1), Row(2)))
        checkFiltersRemoved(filtered, removed = false)
      }

      val nonNull = df.filter($"keyword_city".isNotNull).select("id")
      checkAnswer(nonNull, Seq(Row(1), Row(2), Row(3)))
      checkPushedInfo(nonNull, "PushedPredicates: []")

      val isNull = df.filter($"keyword_city".isNull).select("id")
      checkAnswer(isNull, Row(4))
      checkPushedInfo(isNull, "PushedPredicates: []")

      val objectNotNull = df.filter($"address".isNotNull).select("id")
      checkAnswer(objectNotNull, Seq(Row(1), Row(2)))
      checkPushedInfo(objectNotNull, "PushedPredicates: []")

      val objectIsNull = df.filter($"address".isNull).select("id")
      checkAnswer(objectIsNull, Seq(Row(3), Row(4)))
      checkPushedInfo(objectIsNull, "PushedPredicates: []")

      val membership = df.filter($"keyword_city".isin("Berlin", "other")).select("id")
      checkAnswer(membership, Seq(Row(1), Row(2)))
      checkPushedInfo(membership, "PushedPredicates: []")

      val negated = df.filter(!($"keyword_city" === "Berlin")).select("id")
      checkAnswer(negated, Row(3))
      checkPushedInfo(negated, "PushedPredicates: []")

      val conjunction = df.filter($"id" > 1 && $"keyword_city" === "Berlin").select("id")
      checkAnswer(conjunction, Row(2))
      checkFiltersRemoved(conjunction, removed = false)
      checkPushedInfo(conjunction, "PushedPredicates: [id IS NOT NULL, id > 1]")
    }
  }

  test("keep equality on normalized keyword fields in Spark") {
    val indexName = "normalized-keyword-equality"
    val settings =
      """{
        |  "number_of_shards": 1,
        |  "number_of_replicas": 0,
        |  "analysis": {
        |    "normalizer": { "fold_case": { "type": "custom", "filter": ["lowercase"] } }
        |  }
        |}""".stripMargin
    val mappings =
      """{
        |  "properties": {
        |    "city": {
        |      "type": "text",
        |      "fields": { "raw": { "type": "keyword", "normalizer": "fold_case" } }
        |    },
        |    "keyword_city": { "type": "keyword", "normalizer": "fold_case" }
        |  }
        |}""".stripMargin

    withIndexName(indexName) {
      index(
        indexName,
        settings,
        mappings,
        Seq(
          """{"city":"Berlin","keyword_city":"Berlin"}""",
          """{"city":"berlin","keyword_city":"berlin"}"""))
      val df = spark.read.format("flint").options(openSearchOptions).load(indexName)

      Seq("city", "keyword_city").foreach { field =>
        val filtered = df.filter(col(field) === "Berlin").select(field)
        checkAnswer(filtered, Row("Berlin"))
        checkFiltersRemoved(filtered, removed = false)
      }
    }
  }

  test("keep keyword equality in Spark across indices without indexing history") {
    val wideIndex = "text-keyword-limits-a"
    val narrowIndex = "text-keyword-limits-b"
    def mappings(limit: Int): String =
      s"""{
         |  "properties": {
         |    "id": { "type": "integer" },
         |    "region": {
         |      "type": "text",
         |      "fields": { "raw": { "type": "keyword" } }
         |    },
         |    "city": {
         |      "type": "text",
         |      "fields": {
         |        "raw": { "type": "keyword", "ignore_above": $limit }
         |      }
         |    }
         |  }
         |}""".stripMargin

    withIndexName(wideIndex, narrowIndex) {
      index(
        wideIndex,
        oneNodeSetting,
        mappings(6),
        Seq("""{"id":1,"city":"Berlin"}""", """{"id":3,"city":"BER","region":"EU"}"""))
      index(
        narrowIndex,
        oneNodeSetting,
        mappings(3),
        Seq("""{"id":2,"city":"Berlin"}""", """{"id":4,"city":"BER","region":"EU"}"""))
      val df = spark.read.format("flint").options(openSearchOptions).load("text-keyword-limits-*")

      val aboveOneLimit = df.filter($"city" === "Berlin").select("id")
      checkAnswer(aboveOneLimit, Seq(Row(1), Row(2)))
      checkFiltersRemoved(aboveOneLimit, removed = false)
      checkPushedInfo(aboveOneLimit, "PushedPredicates: [city IS NOT NULL]")

      val sameCurrentMapping = df.filter($"region" === "EU").select("id")
      checkAnswer(sameCurrentMapping, Seq(Row(3), Row(4)))
      checkFiltersRemoved(sameCurrentMapping, removed = false)
      checkPushedInfo(sameCurrentMapping, "PushedPredicates: [region IS NOT NULL]")

      val disjunction = df.filter($"id" === 3 || $"city" === "Berlin").select("id")
      checkAnswer(disjunction, Seq(Row(1), Row(2), Row(3)))
      checkFiltersRemoved(disjunction, removed = false)
      checkPushedInfo(disjunction, "PushedPredicates: []")
    }
  }

  test("write dataframe to flint") {
    val indexName = "t0004"
    val mappings =
      """{
        |  "properties": {
        |    "aInt": {
        |      "type": "integer"
        |    }
        |  }
        |}""".stripMargin
    val options = openSearchOptions + (s"${DOC_ID_COLUMN_NAME.optionKey}" -> "aInt")
    Seq(Seq.empty, 1 to 14).foreach(data => {
      withIndexName(indexName) {
        index(indexName, oneNodeSetting, mappings, Seq.empty)
        if (data.nonEmpty) {
          data
            .toDF("aInt")
            .coalesce(1)
            .write
            .format("flint")
            .options(options)
            .mode("overwrite")
            .save(indexName)
        }

        val df = spark.range(15).toDF("aInt")
        df.coalesce(1)
          .write
          .format("flint")
          .options(options)
          .mode("overwrite")
          .save(indexName)

        val dfResult1 = spark.sqlContext.read
          .format("flint")
          .options(options)
          .load(indexName)
        checkAnswer(dfResult1, df)
      }
    })
  }

  test("write dataframe to flint ignore id column") {
    val indexName = "t0002"
    val mappings =
      """{
        |  "properties": {
        |    "aString": {
        |      "type": "keyword"
        |    }
        |  }
        |}""".stripMargin
    val options =
      openSearchOptions + (s"${DOC_ID_COLUMN_NAME.optionKey}" -> "aInt",
      s"${IGNORE_DOC_ID_COLUMN.optionKey}" -> "true")
    withIndexName(indexName) {
      index(indexName, oneNodeSetting, mappings, Seq.empty)

      val df = spark.createDataFrame(Seq((1, "string1"), (2, "string2"))).toDF("aInt", "aString")

      df.coalesce(1)
        .write
        .format("flint")
        .options(options)
        .mode("overwrite")
        .save(indexName)

      val dfResult1 = spark.sqlContext.read
        .format("flint")
        .options(options)
        .load(indexName)
      checkAnswer(dfResult1, df.drop("aInt"))
    }
  }

  test("write dataframe to flint with batch size configuration") {
    val indexName = "t0004"
    val options = openSearchOptions + (s"${DOC_ID_COLUMN_NAME.optionKey}" -> "aInt")
    Seq(0, 1).foreach(batchSize => {
      withIndexName(indexName) {
        val mappings =
          """{
            |  "properties": {
            |    "aInt": {
            |      "type": "integer"
            |    }
            |  }
            |}""".stripMargin
        index(indexName, oneNodeSetting, mappings, Seq.empty)

        val df = spark.range(15).toDF("aInt")
        df.coalesce(1)
          .write
          .format("flint")
          .options(options + ("spark.flint.write.batch_size" -> s"$batchSize"))
          .mode("overwrite")
          .save(indexName)

        checkAnswer(
          spark.sqlContext.read
            .format("flint")
            .options(openSearchOptions)
            .load(indexName),
          df)
      }
    })
  }

  test("streaming write to flint") {
    val indexName = "t0001"
    val inputData = MemoryStream[Int]
    val df = inputData.toDF().toDF("aInt")

    val checkpointDir = Utils.createTempDir(namePrefix = "stream.checkpoint").getCanonicalPath
    var query: StreamingQuery = null

    withIndexName(indexName) {
      val mappings =
        """{
          |  "properties": {
          |    "aInt": {
          |      "type": "integer"
          |    }
          |  }
          |}""".stripMargin
      index(indexName, oneNodeSetting, mappings, Seq.empty)

      try {
        query = df.writeStream
          .option("checkpointLocation", checkpointDir)
          .format("flint")
          .options(openSearchOptions)
          .option(s"${DOC_ID_COLUMN_NAME.optionKey}", "aInt")
          .start(indexName)

        inputData.addData(1, 2, 3)

        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }

        val outputDf = spark.sqlContext.read
          .format("flint")
          .options(openSearchOptions)
          .load(indexName)
          .as[Int]
        checkDatasetUnorderly(outputDf, 1, 2, 3)

      } finally {
        if (query != null) {
          query.stop()
        }
      }
    }
  }

  test("read index with spark conf") {
    val indexName = "t0001"
    withIndexName(indexName) {
      simpleIndex(indexName)
      spark.conf.set(FlintSparkConf.HOST_ENDPOINT.key, openSearchHost)
      spark.conf.set(FlintSparkConf.HOST_PORT.key, openSearchPort)

      val df = spark.sqlContext.read
        .format("flint")
        .load(indexName)
        .select("accountId", "eventName", "eventSource")

      assert(df.count() == 1)
      checkAnswer(df, Row("123", "event", "source"))
    }
  }

  test("datasource option should overwrite spark conf") {
    val indexName = "t0001"
    withIndexName(indexName) {
      simpleIndex(indexName)
      // set invalid host name and port which should be overwrite by datasource option.
      spark.conf.set(FlintSparkConf.HOST_ENDPOINT.key, "invalid host")
      spark.conf.set(FlintSparkConf.HOST_PORT.key, "0")

      val df = spark.sqlContext.read
        .format("flint")
        // override spark conf
        .options(openSearchOptions)
        .load(indexName)
        .select("accountId", "eventName", "eventSource")

      assert(df.count() == 1)
      checkAnswer(df, Row("123", "event", "source"))
    }
  }

  test("load and save date and timestamp type field") {
    val indexName = "t0001"
    Seq(
      """{
          |  "properties": {
          |    "aDate": {
          |      "type": "date",
          |      "format": "strict_date"
          |    },
          |    "aTimestamp": {
          |      "type": "date"
          |    }
          |  }
          |}""".stripMargin,
      """{
          |  "properties": {
          |    "aDate": {
          |      "type": "date",
          |      "format": "strict_date"
          |    },
          |    "aTimestamp": {
          |      "type": "date",
          |      "format": "strict_date_optional_time_nanos"
          |    }
          |  }
          |}""".stripMargin).foreach(mapping => {
      withIndexName(indexName) {
        index(indexName, oneNodeSetting, mapping, Seq.empty)

        val df = spark
          .range(1)
          .select(current_date().as("aDate"), current_timestamp().as("aTimestamp"))
          .cache()

        df.coalesce(1)
          .write
          .format("flint")
          .options(openSearchOptions)
          .mode("overwrite")
          .save(indexName)

        val dfResult1 = spark.sqlContext.read
          .format("flint")
          .options(openSearchOptions)
          .load(indexName)
        checkAnswer(dfResult1, df)
      }
    })
  }

  test("load timestamp field in epoch format") {
    val indexName = "t0001"
    Seq(
      """{
        |  "properties": {
        |    "aTimestamp": {
        |      "type": "date"
        |    }
        |  }
        |}""".stripMargin,
      """{
        |  "properties": {
        |    "aTimestamp": {
        |      "type": "date",
        |      "format": "epoch_millis"
        |    }
        |  }
        |}""".stripMargin).foreach(mapping => {
      withIndexName(indexName) {
        val docs = Seq("""{
            |  "aTimestamp": 1420070400000
            |}""".stripMargin)
        index(indexName, oneNodeSetting, mapping, docs)

        val df = spark.sqlContext.read
          .format("flint")
          .options(openSearchOptions)
          .load(indexName)
        checkAnswer(df, Row(Timestamp.valueOf("2014-12-31 16:00:00")))
      }
    })
  }

  // scalastyle:off
  /**
   * More reading at.
   * https://www.databricks.com/blog/2020/07/22/a-comprehensive-look-at-dates-and-timestamps-in-apache-spark-3-0.html
   */
  // scalastyle:on
  test("load timestamp using session timeZone conf") {
    val indexName = "t0001"
    Seq(("UTC", "2023-06-01 08:30:00 UTC"), ("PST", "2023-06-01 01:30:00 PST")).foreach {
      case (timezone, timestampStr) =>
        withIndexName(indexName) {
          val mapping =
            """{
              |  "properties": {
              |    "aTimestamp": {
              |      "type": "date",
              |      "format": "strict_date_optional_time_nanos"
              |    }
              |  }
              |}""".stripMargin

          /**
           * store 2 same timestamp represent with different timezone in OpenSearch
           */
          val docs = Seq(
            """{"aTimestamp": "2023-06-01T01:30:00.000000-0700"}""",
            """{"aTimestamp": "2023-06-01T08:30:00.000000+0000"}""")
          index(indexName, oneNodeSetting, mapping, docs)

          spark.conf.set("spark.sql.session.timeZone", timezone)
          val dfResult1 = spark.sqlContext.read
            .format("flint")
            .options(openSearchOptions)
            .load(indexName)
          checkAnswer(
            dfResult1,
            Seq(timestampStr, timestampStr)
              .toDF("aTimestamp")
              .select(to_timestamp($"aTimestamp", "yyyy-MM-dd HH:mm:ss z").as("aTimestamp")))
        }
    }
  }

  test("scan with date filter push-down") {
    val indexName = "t0001"
    withIndexName(indexName) {
      val mappings = """{
                       |  "properties": {
                       |    "aDate": {
                       |      "type": "date",
                       |      "format": "strict_date"
                       |    },
                       |    "aTimestamp": {
                       |      "type": "date",
                       |      "format": "strict_date_optional_time_nanos"
                       |    }
                       |  }
                       |}""".stripMargin
      index(indexName, oneNodeSetting, mappings, Seq.empty)

      spark.conf.set("spark.sql.session.timeZone", "UTC")

      val df =
        Seq(("2023-05-01", "2023-05-01 12:30:00 UTC"), ("2023-06-01", "2023-06-01 12:30:00 UTC"))
          .toDF("aDate", "aTimestamp")
          .select(
            to_date($"aDate").as("aDate"),
            to_timestamp($"aTimestamp", "yyyy-MM-dd HH:mm:ss z").as("aTimestamp"))
          .cache()
      df.coalesce(1)
        .write
        .format("flint")
        .options(openSearchOptions)
        .mode("overwrite")
        .save(indexName)

      val dfRead = spark.sqlContext.read
        .format("flint")
        .options(openSearchOptions)
        .load(indexName)

      val dfResult1 = dfRead.filter("aDate < date'2023-06-01'").select("aDate")
      checkFiltersRemoved(dfResult1)
      checkPushedInfo(dfResult1, "PushedPredicates: [aDate IS NOT NULL, aDate < 19509]")
      checkAnswer(dfResult1, Row(Date.valueOf("2023-05-01")))

      val dfResult2 = dfRead
        .filter("aTimestamp < timestamp'2023-06-01 12:29:59 UTC'")
        .select("aTimestamp")
      checkFiltersRemoved(dfResult2)
      checkPushedInfo(
        dfResult2,
        "PushedPredicates: [aTimestamp IS NOT NULL, aTimestamp < 1685622599000000]")
      checkAnswer(
        dfResult2,
        Seq("2023-05-01 12:30:00 UTC")
          .toDF("aTimestamp")
          .select(to_timestamp($"aTimestamp", "yyyy-MM-dd HH:mm:ss z").as("aTimestamp")))
    }
  }

  test("write dataframe to flint with batch bytes configuration") {
    val indexName = "tbatchbytes"
    val options = openSearchOptions + (s"${DOC_ID_COLUMN_NAME.optionKey}" -> "aInt")
    Seq("0b", "10b", "1mb").foreach(batchBytes => {
      withIndexName(indexName) {
        val mappings =
          """{
            |  "properties": {
            |    "aInt": {
            |      "type": "integer"
            |    }
            |  }
            |}""".stripMargin
        index(indexName, oneNodeSetting, mappings, Seq.empty)

        val df = spark.range(15).toDF("aInt")
        df.coalesce(1)
          .write
          .format("flint")
          .options(options + ("spark.flint.write.batch_bytes" -> s"$batchBytes"))
          .mode("overwrite")
          .save(indexName)

        checkAnswer(
          spark.sqlContext.read
            .format("flint")
            .options(openSearchOptions)
            .load(indexName),
          df)
      }
    })
  }

  /**
   * Copy from SPARK JDBCV2Suite.
   */
  def checkPushedInfo(df: DataFrame, expectedPlanFragment: String*): Unit = {
    df.queryExecution.optimizedPlan.collect { case _: DataSourceV2ScanRelation =>
      checkKeywordsExistsInExplain(df, expectedPlanFragment: _*)
    }
  }

  /**
   * Copy from SPARK JDBCV2Suite.
   */
  def checkFiltersRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val filters = df.queryExecution.optimizedPlan.collect { case f: Filter =>
      f
    }
    if (removed) {
      assert(filters.isEmpty)
    } else {
      assert(filters.nonEmpty)
    }
  }
}
