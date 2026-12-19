/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.apache.spark.sql.flint.storage

import scala.io.Source

import org.apache.spark.FlintSuite
import org.apache.spark.sql.connector.expressions.{FieldReference, GeneralScalarExpression, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.flint.datatype.{FlintDataType, FlintMetadataExtensions}
import org.apache.spark.sql.flint.datatype.FlintMetadataExtensions.MetadataBuilderExtension
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._

class FlintQueryCompilerSuite extends FlintSuite {

  test("compile a list of expressions should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        Array(EqualTo("aInt", 1).toV2, EqualTo("aOtherInt", 2).toV2))
    assertResult(
      """{"bool":{"filter":[{"term":{"aInt":{"value":1}}},{"term":{"aOtherInt":{"value":2}}}]}}""")(
      query)
  }

  test("compile a list of expressions contain one expression should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(Array(EqualTo("aInt", 1).toV2))
    assertResult("""{"term":{"aInt":{"value":1}}}""")(query)
  }

  test("compile a empty list of expressions should return empty") {
    val query =
      FlintQueryCompiler(schema()).compile(Array.empty[Predicate])
    assert(query.isEmpty)
  }

  test("compile unsupported expression abs(aInt) should return empty string") {
    val query = FlintQueryCompiler(schema()).compile(
      // SPARK V2ExpressionBuilder define the expression.
      new GeneralScalarExpression("ABS", Array(FieldReference.apply("aInt"))))
    assert(query.isEmpty)
  }

  test("compile and(aInt=1, aOtherInt=2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(And(EqualTo("aInt", 1), EqualTo("aOtherInt", 2)).toV2)
    assertResult(
      """{"bool":{"filter":[{"term":{"aInt":{"value":1}}},{"term":{"aOtherInt":{"value":2}}}]}}""")(
      query)
  }

  test("compile or(aInt=1, aOtherInt=2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(Or(EqualTo("aInt", 1), EqualTo("aOtherInt", 2)).toV2)
    // scalastyle:off
    assertResult(
      """{"bool":{"should":[{"bool":{"filter":{"term":{"aInt":{"value":1}}}}},{"bool":{"filter":{"term":{"aOtherInt":{"value":2}}}}}]}}""")(
      query)
    // scalastyle:on
  }

  test("compile and(aInt>1, aOtherInt>2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(GreaterThan("aInt", 1), GreaterThan("aOtherInt", 2)).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"gt":1}}},{"range":{"aOtherInt":{"gt":2}}}]}}""")(
      query)
  }

  test("compile and(aInt>=1, aOtherInt>=2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(GreaterThanOrEqual("aInt", 1), GreaterThanOrEqual("aOtherInt", 2)).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"gte":1}}},{"range":{"aOtherInt":{"gte":2}}}]}}""")(
      query)
  }

  test("compile and(aInt<1, aOtherInt<2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(LessThan("aInt", 1), LessThan("aOtherInt", 2)).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"lt":1}}},{"range":{"aOtherInt":{"lt":2}}}]}}""")(
      query)
  }

  test("compile and(aInt<=1, aOtherInt<=2) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        And(LessThanOrEqual("aInt", 1), LessThanOrEqual("aOtherInt", 2)).toV2)
    assertResult(
      """{"bool":{"filter":[{"range":{"aInt":{"lte":1}}},{"range":{"aOtherInt":{"lte":2}}}]}}""")(
      query)
  }

  test("compile aInt IN (1, 2, 3) should successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(In("aInt", Array(1, 2, 3)).toV2)
    assertResult("""{"terms":{"aInt":[1,2,3]}}""")(query)
  }

  test("keep keyword predicates in Spark when indexing history is unknown") {
    val compiler = FlintQueryCompiler(schema())
    val predicates = Seq(
      EqualTo("aString", "s"),
      GreaterThan("aString", "s"),
      GreaterThanOrEqual("aString", "s"),
      LessThan("aString", "s"),
      LessThanOrEqual("aString", "s"),
      In("aString", Array("s", "t")),
      StringStartsWith("aString", "s"),
      StringContains("aString", "s"),
      StringEndsWith("aString", "s"),
      IsNull("aString"),
      IsNotNull("aString"))
    predicates.foreach { predicate =>
      assert(compiler.compileOpt(predicate.toV2).isEmpty, predicate.toString)
    }
  }

  test("compile CONTAINS(aText, s) should use match query") {
    val query = FlintQueryCompiler(schema()).compile(StringContains("aText", "s").toV2)
    assertResult("""{"match":{"aText":{"query":"s"}}}""")(query)
  }

  test("compile null checks on an integer and an analyzed text field") {
    val compiler = FlintQueryCompiler(schema())
    assertResult("""{"bool":{"must_not":{"exists":{"field":"aInt"}}}}""")(
      compiler.compile(IsNull("aInt").toV2))
    assertResult("""{"exists":{"field":"aText"}}""")(compiler.compile(IsNotNull("aText").toV2))
  }

  test("compile BLOOM_FILTER_MIGHT_CONTAIN(aInt, 1) successfully") {
    val query =
      FlintQueryCompiler(schema()).compile(
        new Predicate(
          "BLOOM_FILTER_MIGHT_CONTAIN",
          Array(FieldReference("aInt"), LiteralValue(1, IntegerType))))

    val code = Source.fromResource("bloom_filter_query.script").getLines().mkString(" ")
    assertResult(s"""
         |{
         |  "bool": {
         |    "filter": {
         |      "script": {
         |        "script": {
         |          "lang": "painless",
         |          "source": "$code",
         |          "params": {
         |            "fieldName": "aInt",
         |            "value": 1
         |          }
         |        }
         |      }
         |    }
         |  }
         |}
         |""".stripMargin)(query)
  }

  test("keep keyword equality and object null checks in Spark") {
    val schema = FlintDataType.deserialize("""{"properties":{"address":{"properties":{
        |  "city":{"type":"text","fields":{"raw":{"type":"keyword"}}}
        |}}}}""".stripMargin)
    val compiler = FlintQueryCompiler(schema)

    assert(compiler.compileOpt(EqualTo("address.city", "Berlin").toV2).isEmpty)
    assert(compiler.compileOpt(IsNull("address").toV2).isEmpty)
    assert(compiler.compileOpt(IsNotNull("address").toV2).isEmpty)
    assertResult("""{"exists":{"field":"address.city"}}""")(
      compiler.compile(IsNotNull("address.city").toV2))
  }

  test("a keyword predicate keeps its OR and NOT expressions in Spark") {
    val compiler = FlintQueryCompiler(schema())
    val keyword = EqualTo("aString", "s")

    assert(compiler.compileOpt(Or(EqualTo("aInt", 1), keyword).toV2).isEmpty)
    assert(compiler.compileOpt(Not(keyword).toV2).isEmpty)
  }

  test("check the field type in every index before pushing a predicate") {
    val logical = StructType(Seq(StructField("value", IntegerType)))
    val keyword = StructType(Seq(StructField("value", StringType)))
    val equal = EqualTo("value", 1)
    val isNotNull = IsNotNull("value")

    val matching = FlintQueryCompiler(logical, Seq(Some(logical), Some(logical)))
    assert(matching.compileOpt(equal.toV2).nonEmpty)
    assert(matching.compileOpt(isNotNull.toV2).nonEmpty)

    Seq(None, Some(keyword), Some(StructType(Nil))).foreach { otherIndex =>
      val compiler = FlintQueryCompiler(logical, Seq(Some(logical), otherIndex))
      assert(compiler.compileOpt(equal.toV2).isEmpty)
      assert(compiler.compileOpt(isNotNull.toV2).isEmpty)
    }
  }

  test("compile text field without keyword subfield should return empty") {
    val schema = StructType(
      Seq(
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().withTextField.build())))

    val query = FlintQueryCompiler(schema).compile(EqualTo("aText", "text").toV2)
    assertResult("")(query)
  }

  test("Bug fix, https://github.com/opensearch-project/opensearch-spark/issues/1056") {
    val schema = StructType(
      Seq(
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().withTextField.build())))

    val query = FlintQueryCompiler(schema).compile(Not(EqualTo("aText", "text")).toV2)
    assertResult("")(query)
  }

  protected def schema(): StructType = {
    StructType(
      Seq(
        StructField("aString", StringType, nullable = true),
        StructField("aInt", IntegerType, nullable = true),
        StructField("aOtherInt", IntegerType, nullable = true),
        StructField(
          "aText",
          StringType,
          nullable = true,
          new MetadataBuilder().putString("osType", "text").build())))
  }
}
