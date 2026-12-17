import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from neo4j_spark_ingest import Neo4jIngestionPlan, SparkSource, neo4j_ingest_jar_path

"""
This is just a smoke test for the build tool. White box testing via mocks asserting
that expected call paths are traversed. We do more testing for Neo4jIngestionPlan in
the JVM module.
"""


class PlanTest(unittest.TestCase):
    def test_plan_converts_python_objects_and_variables(self):
        spark = MagicMock()
        dataframe = MagicMock()
        java_sources = spark._jvm.java.util.HashSet.return_value
        java_variables = spark._jvm.java.util.HashMap.return_value
        java_spec = spark._jvm.java.io.StringReader.return_value
        java_plan = (
            spark._jvm.org.neo4j.spark.ingest.Neo4jIngestionApi.plan.return_value
        )

        result = Neo4jIngestionPlan.plan(
            spark,
            [SparkSource("customer", dataframe)],
            "version: '1'",
            {
                "url": "neo4j://localhost:7687",
                "workers": 4,
                "batchSize": 20_000,
                "someFlag": True,
                "ratio": 1.5,
            },
        )

        java_source = spark._jvm.org.neo4j.spark.ingest.SparkSource.return_value
        spark._jvm.org.neo4j.spark.ingest.SparkSource.assert_called_once_with(
            "customer", dataframe._jdf
        )
        java_sources.add.assert_called_once_with(java_source)
        java_variables.put.assert_any_call("url", "neo4j://localhost:7687")
        java_variables.put.assert_any_call("workers", 4)
        java_variables.put.assert_any_call("batchSize", 20_000)
        java_variables.put.assert_any_call("someFlag", True)
        java_variables.put.assert_any_call("ratio", 1.5)
        spark._jvm.java.io.StringReader.assert_called_once_with("version: '1'")
        spark._jvm.org.neo4j.spark.ingest.Neo4jIngestionApi.plan.assert_called_once_with(
            spark._jsparkSession, java_sources, java_spec, java_variables
        )

        result.ingest(disjoint=True)
        java_plan.ingest.assert_called_once_with(True)

    def test_plan_uses_overload_without_variables_when_none_are_given(self):
        spark = MagicMock()
        java_sources = spark._jvm.java.util.HashSet.return_value
        java_spec = spark._jvm.java.io.StringReader.return_value

        Neo4jIngestionPlan.plan(
            spark,
            [SparkSource("customer", MagicMock())],
            "version: '1'",
        )

        spark._jvm.java.util.HashMap.assert_not_called()
        spark._jvm.org.neo4j.spark.ingest.Neo4jIngestionApi.plan.assert_called_once_with(
            spark._jsparkSession, java_sources, java_spec
        )

    def test_plan_rejects_none_variable_values(self):
        spark = MagicMock()

        with self.assertRaisesRegex(ValueError, "cannot be None"):
            Neo4jIngestionPlan.plan(
                spark,
                [SparkSource("customer", MagicMock())],
                "version: '1'",
                {"url": None},
            )

    def test_plan_rejects_non_primitive_variable_values(self):
        spark = MagicMock()

        with self.assertRaisesRegex(TypeError, "string, number or boolean"):
            Neo4jIngestionPlan.plan(
                spark,
                [SparkSource("customer", MagicMock())],
                "version: '1'",
                {"labels": ["Person"]},
            )

    def test_plan_accepts_spec_path(self):
        spark = MagicMock()

        with tempfile.TemporaryDirectory() as tmp_dir:
            spec_path = Path(tmp_dir) / "import-spec.yaml"
            spec_path.write_text("version: '1'", encoding="utf-8")
            Neo4jIngestionPlan.plan(spark, set(), spec_path)

        spark._jvm.java.io.StringReader.assert_called_once_with("version: '1'")

    def test_plan_accepts_bytes_and_streams(self):
        cases = [
            (b"version: '1'", "bytes"),
            (bytearray(b"version: '1'"), "bytearray"),
            (io.StringIO("version: '1'"), "text stream"),
            (io.BytesIO(b"version: '1'"), "binary stream"),
        ]

        for import_spec, label in cases:
            with self.subTest(spec=label):
                spark = MagicMock()
                Neo4jIngestionPlan.plan(spark, set(), import_spec)
                spark._jvm.java.io.StringReader.assert_called_once_with(
                    "version: '1'"
                )

    def test_plan_rejects_unsupported_spec(self):
        with self.assertRaises(TypeError):
            Neo4jIngestionPlan.plan(MagicMock(), set(), 42)

    def test_jar_path_has_a_stable_name(self):
        self.assertEqual(
            Path(neo4j_ingest_jar_path()).name, "neo4j-spark-ingest.jar"
        )


if __name__ == "__main__":
    unittest.main()
