"""Northstar Retail Module 05 metadata contract tests.

These tests use Python's standard library only. They validate the agreed
metadata shapes and JSON round-trip compatibility; they do not connect to
or test an Airflow XCom backend.
"""

import json
import unittest


VALIDATION_METADATA = {
    "source": "orders",
    "manifest_ref": "retail/control/orders/manifest.json",
    "record_count": 1500,
    "validation_status": "VALID",
    "current_run_id": "manual__example-run-id",
}

GLUE_METADATA = {
    "glue_run_id": "jr_northstar_001",
    "curated_prefix": "retail/curated/orders/",
}

ATHENA_METADATA = {
    "quality_status": "PASSED",
    "verified_row_count": 1495,
    "rejected_row_count": 5,
}


def assert_json_compatible(test_case, payload):
    """Assert that a payload can be encoded and decoded as JSON."""
    encoded = json.dumps(payload)
    decoded = json.loads(encoded)
    test_case.assertEqual(decoded, payload)


class NorthstarXComMetadataContractTests(unittest.TestCase):

    def test_validation_metadata_contract(self):
        self.assertEqual(VALIDATION_METADATA["source"], "orders")
        self.assertIsInstance(VALIDATION_METADATA["manifest_ref"], str)
        self.assertIsInstance(VALIDATION_METADATA["record_count"], int)
        self.assertIsInstance(VALIDATION_METADATA["validation_status"], str)
        self.assertIsInstance(VALIDATION_METADATA["current_run_id"], str)

    def test_glue_metadata_contract(self):
        self.assertIsInstance(GLUE_METADATA["glue_run_id"], str)
        self.assertIsInstance(GLUE_METADATA["curated_prefix"], str)
        self.assertTrue(GLUE_METADATA["curated_prefix"].endswith("/"))

    def test_athena_metadata_contract(self):
        self.assertIsInstance(ATHENA_METADATA["quality_status"], str)
        self.assertIsInstance(ATHENA_METADATA["verified_row_count"], int)
        self.assertIsInstance(ATHENA_METADATA["rejected_row_count"], int)

    def test_all_payloads_support_json_round_trip(self):
        for payload in (
            VALIDATION_METADATA,
            GLUE_METADATA,
            ATHENA_METADATA,
        ):
            with self.subTest(payload=payload):
                assert_json_compatible(self, payload)

    def test_dataset_or_runtime_objects_are_not_in_contract(self):
        forbidden_examples = [
            object(),  # placeholder for clients, sessions, or runtime objects
            {1, 2, 3},  # set is not JSON serializable
        ]

        for value in forbidden_examples:
            with self.subTest(value_type=type(value).__name__):
                with self.assertRaises(TypeError):
                    json.dumps({"payload": value})


if __name__ == "__main__":
    unittest.main(verbosity=2)
