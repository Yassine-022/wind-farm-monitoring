import json
import unittest
from datetime import datetime

from archive import flatten
from consumer import NUMERIC_FIELDS, ValidationError, build_stream_fields, parse_and_validate
from simulate import readings


class StreamTests(unittest.TestCase):
    def setUp(self):
        self.topic, self.msg = next(readings(1, datetime(2026, 1, 1)))

    def parse(self):
        return parse_and_validate(self.topic, json.dumps(self.msg).encode())

    def test_null_is_preserved_in_archive(self):
        key = NUMERIC_FIELDS[0]
        self.msg["data"][key] = None
        msg, missing = self.parse()
        self.assertEqual(missing, [key])
        doc = flatten("123-0", build_stream_fields(msg))
        self.assertIsNone(doc[key])
        self.assertEqual(doc["_id"], "123-0")
        self.assertEqual(doc["turbine_id"], "T101")

    def test_mismatched_topic(self):
        self.msg["turbine_id"] = "T102"
        with self.assertRaises(ValidationError):
            self.parse()

    def test_bad_measurements(self):
        for value in [True, "5", float("inf"), float("nan")]:
            self.msg["data"][NUMERIC_FIELDS[0]] = value
            with self.subTest(value=value), self.assertRaises(ValidationError):
                self.parse()

    def test_three_streams(self):
        self.assertEqual(len({topic for topic, _ in readings(2, datetime.now())}), 3)
