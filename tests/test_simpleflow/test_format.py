from __future__ import annotations

import json
import os
import random
import sys
import unittest
from typing import Any, cast
from unittest import mock

import boto3
from moto import mock_aws

from simpleflow import constants, format
from simpleflow.format import JumboTooLargeError
from simpleflow.storage import push_content


class TestFormat(unittest.TestCase):
    def setUp(self):
        pass

    def tearDown(self):
        # reset jumbo fields bucket so most tests will have jumbo fields disabled
        os.environ["SIMPLEFLOW_JUMBO_FIELDS_BUCKET"] = ""

    def setup_jumbo_fields(self, bucket):
        os.environ["SIMPLEFLOW_JUMBO_FIELDS_BUCKET"] = bucket
        self.client = boto3.client("s3", region_name="us-east-1")
        self.client.create_bucket(Bucket=bucket.split("/")[0])

    @mock_aws
    def test_encode_none(self):
        self.assertEqual(format.encode(None, 1), None)

    @mock_aws
    def test_encode_smaller(self):
        MAX_LENGTH = random.randint(10, 1000)
        message = "A" * (MAX_LENGTH // 2)
        self.assertEqual(
            format.encode(message, MAX_LENGTH),
            message,
        )

    @mock_aws
    def test_encode_longer(self):
        MAX_LENGTH = random.randint(10, 1000)
        message = "A" * (MAX_LENGTH + 1)
        with self.assertRaisesRegex(JumboTooLargeError, "Message too long"):
            format.encode(message, MAX_LENGTH)

    @mock_aws
    def test_identity_truncation(self):
        self.setup_jumbo_fields("jumbo-bucket")
        message = "A" * (constants.MAX_RESULT_LENGTH * 2)
        formatted_identity = cast(str, format.identity(message))
        self.assertEqual(constants.MAX_IDENTITY_LENGTH, len(formatted_identity))
        self.assertFalse(formatted_identity.startswith("simpleflow+s3://jumbo-bucket/"))

    @mock_aws
    def test_jumbo_fields_encoding_without_directory(self):
        self.setup_jumbo_fields("jumbo-bucket")
        message = "A" * 64000
        encoded = format.result(message)
        # => simpleflow+s3://jumbo-bucket/f6ea95a<...>ea3 64002

        assert encoded.startswith("simpleflow+s3://jumbo-bucket/")
        self.assertEqual(encoded.split()[1], "64002")

        key = encoded.split()[0].replace("simpleflow+s3://jumbo-bucket/", "")
        self.assertEqual(
            self.client.get_object(Bucket="jumbo-bucket", Key=key)["Body"].read().decode("utf-8"),
            json.dumps(message),
        )

    @mock_aws
    def test_jumbo_fields_encoding_with_directory(self):
        self.setup_jumbo_fields("jumbo-bucket/with/subdir")
        message = "A" * 64000
        encoded = format.result(message)
        # => simpleflow+s3://jumbo-bucket/with/subdir/f6ea95a<...>ea3 64002

        assert encoded.startswith("simpleflow+s3://jumbo-bucket/with/subdir/")
        self.assertEqual(encoded.split()[1], "64002")

        key = encoded.split()[0].replace("simpleflow+s3://jumbo-bucket/", "")
        self.assertEqual(
            self.client.get_object(Bucket="jumbo-bucket", Key=key)["Body"].read().decode("utf-8"),
            json.dumps(message),
        )

    @mock_aws
    def test_jumbo_fields_with_directory_strip_trailing_slash(self):
        self.setup_jumbo_fields("jumbo-bucket/with/subdir/")
        message = "A" * 64000
        encoded = format.result(message)

        assert not encoded.startswith("simpleflow+s3://jumbo-bucket/with/subdir//")

    @mock_aws
    def test_jumbo_fields_encoding_raise_if_encoded_form_overflows_thresholds(self):
        # 'reason' field is limited to 256 chars for instance
        self.setup_jumbo_fields("jumbo-bucket/with/a/very/long/name/" + "a" * 256)

        message = "A" * 500
        with self.assertRaisesRegex(JumboTooLargeError, "Jumbo field signature is longer than"):
            format.reason(message)

    @mock_aws
    def test_decode(self):
        self.setup_jumbo_fields("jumbo-bucket")
        push_content("jumbo-bucket", "abc", "decoded jumbo field yay!")

        cases: list[tuple[str | None, Any]] = [
            (None, None),
            ("foo bar baz", "foo bar baz"),
            ('"a string"', "a string"),
            ("[1, 2]", [1, 2]),
            ("simpleflow+s3://jumbo-bucket/abc 24", "decoded jumbo field yay!"),
        ]

        for case in cases:
            self.assertEqual(case[1], format.decode(case[0]))

    @mock_aws
    def test_decode_no_parse_json(self):
        self.setup_jumbo_fields("jumbo-bucket")
        push_content("jumbo-bucket", "abc", "decoded jumbo field yay!")

        cases = [
            [None, None],
            ["foo bar baz", "foo bar baz"],
            ['"a string"', '"a string"'],
            ["[1, 2]", "[1, 2]"],
            ["simpleflow+s3://jumbo-bucket/abc 24", "decoded jumbo field yay!"],
        ]

        for case in cases:
            self.assertEqual(case[1], format.decode(case[0], parse_json=False))

    def test_disk_cache_without_diskcache_installed(self):
        # sys.modules[name] = None makes `import name` raise ImportError
        with (
            mock.patch.object(format, "SIMPLEFLOW_ENABLE_DISK_CACHE", True),
            mock.patch.dict(sys.modules, {"diskcache": None}),
            self.assertLogs(format.logger, level="WARNING") as logs,
            self.assertWarns(DeprecationWarning),
        ):
            format._set_cached("dir/written", "content")
            self.assertIsNone(format._get_cached("dir/not-in-memory"))
        self.assertEqual(len(logs.records), 2)
