#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

import inspect
import pydoc
from unittest import TestCase, main

import pulsar


class EnumsTest(TestCase):

    def test_result_doc(self):
        doc = pydoc.getdoc(pulsar.Result)
        self.assertTrue(doc.startswith("Collection of return codes"))
        self.assertEqual(doc, inspect.getdoc(pulsar.Result))

        rendered = pydoc.plain(pydoc.render_doc(pulsar.Result))
        self.assertIn("Collection of return codes", rendered)

        entries = getattr(pulsar.Result, "__entries")
        self.assertEqual(set(pulsar.Result.__members__.keys()), set(entries.keys()))
        for name in pulsar.Result.__members__:
            member_doc = entries[name][1]
            self.assertIsInstance(member_doc, str, f"Result.{name} is missing a docstring")
            self.assertTrue(member_doc.strip(), f"Result.{name} has an empty docstring")
            self.assertIn(f"\n{name}\n    {member_doc}", doc)
            self.assertIn(member_doc, rendered)

        self.assertEqual(entries["Ok"][1], "Operation successful")
        self.assertEqual(entries["Timeout"][1], "Operation timed out")
        self.assertEqual(entries["OperationNotSupported"][1], "Operation not supported")
        self.assertEqual(
            entries["AlreadyClosed"][1],
            "Producer/Consumer is already closed and not accepting any operation",
        )

    def test_result_compatibility_and_other_enums_doc(self):
        self.assertEqual(pulsar.Result.Ok, 0)
        self.assertEqual(int(pulsar.Result.Ok), 0)
        self.assertEqual(pulsar.Result.Ok.name, "Ok")
        self.assertEqual(pulsar.Result.Ok.value, 0)
        self.assertEqual(str(pulsar.Result.Ok), "Result.Ok")
        self.assertEqual(repr(pulsar.Result.Ok), "<Result.Ok: 0>")

        initial_pos_doc = pulsar.InitialPosition.__doc__
        self.assertIn("Supported initial position", initial_pos_doc)
        self.assertIn("Members:", initial_pos_doc)
        self.assertIn("Latest", initial_pos_doc)


if __name__ == "__main__":
    main()
