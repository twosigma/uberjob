#
# Copyright 2020 Two Sigma Open Source, LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
import datetime as dt
import operator
import os
import time
import unittest
from contextlib import contextmanager
from tempfile import TemporaryDirectory
from unittest import TestCase

import uberjob
from uberjob.stores import JsonFileStore, PathSource, TouchFileStore

UTC = dt.timezone.utc
TIME_ZONES = ["UTC", "America/New_York", "Asia/Tokyo", "Australia/Lord_Howe"]


@contextmanager
def local_time_zone(name):
    old = os.environ.get("TZ")
    os.environ["TZ"] = name
    time.tzset()
    try:
        yield
    finally:
        if old is None:
            del os.environ["TZ"]
        else:
            os.environ["TZ"] = old
        time.tzset()


def _set_mtime(path, t):
    os.utime(path, (t.timestamp(), t.timestamp()))


@unittest.skipUnless(hasattr(time, "tzset"), "requires time.tzset")
class TimeZoneTestCase(TestCase):
    def test_file_modified_times_are_utc(self):
        t = dt.datetime(2025, 11, 2, 6, 10, tzinfo=UTC)
        for zone in TIME_ZONES:
            with self.subTest(zone=zone), local_time_zone(zone):
                with TemporaryDirectory() as tempdir:
                    for value_store in (
                        TouchFileStore(os.path.join(tempdir, "touch")),
                        JsonFileStore(os.path.join(tempdir, "json")),
                    ):
                        value_store.write(
                            None if isinstance(value_store, TouchFileStore) else 1
                        )
                        _set_mtime(value_store.path, t)
                        self.assertEqual(value_store.get_modified_time(), t)
                    path = os.path.join(tempdir, "json")
                    self.assertEqual(PathSource(path).get_modified_time(), t)

    def _run(self, source_time, derived_time, fresh_time=None):
        with TemporaryDirectory() as tempdir:
            source = JsonFileStore(os.path.join(tempdir, "a.json"))
            derived = JsonFileStore(os.path.join(tempdir, "b.json"))
            source.write(1)
            derived.write("old")
            _set_mtime(source.path, source_time)
            _set_mtime(derived.path, derived_time)
            plan, registry = uberjob.Plan(), uberjob.Registry()
            x = registry.source(plan, source)
            y = plan.call(operator.add, x, 1)
            registry.add(y, derived)
            uberjob.run(plan, registry=registry, fresh_time=fresh_time, progress=False)
            return derived.read() == 2

    def test_staleness_does_not_depend_on_the_local_time_zone(self):
        now = dt.datetime.now(UTC)
        hours = lambda n: dt.timedelta(hours=n)  # noqa: E731
        for zone in TIME_ZONES:
            with self.subTest(zone=zone), local_time_zone(zone):
                # The source changed after the derived file was written. In New York the clocks went back in between,
                # so the local time of the source is earlier than the local time of the derived file.
                self.assertTrue(
                    self._run(
                        dt.datetime(2025, 11, 2, 6, 10, tzinfo=UTC),
                        dt.datetime(2025, 11, 2, 5, 50, tzinfo=UTC),
                    )
                )
                # The derived file is older than fresh_time.
                self.assertTrue(
                    self._run(now - hours(9), now - hours(5), now - hours(1))
                )
                # The derived file is newer than fresh_time.
                self.assertFalse(
                    self._run(now - hours(9), now - hours(1) / 12, now - hours(1))
                )
                # A naive fresh_time is interpreted as UTC.
                naive_now = dt.datetime.now(UTC).replace(tzinfo=None)
                self.assertTrue(
                    self._run(now - hours(9), now - hours(5), naive_now - hours(1))
                )
                self.assertFalse(
                    self._run(now - hours(9), now - hours(1) / 12, naive_now - hours(1))
                )
