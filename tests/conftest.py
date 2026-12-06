import os
import sys
import time

# Python datetimes in tests are UTC, matching the jobs (session time zone UTC).
os.environ["TZ"] = "UTC"
time.tzset()

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    from outage_forecast.spark_utils import get_spark

    s = get_spark("tests")
    yield s
    s.stop()
