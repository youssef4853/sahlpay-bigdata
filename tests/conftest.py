import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in (ROOT, os.path.join(ROOT, "spark"), os.path.join(ROOT, "producer"), os.path.join(ROOT, "graphframes")):
    if p not in sys.path:
        sys.path.insert(0, p)
# Python workers must be able to import utils.* (Python UDFs are pickled by reference to their module)
os.environ["PYTHONPATH"] = os.pathsep.join([os.path.join(ROOT, "spark")] + ([os.environ["PYTHONPATH"]] if os.environ.get("PYTHONPATH") else []))
os.environ.setdefault("LOCAL_MODE", "1")
os.environ.setdefault("LAKE_ROOT", "/tmp/sahlpay_test_lake")
import pytest  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from utils.storage import get_spark
    s = get_spark("sahlpay-tests", shuffle_partitions=4)
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
