import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import common  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = common.get_spark("tests")
    yield session
    session.stop()
