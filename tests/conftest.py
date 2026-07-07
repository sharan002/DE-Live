import shutil
import tempfile

import pytest

from src.utils.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("pytest")
    yield session
    session.stop()


@pytest.fixture()
def tmp_delta_dir():
    path = tempfile.mkdtemp(prefix="delta_test_")
    yield path
    shutil.rmtree(path, ignore_errors=True)
