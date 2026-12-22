import pytest


@pytest.fixture(scope="session")
def spark():
    from power.transform import spark_session
    s = spark_session("tests")
    yield s
    s.stop()
