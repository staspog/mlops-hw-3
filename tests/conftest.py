from pathlib import Path

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--trace-dir", default=None, help="Сохранить трассы искусственных сбоев")


@pytest.fixture
def trace_dir(request: pytest.FixtureRequest) -> Path | None:
    value: str | None = request.config.getoption("--trace-dir")
    if value:
        path = Path(value)
        path.mkdir(parents=True, exist_ok=True)
        return path
    return None
