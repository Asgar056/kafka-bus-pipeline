from decimal import Decimal

import pytest

from pipeline.config import WindowConfig
from pipeline.validation import Event


@pytest.fixture
def config():
    return WindowConfig(size_ms=60_000, lateness_ms=30_000)


@pytest.fixture
def make_event():
    counter = iter(range(1_000_000))

    def make(second: float, value="10", bus="bus-001"):
        return Event(f"e{next(counter)}", bus, int(second * 1000), Decimal(value))

    return make
