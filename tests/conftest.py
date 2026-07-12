import tempfile

import pytest

from job_engine.db import JobEngineDB
from job_engine.queue import Queue
from job_engine.dead_letter import DeadLetterManager


@pytest.fixture
def db():
    with tempfile.NamedTemporaryFile(suffix=".db") as f:
        yield JobEngineDB(f.name)


@pytest.fixture
def queue(db):
    return Queue(db)


@pytest.fixture
def dead_letter(db):
    return DeadLetterManager(db)
