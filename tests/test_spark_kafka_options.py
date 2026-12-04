from types import SimpleNamespace

import pytest

from spark import config

class FakeKafkaReader:
    def __init__(self):
        self.options = {}

    def format(self, value):
        self.options["format"] = value
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def load(self):
        return self


def test_read_kafka_uses_configured_batch_limit(monkeypatch):
    pytest.importorskip("pyspark")
    from spark.jobs import read_kafka

    reader = FakeKafkaReader()
    monkeypatch.setattr(config, "MAX_OFFSETS_PER_TRIGGER", 2000)

    result = read_kafka(SimpleNamespace(readStream=reader), "netflow,fw_logs")

    assert result is reader
    assert reader.options["maxOffsetsPerTrigger"] == "2000"
    assert reader.options["subscribe"] == "netflow,fw_logs"


def test_read_kafka_allows_explicit_batch_limit_override():
    pytest.importorskip("pyspark")
    from spark.jobs import read_kafka

    reader = FakeKafkaReader()

    read_kafka(SimpleNamespace(readStream=reader), "silver_events", max_offsets=750)

    assert reader.options["maxOffsetsPerTrigger"] == "750"


def test_read_kafka_allows_latest_for_a_new_live_only_query():
    pytest.importorskip("pyspark")
    from spark.jobs import read_kafka

    reader = FakeKafkaReader()

    read_kafka(SimpleNamespace(readStream=reader), "silver_events", starting_offsets="latest")

    assert reader.options["startingOffsets"] == "latest"
