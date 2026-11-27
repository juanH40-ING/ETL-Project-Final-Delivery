import sqlite3

import pytest

from ml.features import LEAKY_COLUMNS
from streaming.consumer import persist_prediction, process_message, load_model
from streaming.producer import fetch_stream_events
from streaming.schema import validate_event
from src.utils.config import DB_PATH, MODEL_PATH


@pytest.fixture(scope="module")
def ready():
    from src.etl.run_pipeline import run_end_to_end_pipeline
    run_end_to_end_pipeline(train_ml=True, run_id="stream_setup")
    return load_model(MODEL_PATH)


def test_producer_events_follow_contract_and_never_leak(ready):
    events = fetch_stream_events(limit=20, randomize=True)
    assert len(events) == 20
    for e in events:
        assert validate_event(e) == []
        assert not set(LEAKY_COLUMNS) & set(e)
    assert len({e["event_id"] for e in events}) == 20


def test_consumer_scores_each_valid_message(ready):
    conn = sqlite3.connect(DB_PATH)
    for e in fetch_stream_events(limit=10):
        rec, errors = process_message(ready, e, conn)
        assert errors == [] and 0.0 <= rec["severe_probability"] <= 1.0
        assert rec["alert_level"] in {"HIGH", "MEDIUM", "LOW"}
    assert conn.execute("SELECT COUNT(*) FROM fact_predicciones_streaming").fetchone()[0] == 10
    conn.close()


def test_replayed_message_does_not_duplicate(ready):
    conn = sqlite3.connect(DB_PATH)
    e = fetch_stream_events(limit=1)[0]
    rec, _ = process_message(ready, e, conn)
    assert persist_prediction(conn, rec) is False
    conn.close()


def test_invalid_messages_are_rejected(ready):
    e = fetch_stream_events(limit=1)[0]
    bad = dict(e); bad.pop("comuna")
    assert process_message(ready, bad)[0] is None
    leaky = dict(e); leaky["es_grave"] = 1
    assert process_message(ready, leaky)[0] is None
    assert process_message(ready, b"not json")[0] is None
    nullable = dict(e); nullable["numero_vehiculos"] = None       # allowed: imputed by the pipeline
    assert process_message(ready, nullable)[0] is not None


def test_scoring_consumer_loop_with_fake_kafka(ready, monkeypatch):
    """Exercise ScoringConsumer.run() end-to-end with an in-memory stand-in for KafkaConsumer."""
    import json, sys, types
    from streaming.consumer import ScoringConsumer

    events = fetch_stream_events(limit=5)
    msgs = [types.SimpleNamespace(value=json.dumps(e).encode(), offset=i) for i, e in enumerate(events)]
    msgs.append(types.SimpleNamespace(value=b'{"broken": true}', offset=99))

    class FakeConsumer:
        def __init__(self, *a, **k): pass
        def __iter__(self): return iter(msgs)
        def close(self): pass

    monkeypatch.setitem(sys.modules, "kafka", types.SimpleNamespace(KafkaConsumer=FakeConsumer))
    c = ScoringConsumer(persist=False)
    c.run(max_messages=6)
    snap = c.snapshot()
    assert snap["counters"] == {"consumed": 6, "scored": 5, "invalid": 1}
    assert len(snap["records"]) == 5 and snap["invalid"][0]["offset"] == 99
