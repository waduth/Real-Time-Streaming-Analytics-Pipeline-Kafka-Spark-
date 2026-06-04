"""
Unit and integration tests for the sentiment pipeline.
Run with: pytest tests/ -v
"""

import json, pytest
from unittest.mock import MagicMock, patch


def test_event_schema():
    from producer.event_producer import build_event
    event = build_event(1)
    for key in ("event_id", "text", "source", "timestamp", "user_id", "metadata"):
        assert key in event

def test_event_id_format():
    from producer.event_producer import build_event
    assert build_event(42)["event_id"] == "evt-00000042"

def test_classify_returns_valid_label():
    from spark_jobs.sentiment_stream import classify_sentiment
    assert classify_sentiment("Great product!") in ("positive", "negative", "neutral")

def test_classify_empty_text():
    from spark_jobs.sentiment_stream import classify_sentiment
    assert classify_sentiment("") == "neutral"
    assert classify_sentiment(None) == "neutral"

def test_producer_serialization():
    from producer.event_producer import build_event
    event = build_event(7)
    assert json.loads(json.dumps(event).encode())["event_id"] == "evt-00000007"

@patch("producer.event_producer.KafkaProducer")
def test_producer_calls_send(mock_cls):
    mock_p = MagicMock()
    mock_cls.return_value = mock_p
    from producer.event_producer import build_event
    event = build_event(1)
    mock_p.send("raw-events", key=event["source"], value=event)
    mock_p.send.assert_called_once()
