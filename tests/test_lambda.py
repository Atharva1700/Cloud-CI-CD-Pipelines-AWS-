import os
import sys
import json
import pytest
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda"))


def make_s3_event(bucket="ride-raw-data", key="rides_test.csv"):
    return {
        "Records": [{
            "s3": {
                "bucket": {"name": bucket},
                "object": {"key": key}
            }
        }]
    }


# ── Test 1 ────────────────────────────────────────────────────────────────────
def test_parse_s3_event_extracts_bucket_and_key():
    from trigger import parse_s3_event

    event  = make_s3_event("ride-raw-data", "rides_march.csv")
    bucket, key = parse_s3_event(event)

    assert bucket == "ride-raw-data"
    assert key    == "rides_march.csv"


# ── Test 2 ────────────────────────────────────────────────────────────────────
def test_parse_s3_event_decodes_url_encoding():
    from trigger import parse_s3_event

    event = make_s3_event(key="rides+march+2026.csv")
    _, key = parse_s3_event(event)

    assert key == "rides march 2026.csv"
    assert "+" not in key


# ── Test 3 ────────────────────────────────────────────────────────────────────
@patch("trigger.get_glue_client")
def test_lambda_skips_non_csv_files(mock_glue_client):
    from trigger import lambda_handler

    event    = make_s3_event(key="readme.pdf")
    response = lambda_handler(event, context={})

    assert response["statusCode"] == 200
    assert "Skipped" in response["body"]
    mock_glue_client.return_value.start_job_run.assert_not_called()


# ── Test 4 ────────────────────────────────────────────────────────────────────
@patch("trigger.get_glue_client")
def test_lambda_triggers_glue_for_csv(mock_glue_client):
    from trigger import lambda_handler

    mock_glue = MagicMock()
    mock_glue.start_job_run.return_value = {"JobRunId": "jr_test_123"}
    mock_glue_client.return_value = mock_glue

    event    = make_s3_event(key="rides_march.csv")
    response = lambda_handler(event, context={})

    assert response["statusCode"] == 200
    mock_glue.start_job_run.assert_called_once()

    body = json.loads(response["body"])
    assert body["job_run_id"] == "jr_test_123"
    assert "rides_march.csv" in body["input_file"]


# ── Test 5 ────────────────────────────────────────────────────────────────────
def test_parse_s3_event_raises_on_invalid_event():
    from trigger import parse_s3_event

    bad_event = {"Records": []}

    with pytest.raises((KeyError, IndexError)):
        parse_s3_event(bad_event)


# ── Test 6 ────────────────────────────────────────────────────────────────────
def test_trigger_file_exists():
    lambda_path = os.path.join(
        os.path.dirname(__file__), "..", "lambda", "trigger.py"
    )
    assert os.path.exists(lambda_path), \
        "lambda/trigger.py must exist"


# ── Test 7 ────────────────────────────────────────────────────────────────────
def test_trigger_imports_successfully():
    try:
        import trigger
        assert hasattr(trigger, "lambda_handler")
        assert hasattr(trigger, "parse_s3_event")
    except ImportError as e:
        pytest.fail(f"trigger.py failed to import: {e}")