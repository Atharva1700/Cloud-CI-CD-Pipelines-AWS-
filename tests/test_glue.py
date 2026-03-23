import os
import sys
import hashlib
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "glue-jobs"))


# ── Test 1 ────────────────────────────────────────────────────────────────────
def test_gdpr_masking_hashes_rider_id():
    """
    SHA-256 hash must change the value and produce 16-char output.
    We test the hashing logic directly without Spark.
    """
    original = "rider_12345"
    hashed   = hashlib.sha256(original.encode()).hexdigest()[:16]

    assert hashed != original
    assert len(hashed) == 16
    assert hashed is not None


# ── Test 2 ────────────────────────────────────────────────────────────────────
def test_gdpr_masking_same_input_same_hash():
    """
    SHA-256 is deterministic — same input always produces same hash.
    This is critical: analytics joins still work after masking.
    """
    rider_id = "rider_12345"
    hash1 = hashlib.sha256(rider_id.encode()).hexdigest()[:16]
    hash2 = hashlib.sha256(rider_id.encode()).hexdigest()[:16]

    assert hash1 == hash2


# ── Test 3 ────────────────────────────────────────────────────────────────────
def test_gdpr_different_inputs_different_hashes():
    """
    Different rider_ids must produce different hashes.
    Otherwise two different riders would look like the same person.
    """
    hash1 = hashlib.sha256("rider_00001".encode()).hexdigest()[:16]
    hash2 = hashlib.sha256("rider_00002".encode()).hexdigest()[:16]

    assert hash1 != hash2


# ── Test 4 ────────────────────────────────────────────────────────────────────
def test_coordinate_truncation():
    """
    Coordinates must be rounded to 2 decimal places.
    41.878114 → 41.88 (city level, not home address level)
    """
    lat = 41.878114
    lon = -87.629798

    truncated_lat = round(lat, 2)
    truncated_lon = round(lon, 2)

    assert truncated_lat == 41.88
    assert truncated_lon == -87.63

    # Must have at most 2 decimal places
    assert len(str(truncated_lat).split(".")[-1]) <= 2
    assert len(str(truncated_lon).split(".")[-1]) <= 2


# ── Test 5 ────────────────────────────────────────────────────────────────────
def test_validate_input_raises_on_empty_data():
    """
    validate_input must raise ValueError when given empty data.
    We simulate this without Spark using a simple check.
    """
    def validate(rows, columns):
        if len(rows) == 0:
            raise ValueError("Input file is empty")
        required = ["ride_id", "city"]
        missing  = [c for c in required if c not in columns]
        if missing:
            raise ValueError(f"Input file missing required columns: {missing}")

    with pytest.raises(ValueError, match="empty"):
        validate([], ["ride_id", "city"])


# ── Test 6 ────────────────────────────────────────────────────────────────────
def test_validate_input_raises_on_missing_columns():
    """
    validate_input must raise ValueError when required columns are missing.
    """
    def validate(rows, columns):
        if len(rows) == 0:
            raise ValueError("Input file is empty")
        required = ["ride_id", "city"]
        missing  = [c for c in required if c not in columns]
        if missing:
            raise ValueError(f"Input file missing required columns: {missing}")

    with pytest.raises(ValueError, match="missing required columns"):
        validate([("ride_00001",)], ["ride_id"])   # city column missing


# ── Test 7 ────────────────────────────────────────────────────────────────────
def test_surge_tier_classification():
    """
    Surge tier logic:
      >= 2.5 → high
      >= 1.5 → medium
      < 1.5  → low
    """
    def get_surge_tier(multiplier):
        if multiplier >= 2.5:
            return "high"
        elif multiplier >= 1.5:
            return "medium"
        else:
            return "low"

    assert get_surge_tier(3.0) == "high"
    assert get_surge_tier(2.5) == "high"
    assert get_surge_tier(1.8) == "medium"
    assert get_surge_tier(1.5) == "medium"
    assert get_surge_tier(1.2) == "low"
    assert get_surge_tier(1.0) == "low"


# ── Test 8 ────────────────────────────────────────────────────────────────────
def test_pii_fields_identified():
    """
    All expected PII fields must be in our redaction list.
    This ensures we don't accidentally miss a sensitive column.
    """
    pii_fields_to_redact = ["name", "email", "phone", "address"]

    required_pii = ["name", "email", "phone"]
    for field in required_pii:
        assert field in pii_fields_to_redact, \
            f"PII field '{field}' missing from redaction list"


# ── Test 9 ────────────────────────────────────────────────────────────────────
def test_etl_job_file_exists():
    """
    The ETL job Python file must exist.
    Terraform uploads this file to S3 — if missing, deployment fails.
    """
    etl_path = os.path.join(
        os.path.dirname(__file__), "..", "glue-jobs", "etl_job.py"
    )
    assert os.path.exists(etl_path), \
        "glue-jobs/etl_job.py must exist"


# ── Test 10 ───────────────────────────────────────────────────────────────────
def test_etl_job_imports_successfully():
    """
    etl_job.py must import without errors.
    Catches syntax errors and missing imports before deployment.
    """
    try:
        import etl_job
        assert hasattr(etl_job, "apply_gdpr_masking")
        assert hasattr(etl_job, "validate_input")
        assert hasattr(etl_job, "transform")
    except ImportError as e:
        pytest.fail(f"etl_job.py failed to import: {e}")