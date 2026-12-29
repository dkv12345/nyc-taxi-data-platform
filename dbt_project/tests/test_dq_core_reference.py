import hashlib
import re
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import yaml


SCOPE_START = datetime(2025, 3, 1)
SCOPE_END = datetime(2025, 6, 1)
SPECIAL_ZONES = {264, 265}
MILES_TO_KM = 1.609344


def classify_core(
    *,
    pickup,
    dropoff,
    source_month,
    distance_miles,
    pu_location_id,
    do_location_id,
    pu_matched=True,
    do_matched=True,
    duplicate_candidate=False,
):
    pickup_null = pickup is None
    scope_out = (
        pickup is not None
        and (pickup < SCOPE_START or pickup >= SCOPE_END)
    )
    evaluate = pickup_null or not scope_out
    source_month_mismatch = (
        pickup is not None
        and (source_month is None or pickup.strftime("%Y-%m") != source_month)
    )
    time_invalid = dropoff is None or (
        pickup is not None and dropoff is not None and dropoff <= pickup
    )
    distance_invalid = distance_miles is None or distance_miles <= 0
    location_null = pu_location_id is None or do_location_id is None
    location_unmatched = (
        pu_location_id is not None
        and pu_location_id not in SPECIAL_ZONES
        and not pu_matched
    ) or (
        do_location_id is not None
        and do_location_id not in SPECIAL_ZONES
        and not do_matched
    )

    rules = []
    reasons = []
    flag_rules = []
    flag_reasons = []
    if pickup_null or scope_out:
        rules.append("DQ-SCP-01")
    if evaluate and not pickup_null and source_month_mismatch:
        rules.append("DQ-SCP-02")
    if evaluate and time_invalid:
        rules.append("DQ-TIME-01")
    if evaluate and distance_invalid:
        rules.append("DQ-DIST-01")
    if evaluate and (location_null or location_unmatched):
        rules.append("DQ-LOC-01")
    if evaluate and duplicate_candidate:
        flag_rules.append("DQ-DUP-01")

    if pickup_null:
        reasons.append("PICKUP_NULL")
    if scope_out:
        reasons.append("SCOPE_OUT")
    if evaluate and not pickup_null and source_month_mismatch:
        reasons.append("SOURCE_MONTH_MISMATCH")
    if evaluate and dropoff is None:
        reasons.append("DROPOFF_NULL")
    if (
        evaluate
        and pickup is not None
        and dropoff is not None
        and dropoff <= pickup
    ):
        reasons.append("DUR_LE_0")
    if evaluate and distance_miles is None:
        reasons.append("DIST_NULL")
    if evaluate and distance_miles is not None and distance_miles <= 0:
        reasons.append("DIST_LE_0")
    if evaluate and location_null:
        reasons.append("LOC_NULL")
    if evaluate and location_unmatched:
        reasons.append("LOC_UNMATCHED")
    if evaluate and duplicate_candidate:
        flag_reasons.append("SUSPECTED_DUP")

    status = (
        "SCOPE_EXCLUDED"
        if scope_out
        else "QUARANTINE"
        if rules
        else "CORE_CLEAN"
    )
    return {
        "rules": rules,
        "reasons": reasons,
        "flag_rules": flag_rules,
        "flag_reasons": flag_reasons,
        "primary": reasons[0] if reasons else None,
        "status": status,
    }


def financial_eligibility(
    *,
    common_clean,
    payment_type,
    fare,
    total,
    tip,
    extra=0,
    components=None,
):
    fare_eligible = (
        common_clean
        and payment_type in (0, 1, 2)
        and fare is not None
        and fare >= 0
    )
    revenue_eligible = (
        fare_eligible and total is not None and total >= 0
    )
    tip_eligible = revenue_eligible and tip is not None and tip >= 0
    card_tip = tip_eligible and payment_type == 1
    card_tip_rate = card_tip and extra is not None and (fare + extra) > 0
    reconciled = (
        components is not None
        and total is not None
        and len(components) == 9
        and all(value is not None for value in components)
        and abs(sum(components) - total) <= 0.01
    )
    return {
        "fare": fare_eligible,
        "revenue": revenue_eligible,
        "tip": tip_eligible,
        "card_tip": card_tip,
        "card_tip_rate": card_tip_rate,
        "reconciled": reconciled,
    }


def performance_flags(*, common_clean, distance_miles, duration_min):
    distance_km = (
        None if distance_miles is None else distance_miles * MILES_TO_KM
    )
    speed_kmh = (
        None
        if distance_km is None or duration_min is None or duration_min <= 0
        else distance_km * 60 / duration_min
    )
    distance_outlier = distance_km is not None and distance_km > 160
    duration_outlier = duration_min is not None and duration_min > 1440
    speed_outlier = speed_kmh is not None and speed_kmh > 160
    return {
        "distance": distance_outlier,
        "duration": duration_outlier,
        "speed": speed_outlier,
        "eligible": (
            common_clean
            and not distance_outlier
            and not duration_outlier
            and not speed_outlier
        ),
    }


def publish_gate_status(*, in_scope_rows, quarantine_rows):
    if in_scope_rows <= 0:
        return "INVALID_INPUT"
    quarantine_rate = 100 * quarantine_rows / in_scope_rows
    if quarantine_rate >= 10:
        return "BLOCK"
    if quarantine_rate > 5:
        return "WARNING"
    return "PASS"


def candidate_trip_id(
    *,
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    pu_location_id,
    do_location_id,
    total_amount,
):
    def format_timestamp(value):
        return "" if value is None else value.strftime("%Y-%m-%d %H:%M:%S")

    def format_amount(value):
        if value is None:
            return ""
        return str(
            Decimal(str(value)).quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP,
            )
        )

    key = "|".join(
        (
            "" if vendor_id is None else str(vendor_id),
            format_timestamp(pickup_datetime),
            format_timestamp(dropoff_datetime),
            "" if pu_location_id is None else str(pu_location_id),
            "" if do_location_id is None else str(do_location_id),
            format_amount(total_amount),
        )
    )
    return hashlib.sha256(key.encode("utf-8")).hexdigest().upper()


def valid_row(**overrides):
    row = {
        "pickup": datetime(2025, 3, 15, 12),
        "dropoff": datetime(2025, 3, 15, 12, 30),
        "source_month": "2025-03",
        "distance_miles": 5.0,
        "pu_location_id": 1,
        "do_location_id": 2,
    }
    row.update(overrides)
    return classify_core(**row)


def test_scope_is_start_inclusive_and_end_exclusive():
    assert valid_row(pickup=SCOPE_START)["status"] == "CORE_CLEAN"

    result = valid_row(
        pickup=SCOPE_END,
        dropoff=None,
        distance_miles=0,
        pu_location_id=None,
    )
    assert result == {
        "rules": ["DQ-SCP-01"],
        "reasons": ["SCOPE_OUT"],
        "flag_rules": [],
        "flag_reasons": [],
        "primary": "SCOPE_OUT",
        "status": "SCOPE_EXCLUDED",
    }


def test_pickup_null_is_quarantined_and_has_highest_priority():
    result = valid_row(
        pickup=None,
        dropoff=None,
        distance_miles=None,
        pu_location_id=None,
        do_location_id=999,
        do_matched=False,
    )
    assert result["rules"] == [
        "DQ-SCP-01",
        "DQ-TIME-01",
        "DQ-DIST-01",
        "DQ-LOC-01",
    ]
    assert result["primary"] == "PICKUP_NULL"
    assert result["status"] == "QUARANTINE"


def test_source_month_mismatch_precedes_time_distance_and_location():
    result = valid_row(
        source_month="2025-02",
        dropoff=datetime(2025, 3, 15, 11),
        distance_miles=0,
        pu_location_id=999,
        pu_matched=False,
    )
    assert result["rules"] == [
        "DQ-SCP-02",
        "DQ-TIME-01",
        "DQ-DIST-01",
        "DQ-LOC-01",
    ]
    assert result["primary"] == "SOURCE_MONTH_MISMATCH"


def test_special_zone_ids_are_valid_without_lookup_matches():
    result = valid_row(
        pu_location_id=264,
        do_location_id=265,
        pu_matched=False,
        do_matched=False,
    )
    assert result["status"] == "CORE_CLEAN"
    assert result["rules"] == []


def test_duplicate_candidate_is_kept_and_flagged_not_quarantined():
    result = valid_row(duplicate_candidate=True)

    assert result == {
        "rules": [],
        "reasons": [],
        "flag_rules": ["DQ-DUP-01"],
        "flag_reasons": ["SUSPECTED_DUP"],
        "primary": None,
        "status": "CORE_CLEAN",
    }


def test_financial_ineligibility_does_not_change_core_classification():
    core = valid_row()
    eligibility = financial_eligibility(
        common_clean=core["status"] == "CORE_CLEAN",
        payment_type=1,
        fare=-1,
        total=12,
        tip=2,
    )
    assert core["status"] == "CORE_CLEAN"
    assert eligibility == {
        "fare": False,
        "revenue": False,
        "tip": False,
        "card_tip": False,
        "card_tip_rate": False,
        "reconciled": False,
    }

    reconciled_case = financial_eligibility(
        common_clean=True,
        payment_type=1,
        fare=10.0,
        extra=1.0,
        tip=2.0,
        total=15.8,
        components=[10.0, 1.0, 0.5, 2.0, 0.0, 0.3, 2.0, 0.0, 0.0],
    )
    assert reconciled_case["card_tip_rate"] is True
    assert reconciled_case["reconciled"] is True


def test_performance_thresholds_are_strict_and_do_not_change_core_status():
    at_threshold = performance_flags(
        common_clean=True,
        distance_miles=160 / MILES_TO_KM,
        duration_min=1440,
    )
    assert not at_threshold["distance"]
    assert not at_threshold["duration"]
    assert not at_threshold["speed"]
    assert at_threshold["eligible"]

    at_speed_threshold = performance_flags(
        common_clean=True,
        distance_miles=160 / MILES_TO_KM,
        duration_min=60,
    )
    assert not at_speed_threshold["speed"]

    over_threshold = performance_flags(
        common_clean=True,
        distance_miles=100,
        duration_min=1440.1,
    )
    assert over_threshold["distance"]
    assert over_threshold["duration"]
    assert not over_threshold["speed"]
    assert not over_threshold["eligible"]

    over_speed_threshold = performance_flags(
        common_clean=True,
        distance_miles=100,
        duration_min=60,
    )
    assert over_speed_threshold["speed"]


def test_candidate_trip_id_normalizes_timestamp_precision_and_amount_scale():
    common = {
        "vendor_id": 1,
        "pickup_datetime": datetime(2025, 3, 15, 12, 0, 0),
        "dropoff_datetime": datetime(2025, 3, 15, 12, 30, 0),
        "pu_location_id": 132,
        "do_location_id": 265,
    }

    baseline = candidate_trip_id(total_amount=18.0, **common)
    with_precision_noise = candidate_trip_id(
        total_amount=Decimal("18.00"),
        pickup_datetime=datetime(2025, 3, 15, 12, 0, 0, 900000),
        **{key: value for key, value in common.items() if key != "pickup_datetime"},
    )

    assert baseline == with_precision_noise
    assert len(baseline) == 64


def test_candidate_trip_id_uses_empty_nulls_and_all_six_fields():
    row = {
        "vendor_id": None,
        "pickup_datetime": None,
        "dropoff_datetime": datetime(2025, 3, 15, 12, 30),
        "pu_location_id": 132,
        "do_location_id": 265,
        "total_amount": None,
    }
    baseline = candidate_trip_id(**row)
    assert baseline == candidate_trip_id(**row)

    changed = dict(row, do_location_id=264)
    assert baseline != candidate_trip_id(**changed)


def test_each_candidate_key_field_changes_trip_id():
    row = {
        "vendor_id": 1,
        "pickup_datetime": datetime(2025, 3, 15, 12, 0),
        "dropoff_datetime": datetime(2025, 3, 15, 12, 30),
        "pu_location_id": 132,
        "do_location_id": 265,
        "total_amount": Decimal("18.00"),
    }
    baseline = candidate_trip_id(**row)
    alternatives = (
        {"vendor_id": 2},
        {"pickup_datetime": datetime(2025, 3, 15, 12, 1)},
        {"dropoff_datetime": datetime(2025, 3, 15, 12, 31)},
        {"pu_location_id": 133},
        {"do_location_id": 264},
        {"total_amount": Decimal("19.00")},
    )

    for changed_field in alternatives:
        assert baseline != candidate_trip_id(**dict(row, **changed_field))


def test_core_dq_catalog_ids_and_priority_match_dq_model():
    project_root = Path(__file__).resolve().parents[2]
    catalog = yaml.safe_load(
        (project_root / "configs" / "core_dq_rules.yaml").read_text(
            encoding="utf-8"
        )
    )
    sql = (
        project_root
        / "dbt_project"
        / "models"
        / "staging"
        / "int_trips_dq.sql"
    ).read_text(encoding="utf-8")
    project = yaml.safe_load(
        (
            project_root
            / "dbt_project"
            / "dbt_project.yml"
        ).read_text(encoding="utf-8")
    )

    rules = catalog["rules"]
    normalized_sql = " ".join(sql.split())
    assert [rule["priority"] for rule in rules] == sorted(
        rule["priority"] for rule in rules
    )
    assert all(rule["rule_id"] in sql for rule in rules)
    assert catalog["duplicate_signature"]["hash"] == "SHA-256"
    assert catalog["publish_gate"]["denominator"] == "raw_batch_count"
    assert catalog["reason_code_crosswalk"]["PICKUP_NULL"] == "PU_NULL"
    assert catalog["reason_code_crosswalk"]["DST_SPRING_FORWARD"] == "DST_WINDOW"
    assert "dq_brd_reason_codes" in sql
    assert project["vars"]["dq_rule_version"] == catalog["rule_set"]
    assert (
        project["vars"]["dq_global_scope_start"]
        == catalog["scope"]["start_inclusive"]
    )
    assert (
        project["vars"]["dq_global_scope_end"]
        == catalog["scope"]["end_exclusive"]
    )
    assert "trip_distance_km > 160" in normalized_sql
    assert "trip_duration_min > 1440" in normalized_sql
    assert "trip_speed_kmh > 160" in normalized_sql


def test_domain_catalogs_match_silver_dq_outputs():
    project_root = Path(__file__).resolve().parents[2]
    configs = project_root / "configs" / "domain_rules"
    sql = (
        project_root
        / "dbt_project"
        / "models"
        / "staging"
        / "int_trips_dq.sql"
    ).read_text(encoding="utf-8")

    finance = yaml.safe_load(
        (configs / "finance.yaml").read_text(encoding="utf-8")
    )
    mobility = yaml.safe_load(
        (configs / "mobility.yaml").read_text(encoding="utf-8")
    )
    performance = yaml.safe_load(
        (configs / "performance.yaml").read_text(encoding="utf-8")
    )

    sql_identifiers = set(
        re.findall(r"\bis_[a-z_]+\b|\bhas_negative_amount\b", sql)
    )
    configured_identifiers = {
        flag["name"]
        for flag in finance["eligibility_flags"]
    } | {
        flag["name"]
        for flag in mobility["silver_flags"]
    } | {
        flag["name"]
        for flag in performance["flags"]
    }

    assert configured_identifiers <= sql_identifiers
    assert performance["implementation"]["rule_version"] == "TR009_PERFORMANCE_V1.1"
    assert mobility["location_reference"]["null_or_unmatched"]["rule_id"] == "DQ-LOC-01"


def evaluate_publish_gate(
    *,
    raw_batch_count: int,
    in_scope_raw_count: int,
    quarantine_unique_count: int,
    core_null_fk_bad_rows: int,
    batch_mode: str,
    source_month: str,
) -> str:
    if raw_batch_count == 0 or in_scope_raw_count == 0:
        return "INVALID_INPUT"
    core_null_fk_rate = 100.0 * core_null_fk_bad_rows / raw_batch_count
    quarantine_rate = 100.0 * quarantine_unique_count / raw_batch_count
    if core_null_fk_rate > 1.0:
        return "BLOCK"
    if batch_mode == "daily" and source_month == "2025-05":
        if quarantine_rate > 15.0:
            return "BLOCK"
    elif quarantine_rate > 10.0:
        return "BLOCK"
    if quarantine_rate > 7.0:
        return "WARNING"
    return "PASS"


def test_publish_gate_boundaries_and_mode_thresholds():
    # Exact 7% is PASS
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=70,
        core_null_fk_bad_rows=10,  # exact 1.0% is not > 1%
        batch_mode="monthly",
        source_month="2025-03",
    ) == "PASS"

    # >7% and exact 10% monthly is WARNING (not BLOCK)
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=100,
        core_null_fk_bad_rows=10,
        batch_mode="monthly",
        source_month="2025-03",
    ) == "WARNING"

    # >10% monthly is BLOCK
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=101,
        core_null_fk_bad_rows=0,
        batch_mode="monthly",
        source_month="2025-03",
    ) == "BLOCK"

    # Exact 15% daily May is WARNING (not BLOCK), >15% is BLOCK
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=150,
        core_null_fk_bad_rows=0,
        batch_mode="daily",
        source_month="2025-05",
    ) == "WARNING"
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=151,
        core_null_fk_bad_rows=0,
        batch_mode="daily",
        source_month="2025-05",
    ) == "BLOCK"

    # Core NULL/FK > 1% is BLOCK even when quarantine rate <= 7%
    assert evaluate_publish_gate(
        raw_batch_count=1000,
        in_scope_raw_count=1000,
        quarantine_unique_count=11,
        core_null_fk_bad_rows=11,
        batch_mode="daily",
        source_month="2025-05",
    ) == "BLOCK"


def test_int_publish_gate_sql_uses_raw_batch_count_and_new_thresholds():
    project_root = Path(__file__).resolve().parents[2]
    gate_sql = (
        project_root
        / "dbt_project"
        / "models"
        / "staging"
        / "int_publish_gate.sql"
    ).read_text(encoding="utf-8")
    normalized = " ".join(gate_sql.split())
    assert "raw_batch_count" in normalized
    assert "disposition_quarantine_count" in normalized
    assert "core_null_fk_rate_pct > 1" in normalized
    assert "quarantine_rate_pct > 15" in normalized
    assert "quarantine_rate_pct > 10" in normalized
    assert "quarantine_rate_pct > 7" in normalized
