"""The generator's events must match the schema the Spark job reads."""

import ast
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

from click_generator import LOCALES, PAGES, make_event  # noqa: E402


def spark_schema_fields():
    """Read the StructField names without importing pyspark."""
    tree = ast.parse((ROOT / "streaming" / "clickstream_analytics.py").read_text())
    return [
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "StructField"
    ]


def test_event_fields_match_the_spark_schema():
    assert sorted(make_event(0.0)) == sorted(spark_schema_fields())


def test_event_survives_json_and_keeps_its_time():
    event = json.loads(json.dumps(make_event(1_700_000_000.5)))
    parsed = datetime.fromisoformat(event["ts"])
    assert parsed == datetime.fromtimestamp(1_700_000_000.5, tz=timezone.utc)
    assert event["page"] in PAGES
    assert event["locale"] in LOCALES


def test_event_ids_are_unique():
    assert len({make_event(0.0)["event_id"] for _ in range(500)}) == 500
