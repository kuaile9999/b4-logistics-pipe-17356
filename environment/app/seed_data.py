"""Deterministic synthetic fixtures for DispatchPipe (zero real carrier/customer data)."""
import hashlib
import json

GENESIS_HASH = "GENESIS"


def _hash_entry(prev_hash, batch_id, event_type, actor, payload_json, created_at_utc):
    raw = f"{prev_hash}|{batch_id}|{event_type}|{actor}|{payload_json}|{created_at_utc}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def seed_database(conn):
    hubs = [
        ("HUB-NORTH", "North Sort Center", "north", 1),
        ("HUB-SOUTH", "South Sort Center", "south", 1),
        ("HUB-EAST", "East Gateway Hub", "east", 1),
        ("HUB-WEST", "West Cold Hub", "west", 1),
    ]
    conn.executemany(
        "INSERT INTO hubs (hub_id, name, region, active) VALUES (?, ?, ?, ?)", hubs
    )

    # 20 synthetic raw scan events:
    #   11 unique valid on-time/within-tolerance scans
    #   3 duplicate event_ids (EVT-001, EVT-003, EVT-006)
    #   1 valid late scan OUTSIDE 60-min watermark tolerance (seq 14: 2026-06-04T10:00:00Z vs 2026-06-05T00:00:00Z)
    #   2 valid late scans WITHIN 60-min tolerance (seq 12: 2026-06-04T23:30:00Z, seq 13: 2026-06-04T18:15:00-05:00 == 23:15:00Z)
    #   3 invalid/poison rows (seq 15: negative delay, seq 16: unknown hub, seq 17: naive timestamp, WAIT let's count cleanly = 20!)
    raw_events = [
        (1, json.dumps({"event_id": "EVT-001", "parcel_id": "PCL-101", "hub_id": "HUB-NORTH", "event_type": "ARRIVED", "delay_minutes": 10, "weight_grams": 1200, "scanned_at_utc": "2026-06-05T08:10:00+08:00"})),
        (2, json.dumps({"event_id": "EVT-002", "parcel_id": "PCL-102", "hub_id": "HUB-NORTH", "event_type": "DELAYED", "delay_minutes": 45, "weight_grams": 2500, "scanned_at_utc": "2026-06-05T00:20:00Z"})),
        (3, json.dumps({"event_id": "EVT-003", "parcel_id": "PCL-103", "hub_id": "HUB-SOUTH", "event_type": "SORTED", "delay_minutes": 0, "weight_grams": 800, "scanned_at_utc": "2026-06-05T00:30:00Z"})),
        (4, json.dumps({"event_id": "EVT-001", "parcel_id": "PCL-101", "hub_id": "HUB-NORTH", "event_type": "ARRIVED", "delay_minutes": 10, "weight_grams": 1200, "scanned_at_utc": "2026-06-05T00:10:00Z"})),  # duplicate
        (5, json.dumps({"event_id": "EVT-004", "parcel_id": "PCL-104", "hub_id": "HUB-SOUTH", "event_type": "DELAYED", "delay_minutes": 30, "weight_grams": 1500, "scanned_at_utc": "2026-06-05T00:40:00Z"})),  # exact SLA=30 (not breach)
        (6, json.dumps({"event_id": "EVT-005", "parcel_id": "PCL-105", "hub_id": "HUB-EAST", "event_type": "DEPARTED", "delay_minutes": 15, "weight_grams": 950, "scanned_at_utc": "2026-06-05T00:50:00Z"})),
        (7, json.dumps({"event_id": "EVT-006", "parcel_id": "PCL-106", "hub_id": "HUB-EAST", "event_type": "DELAYED", "delay_minutes": 50, "weight_grams": 3000, "scanned_at_utc": "2026-06-05T01:00:00Z"})),
        (8, json.dumps({"event_id": "EVT-003", "parcel_id": "PCL-103", "hub_id": "HUB-SOUTH", "event_type": "SORTED", "delay_minutes": 0, "weight_grams": 800, "scanned_at_utc": "2026-06-05T00:30:00Z"})),  # duplicate
        (9, json.dumps({"event_id": "EVT-007", "parcel_id": "PCL-107", "hub_id": "HUB-WEST", "event_type": "DELIVERED", "delay_minutes": 0, "weight_grams": 1100, "scanned_at_utc": "2026-06-05T01:10:00Z"})),
        (10, json.dumps({"event_id": "EVT-008", "parcel_id": "PCL-108", "hub_id": "HUB-WEST", "event_type": "DELAYED", "delay_minutes": 35, "weight_grams": 2200, "scanned_at_utc": "2026-06-05T01:20:00Z"})),
        (11, json.dumps({"event_id": "EVT-009", "parcel_id": "PCL-109", "hub_id": "HUB-NORTH", "event_type": "DELIVERED", "delay_minutes": 5, "weight_grams": 700, "scanned_at_utc": "2026-06-05T01:30:00Z"})),
        (12, json.dumps({"event_id": "EVT-010", "parcel_id": "PCL-110", "hub_id": "HUB-SOUTH", "event_type": "ARRIVED", "delay_minutes": 20, "weight_grams": 1300, "scanned_at_utc": "2026-06-04T23:30:00Z"})),  # late within 60m tolerance
        (13, json.dumps({"event_id": "EVT-011", "parcel_id": "PCL-111", "hub_id": "HUB-EAST", "event_type": "SORTED", "delay_minutes": 10, "weight_grams": 600, "scanned_at_utc": "2026-06-04T18:15:00-05:00"})),  # == 23:15:00Z within 60m tolerance
        (14, json.dumps({"event_id": "EVT-012", "parcel_id": "PCL-112", "hub_id": "HUB-WEST", "event_type": "ARRIVED", "delay_minutes": 5, "weight_grams": 500, "scanned_at_utc": "2026-06-04T10:00:00Z"})),  # late OUTSIDE tolerance
        (15, json.dumps({"event_id": "EVT-013", "parcel_id": "PCL-113", "hub_id": "HUB-NORTH", "event_type": "DELAYED", "delay_minutes": -12, "weight_grams": 900, "scanned_at_utc": "2026-06-05T01:40:00Z"})),  # invalid negative delay
        (16, json.dumps({"event_id": "EVT-014", "parcel_id": "PCL-114", "hub_id": "HUB-GHOST", "event_type": "ARRIVED", "delay_minutes": 0, "weight_grams": 900, "scanned_at_utc": "2026-06-05T01:45:00Z"})),  # unknown hub
        (17, json.dumps({"event_id": "EVT-015", "parcel_id": "PCL-115", "hub_id": "HUB-EAST", "event_type": "ARRIVED", "delay_minutes": 0, "weight_grams": 900, "scanned_at_utc": "2026-06-05T01:50:00"})),  # naive timestamp
        (18, "{not valid json"),  # malformed json
        (19, json.dumps({"event_id": "EVT-006", "parcel_id": "PCL-106", "hub_id": "HUB-EAST", "event_type": "DELAYED", "delay_minutes": 50, "weight_grams": 3000, "scanned_at_utc": "2026-06-05T01:00:00Z"})),  # duplicate
        (20, json.dumps({"event_id": "EVT-016", "parcel_id": "PCL-116", "hub_id": "HUB-WEST", "event_type": "SORTED", "delay_minutes": 25, "weight_grams": 1400, "scanned_at_utc": "2026-06-05T02:00:00Z"})),
    ]
    conn.executemany(
        "INSERT INTO raw_scan_events (raw_seq, payload_json, ingested_at_utc) VALUES (?, ?, ?)",
        [(seq, pl, "2026-06-05T02:05:00Z") for seq, pl in raw_events],
    )

    conn.execute(
        "INSERT INTO pipeline_checkpoints (pipeline_name, last_seq, watermark_utc, updated_at_utc) VALUES (?, ?, ?, ?)",
        ("parcel_scan_etl", 0, "2026-06-05T00:00:00Z", "2026-06-05T00:00:00Z"),
    )

    conn.executemany(
        "INSERT INTO hub_reports (hub_id, parcel_count, total_delay_minutes, delayed_count, sla_breach_count, last_updated_utc) VALUES (?, 0, 0, 0, 0, '2026-06-05T00:00:00Z')",
        [(h[0],) for h in hubs],
    )

    p0 = json.dumps({"pipeline": "parcel_scan_etl", "raw_events": 20}, sort_keys=True, separators=(",", ":"))
    h0 = _hash_entry(GENESIS_HASH, "SEED-0", "pipeline_seeded", "system", p0, "2026-06-05T00:00:00Z")
    conn.execute(
        "INSERT INTO etl_lineage (batch_id, event_type, actor, payload_json, prev_hash, entry_hash, created_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ("SEED-0", "pipeline_seeded", "system", p0, GENESIS_HASH, h0, "2026-06-05T00:00:00Z"),
    )
    conn.commit()
