"""Reference strict schema validator for parcel scan events."""
from .db import is_strict_int, normalize_utc

VALID_EVENT_TYPES = {"ARRIVED", "SORTED", "DEPARTED", "DELIVERED", "DELAYED"}


class SchemaValidationError(ValueError):
    def __init__(self, message, reason_code="SCHEMA_INVALID"):
        super().__init__(message)
        self.reason_code = reason_code


def _non_empty_str(val):
    return isinstance(val, str) and bool(val.strip())


def validate_scan_event(raw_event, known_hubs=None):
    if not isinstance(raw_event, dict):
        raise SchemaValidationError("event must be a JSON object", reason_code="NOT_AN_OBJECT")
    for field in ("event_id", "parcel_id", "hub_id"):
        if not _non_empty_str(raw_event.get(field)):
            raise SchemaValidationError(f"missing or empty field: {field}", reason_code="MISSING_FIELD")
    hub_id = raw_event["hub_id"].strip()
    if known_hubs is not None and hub_id not in known_hubs:
        raise SchemaValidationError(f"unknown hub_id: {hub_id}", reason_code="UNKNOWN_HUB")
    event_type = raw_event.get("event_type")
    if event_type not in VALID_EVENT_TYPES:
        raise SchemaValidationError(f"invalid event_type: {event_type}", reason_code="INVALID_EVENT_TYPE")
    delay = raw_event.get("delay_minutes")
    if not is_strict_int(delay) or delay < 0:
        raise SchemaValidationError(f"invalid delay_minutes: {delay}", reason_code="INVALID_DELAY")
    weight = raw_event.get("weight_grams")
    if not is_strict_int(weight) or weight <= 0:
        raise SchemaValidationError(f"invalid weight_grams: {weight}", reason_code="INVALID_WEIGHT")
    try:
        ts_norm = normalize_utc(raw_event.get("scanned_at_utc"))
    except ValueError as exc:
        raise SchemaValidationError(str(exc), reason_code="INVALID_TIMESTAMP") from exc
    return {
        "event_id": raw_event["event_id"].strip(),
        "parcel_id": raw_event["parcel_id"].strip(),
        "hub_id": hub_id,
        "event_type": event_type,
        "delay_minutes": delay,
        "weight_grams": weight,
        "scanned_at_utc": ts_norm,
    }
