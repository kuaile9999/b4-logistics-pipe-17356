"""Baseline stub for strict schema validation."""
VALID_EVENT_TYPES = {"ARRIVED", "SORTED", "DEPARTED", "DELIVERED", "DELAYED"}


class SchemaValidationError(ValueError):
    def __init__(self, message, reason_code="SCHEMA_INVALID"):
        super().__init__(message)
        self.reason_code = reason_code


def validate_scan_event(raw_event, known_hubs=None):
    raise NotImplementedError("validate_scan_event not implemented in baseline")
