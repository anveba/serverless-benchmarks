# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Minimal SeBS function fixture for plain JSON-POST fallback tests."""


def handler(event):
    """Echo `event["value"]`."""
    return {"echo": event.get("value")}
