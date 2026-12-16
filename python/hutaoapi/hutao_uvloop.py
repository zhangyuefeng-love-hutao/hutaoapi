"""Backwards-compatible alias for `hutaoapi.hutaoloop`."""

from hutaoapi.hutaoloop import new_event_loop, run

__all__ = ["new_event_loop", "run"]
