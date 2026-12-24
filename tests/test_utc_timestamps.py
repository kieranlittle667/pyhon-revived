"""UTC timestamps preserve optimistic state locks."""

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from pyhon.attributes import HonAttribute


def test_attribute_lock_uses_aware_utc_and_expires():
    with patch("pyhon.attributes.datetime") as clock:
        clock.now.return_value = datetime(2026, 12, 4, tzinfo=UTC)
        value = HonAttribute("0")
        value.update("1", shield=True)
        value.update("0")
        assert value.value == 1
        clock.now.return_value += timedelta(minutes=1)
        value.update("0")
        assert value.value == 0
