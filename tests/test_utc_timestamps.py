"""UTC timestamps preserve authentication expiry and optimistic state locks."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

from pyhon.attributes import HonAttribute
from pyhon.connection.auth import HonAuth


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


def test_auth_expiry_is_aware_utc():
    auth = HonAuth(Mock(), "fake@example.invalid", "fake", Mock())
    assert auth._expires.utcoffset() == timedelta(0)  # pylint: disable=protected-access
    assert auth.token_is_expired is False
