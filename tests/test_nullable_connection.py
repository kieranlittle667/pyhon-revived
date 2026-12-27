"""Cloud connection metadata must not break REST or later MQTT updates."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from pyhon.appliance import HonAppliance
from pyhon.connection.mqtt import MQTTClient


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata", [None, [], "", 7])
@pytest.mark.parametrize("connected", [True, False])
async def test_rest_missing_connection_metadata_preserves_connection(
    metadata, connected
):
    api = SimpleNamespace(
        load_attributes=AsyncMock(
            return_value={
                "lastConnEvent": metadata,
                "shadow": {"parameters": {"machMode": {"parNewVal": "7"}}},
            }
        )
    )
    device = await HonAppliance(api, {"applianceTypeName": "WM"}).create()
    device.connection = connected
    await device.update(force=True)
    assert device.connection is connected
    assert device.attributes["lastConnEvent"]["category"] == (
        "CONNECTED" if connected else "DISCONNECTED"
    )
    assert device.get("machMode") == 7
    assert device.get("active") is False


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata", [None, [], "", 7])
@pytest.mark.parametrize("connected", [True, False])
async def test_connection_event_repairs_malformed_snapshot(metadata, connected):
    device = HonAppliance(None, {})
    device.attributes["lastConnEvent"] = metadata
    device.connection = connected
    assert device.connection is connected
    assert device.attributes["lastConnEvent"]["category"] == (
        "CONNECTED" if connected else "DISCONNECTED"
    )


@pytest.mark.asyncio
async def test_rest_null_then_completion_push_keeps_laundry_updates_working():
    api = SimpleNamespace(
        load_attributes=AsyncMock(
            return_value={
                "lastConnEvent": None,
                "shadow": {"parameters": {"machMode": {"parNewVal": "2"}}},
            }
        )
    )
    device = await HonAppliance(
        api,
        {
            "applianceTypeName": "WM",
            "topics": {"subscribe": ["test/appliancestatus"]},
        },
    ).create()
    device.connection = True
    await device.update(force=True)
    assert device.get("active") is True
    hon = SimpleNamespace(
        api=Mock(), appliances=[device], notify=Mock(), cycle_finished=Mock()
    )
    mqtt = MQTTClient(hon, "test")
    mqtt._handle_message(  # pylint: disable=protected-access
        "test/appliancestatus",
        {
            "parameters": [{"parName": "machMode", "parNewVal": "7"}],
        },
    )
    assert device.get("machMode") == 7
    assert device.get("active") is False
    assert device.connection is True
    hon.notify.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("connected", [True, False])
async def test_valid_rest_connection_event_keeps_additional_metadata(connected):
    category = "CONNECTED" if connected else "DISCONNECTED"
    api = SimpleNamespace(
        load_attributes=AsyncMock(
            return_value={
                "lastConnEvent": {"category": category, "timestamp": "test-event"},
            }
        )
    )
    device = HonAppliance(api, {})
    device.connection = not connected
    await device.update(force=True)
    assert device.connection is connected
    assert device.attributes["lastConnEvent"] == {
        "category": category,
        "timestamp": "test-event",
    }
