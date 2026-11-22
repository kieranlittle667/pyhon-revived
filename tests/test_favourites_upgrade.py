"""Saved favourite loading and diagnostic round-trip regressions."""

import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from pyhon.command_loader import HonCommandLoader
from pyhon.connection.api import TestAPI as ArchiveAPI
from pyhon.diagnose import appliance_data
from pyhon.parameter.fixed import HonParameterFixed


@pytest.mark.parametrize("nested", [True, False])
def test_null_favourites_keep_defaults_and_apply_other_values(nested):
    temperature = HonParameterFixed("temp", {"fixedValue": "40"}, "")
    spin = HonParameterFixed("spin", {"fixedValue": "800"}, "")
    base = SimpleNamespace(parameters={"temp": temperature, "spin": spin})
    values = {"temp": None, "spin": "1000", "unknown": None}
    data = {"parameters": values} if nested else values
    loader = HonCommandLoader(Mock(), Mock())
    loader._update_base_command_with_data(  # pylint: disable=protected-access
        base, {"ignored": None, "command": data}
    )
    assert temperature.value == "40"
    assert spin.value == "1000"


@pytest.mark.asyncio
@pytest.mark.parametrize("anonymous", [True, False])
async def test_favourites_export_round_trip_preserves_values_and_identity(
    tmp_path, anonymous
):
    favourites = [
        {
            "favouriteName": name,
            "command": {
                "parameters": {"temp": None, "spin": "1000"},
                "parametersUIScreen": {"unused": "large description"},
                "attributes": {"prStr": name},
            },
        }
        for name in ("Paige's shirts", "Kieran's shirts", "Paige's shirts")
    ]
    original = copy.deepcopy(favourites)
    api = SimpleNamespace(load_favourites=AsyncMock(return_value=favourites))
    for topic in "commands attributes command_history statistics maintenance".split():
        setattr(api, f"load_{topic}", AsyncMock(return_value={}))
    device = SimpleNamespace(
        api=api,
        appliance_type="WM",
        model_id="fixture",
        appliance_model_id="fixture",
        info={"attributes": {"model": "fixture"}},
    )
    files = await appliance_data(device, tmp_path, anonymous=anonymous)
    exported = json.loads(
        next(path for path in files if path.name == "favourites.json").read_text()
    )
    assert favourites == original
    assert exported[0]["command"]["parameters"] == {"temp": None, "spin": "1000"}
    assert "parametersUIScreen" not in exported[0]["command"]
    names = [entry["favouriteName"] for entry in exported]
    assert names[0] == names[2] and names[0] != names[1]
    for entry in exported:
        assert entry["command"]["attributes"]["prStr"] == entry["favouriteName"]
    if anonymous:
        assert all("shirts" not in name for name in names)
    else:
        assert names[0] == "Paige's shirts"
    assert await ArchiveAPI(tmp_path).load_favourites(device) == exported


@pytest.mark.asyncio
async def test_older_diagnostic_archive_without_favourites_still_loads(tmp_path):
    device = SimpleNamespace(appliance_type="WM", appliance_model_id="fixture")
    assert await ArchiveAPI(tmp_path).load_favourites(device) == []
