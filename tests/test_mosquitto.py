"""Opt-in smoke test against an isolated, local broker."""

import asyncio
import json
import os
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from homeassistant import config_entries
from homeassistant.components import mqtt
from homeassistant.core import callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.util import dt as dt_util
from paho.mqtt import publish
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.stormwarden_companion.protocol import DOMAIN


@pytest.mark.skipif(
    os.getenv("STORMWARDEN_TEST_BROKER") != "1", reason="requires local test Mosquitto"
)
async def test_real_broker(
    hass, enable_custom_integrations, socket_enabled, monkeypatch
):
    monkeypatch.setattr(
        "homeassistant.components.mqtt.client.RECONNECT_INTERVAL_SECONDS", 0.3
    )
    prefix = f"stormwarden-test/{uuid4().hex}"
    client_id = uuid4().hex
    mqtt_entry = MockConfigEntry(
        domain="mqtt",
        data={
            "broker": "127.0.0.1",
            "port": 1883,
            "protocol": "5",
            "discovery": False,
            "client_id": client_id,
            "birth_message": {},
        },
    )
    mqtt_entry.add_to_hass(hass)
    with patch(
        "homeassistant.components.mqtt.conf_util.async_hass_config_yaml",
        return_value={},
    ):
        assert await hass.config_entries.async_setup(mqtt_entry.entry_id)
    await hass.async_block_till_done()
    diagnostics = json.loads(
        Path(__file__).with_name("diagnostics_v1.json").read_text()
    )
    for payload in diagnostics.values():
        payload["observed_at"] = dt_util.utcnow().isoformat()
    inventory = {
        "version": 1,
        "state_topics": ["state/network", *diagnostics],
        "event_topics": ["events/incidents"],
    }
    for topic, data in (
        ("inventory", inventory),
        *diagnostics.items(),
        ("availability", {"version": 1, "state": "offline"}),
        (
            "state/network",
            {
                "version": 1,
                "state": "observed",
                "severity": "info",
                "availability_24h_pct": 99.5,
                "window_computed_at": dt_util.utcnow().isoformat(),
            },
        ),
    ):
        await mqtt.async_publish(
            hass, f"{prefix}/{topic}", json.dumps(data), qos=1, retain=True
        )
    flow = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )
    preview = await hass.config_entries.flow.async_configure(
        flow["flow_id"], {"prefix": prefix}
    )
    assert preview["step_id"] == "confirm"
    result = await hass.config_entries.flow.async_configure(flow["flow_id"], {})
    await hass.async_block_till_done()
    entry = result["result"]
    entity_id = er.async_get(hass).async_get_entity_id(
        "sensor", DOMAIN, f"{entry.entry_id}/state/network/availability_24h_pct"
    )

    async def expect(state, target=entity_id):
        async with asyncio.timeout(5):
            while hass.states.get(target).state != state:
                await asyncio.sleep(0.02)

    await expect("unavailable")
    await mqtt.async_publish(
        hass,
        f"{prefix}/availability",
        '{"version":1,"state":"online"}',
        qos=1,
        retain=True,
    )
    await expect("99.5")
    sensors = {}
    for topic, key, expected in (
        ("state/diagnostics/tcp", "confirmed_attempts", 0),
        ("state/plugins/north/wan", "tx_mbps", 1.5),
        ("state/probes/dns/public-tcp", "duration_ms", 42),
    ):
        sensor = er.async_get(hass).async_get_entity_id(
            "sensor", DOMAIN, f"{entry.entry_id}/{topic}/{key}"
        )
        sensors[topic] = sensor
        async with asyncio.timeout(5):
            while hass.states.get(sensor).state in ("unknown", "unavailable"):
                await asyncio.sleep(0.02)
        assert float(hass.states.get(sensor).state) == expected
    # Mosquitto closes the original TCP connection when a second client takes
    # its ID. Change retained state during that gap to verify resubscription.
    lost = asyncio.Event()

    @callback
    def observe_loss(change):
        state = change.data["new_state"]
        if state and state.state == "unavailable":
            lost.set()

    unsubscribe = async_track_state_change_event(hass, entity_id, observe_loss)
    tcp = "state/diagnostics/tcp"
    retained = {
        tcp: {**diagnostics[tcp], "observed_at": "2000-01-01T00:00:00Z"},
        "state/network": {
            "version": 1,
            "availability_24h_pct": 98,
            "window_computed_at": dt_util.utcnow().isoformat(),
        },
    }
    try:
        await hass.async_add_executor_job(
            lambda: publish.multiple(
                [
                    (f"{prefix}/{name}", json.dumps(value), 1, True)
                    for name, value in retained.items()
                ],
                hostname="127.0.0.1",
                client_id=client_id,
            )
        )
        await asyncio.wait_for(lost.wait(), 5)
        await expect("98")
        await expect("1.5", sensors["state/plugins/north/wan"])
        await expect("unavailable", sensors[tcp])
        await mqtt.async_publish(
            hass, f"{prefix}/{tcp}", json.dumps(diagnostics[tcp]), qos=1, retain=True
        )
        await expect("0", sensors[tcp])
    finally:
        unsubscribe()

    event_id = er.async_get(hass).async_get_entity_id(
        "event", DOMAIN, f"{entry.entry_id}/events/incidents/event"
    )
    payload = {
        "version": 1,
        "event_id": "a" * 32,
        "observed_at": dt_util.utcnow().isoformat(),
        "data": {"transition": "opened"},
    }

    async def send_event():
        await mqtt.async_publish(
            hass, f"{prefix}/events/incidents", json.dumps(payload), qos=1
        )

    await send_event()
    async with asyncio.timeout(5):
        while (
            hass.states.get(event_id).attributes.get("event_id") != payload["event_id"]
        ):
            await asyncio.sleep(0.02)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await expect("98")
    previous = hass.states.get(event_id).state
    await send_event()
    # Wait for a later broker publication before asserting replay was ignored.
    await mqtt.async_publish(
        hass,
        f"{prefix}/availability",
        '{"version":1,"state":"offline"}',
        qos=1,
        retain=True,
    )
    await expect("unavailable")
    assert hass.states.get(event_id).state == previous
    await mqtt.async_publish(
        hass,
        f"{prefix}/availability",
        '{"version":1,"state":"online"}',
        qos=1,
        retain=True,
    )
    await expect("98")
    assert hass.states.get(event_id).state == previous
    assert await hass.config_entries.async_unload(entry.entry_id)
    for topic in ("inventory", "availability", "state/network", *diagnostics):
        await mqtt.async_publish(hass, f"{prefix}/{topic}", "", qos=1, retain=True)
    assert await hass.config_entries.async_unload(mqtt_entry.entry_id)
