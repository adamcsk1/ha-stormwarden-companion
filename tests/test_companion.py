import asyncio
import json
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from homeassistant import config_entries
from homeassistant.core import callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.stormwarden_companion import Companion
from custom_components.stormwarden_companion.diagnostics import (
    async_get_config_entry_diagnostics,
)
from custom_components.stormwarden_companion.protocol import (
    DOMAIN,
    MAX_PAYLOAD_BYTES,
    MAX_TOPICS,
    inventory,
    message,
    valid_prefix,
)

PREFIX = "sites/west/stormwarden"
STATES = [
    "state/network",
    "state/incidents",
    "state/plugins/north/radio",
    "state/plugins/north/sim",
    "state/plugins/south/radio",
]
CATALOG = {
    "version": 1,
    "state_topics": sorted(STATES),
    "event_topics": ["events/incidents"],
}


@pytest.mark.parametrize(
    "value", ["", "/site", "site/", "a//b", "$SYS", "a/+", "a/#", "a\0b"]
)
def test_invalid_prefix(value):
    assert not valid_prefix(value)


def test_reject_wildcard_inventory():
    with pytest.raises(ValueError):
        inventory('{"version":1,"state_topics":["state/#"],"event_topics":[]}')


def test_wire_limits_and_supported_shapes():
    assert not message('{"version":1,"text":"' + "é" * (MAX_PAYLOAD_BYTES // 2) + '"}')
    with pytest.raises(ValueError):
        inventory(
            json.dumps({**CATALOG, "state_topics": ["state/network"] * MAX_TOPICS})
        )
    mixed = {
        **CATALOG,
        "state_topics": [
            "state/network",
            "state/plugins/extra/nested/radio",
            "state/probes/dns/site/extra",
        ],
    }
    assert inventory(json.dumps(mixed))["state_topics"] == ["state/network"]


@pytest.mark.parametrize("topics", [[], ["state/unsupported"]])
async def test_no_compatible_setup(hass, broker, topics):
    broker.publish(
        PREFIX + "/inventory", {**CATALOG, "state_topics": topics, "event_topics": []}
    )
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}, data={"prefix": PREFIX}
    )
    assert result["errors"] == {"base": "no_supported_topics"}


async def test_setup_ignores_live_only_inventory(hass, broker):
    topic = PREFIX + "/inventory"
    subscribe = broker.subscribe

    async def subscribe_then_publish(*args):
        unsubscribe = await subscribe(*args)
        broker.publish(topic, CATALOG, retain=False)
        return unsubscribe

    with patch("homeassistant.components.mqtt.async_subscribe", subscribe_then_publish):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": config_entries.SOURCE_USER},
            data={"prefix": PREFIX},
        )
    assert result["errors"] == {"base": "inventory_timeout"}
    assert not broker.listeners[topic]


async def test_setup_preview_and_duplicate(hass, broker):
    broker.publish(PREFIX + "/inventory", CATALOG)
    step = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )
    assert step["step_id"] == "user"
    step = await hass.config_entries.flow.async_configure(
        step["flow_id"], {"prefix": PREFIX}
    )
    assert step["step_id"] == "confirm"
    result = await hass.config_entries.flow.async_configure(step["flow_id"], {})
    assert result["type"] == "create_entry"
    await hass.async_block_till_done()
    step = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )
    result = await hass.config_entries.flow.async_configure(
        step["flow_id"], {"prefix": PREFIX}
    )
    assert result["reason"] == "already_configured"


async def test_setup_explains_broker_and_inventory_errors(hass, broker):
    step = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )
    broker.connected = False
    result = await hass.config_entries.flow.async_configure(
        step["flow_id"], {"prefix": PREFIX}
    )
    assert result["errors"] == {"base": "mqtt_required"}
    broker.connected = True
    broker.publish(PREFIX + "/inventory", {"version": 2})
    result = await hass.config_entries.flow.async_configure(
        step["flow_id"], {"prefix": PREFIX}
    )
    assert result["errors"] == {"base": "invalid_inventory"}
    assert not any(broker.listeners.values())


async def test_native_entities_and_lifecycle(hass, broker):
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="West",
        unique_id=PREFIX,
        data={
            "prefix": PREFIX,
            **{k: CATALOG[k] for k in ("state_topics", "event_topics")},
        },
    )
    entry.add_to_hass(hass)
    broker.publish(PREFIX + "/inventory", CATALOG)
    broker.publish(PREFIX + "/availability", {"version": 1, "state": "online"})
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    registry = er.async_get(hass)

    def entity(platform, topic, key):
        eid = registry.async_get_entity_id(
            platform, DOMAIN, f"{entry.entry_id}/{topic}/{key}"
        )
        assert eid
        return hass.states.get(eid)

    def publish(topic, **fields):
        broker.publish(
            PREFIX + "/" + topic,
            {"version": 1, **fields},
            not topic.startswith("events/"),
        )

    publish("state/incidents", active=[])
    now = dt_util.utcnow()
    publish(
        "state/network",
        state="stale",
        severity="critical",
        availability_24h_pct=98,
        window_computed_at=now.isoformat(),
    )
    assert entity("sensor", "state/network", "severity").state == "unavailable"
    assert entity("sensor", "state/network", "availability_24h_pct").state == "98"
    publish(
        "state/network",
        severity="info",
        availability_24h_pct=98,
        window_computed_at=(now - timedelta(minutes=3)).isoformat(),
    )
    assert (
        entity("sensor", "state/network", "availability_24h_pct").state == "unavailable"
    )
    sim = "state/plugins/north/sim"
    publish(sim, state="stale", slot="1", last_switch={"outcome": "completed"})
    assert entity("sensor", sim, "slot").state == "unavailable"
    assert entity("sensor", sim, "last_switch.outcome").state == "completed"
    assert entity("sensor", "state/incidents", "active").state == "0"
    assert entity("binary_sensor", "state/incidents", "active").state == "off"
    topic = "state/plugins/north/radio"
    publish(topic, state="observed", radio={"sinr_db": 0})
    assert entity("sensor", topic, "radio.sinr_db").state == "0"
    assert entity("sensor", topic, "radio.rsrp_dbm").state == "unknown"
    assert (
        entity("sensor", "state/plugins/south/radio", "radio.sinr_db").state
        == "unavailable"
    )
    publish(topic, state="stale", radio={"sinr_db": 0})
    assert entity("sensor", topic, "radio.sinr_db").state == "unavailable"
    event = {
        "event_id": "f" * 32,
        "observed_at": "2026-01-01T00:00:00Z",
        "data": {"transition": "opened", "incident_id": 12},
    }
    publish("events/incidents", **{**event, "observed_at": "2026-02-31T12:00:00Z"})
    assert event["event_id"] not in entry.runtime_data.seen
    publish("events/incidents", **event)
    first = entity("event", "events/incidents", "event")
    assert first.attributes["observed_at"] == event["observed_at"]
    publish("events/incidents", **event)
    assert entity("event", "events/incidents", "event").state == first.state
    assert entity("binary_sensor", "state/incidents", "active").state == "off"
    # Inventory updates can introduce and remove plugin instances without
    # recreating the config entry or losing deduplication history.
    new_catalog = {
        **CATALOG,
        "state_topics": ["state/incidents", "state/probes/dns/local-udp"],
    }
    original = list(broker.listeners[PREFIX + "/events/incidents"])
    broker.publish(
        PREFIX + "/inventory",
        {**CATALOG, "state_topics": ["state/network"] * (MAX_TOPICS + 1)},
    )
    assert entry.data["state_topics"] == CATALOG["state_topics"]
    broker.publish(PREFIX + "/inventory", new_catalog)
    arriving = {**event, "event_id": "b" * 32}
    publish("events/incidents", **arriving)
    await hass.async_block_till_done()
    assert broker.listeners[PREFIX + "/events/incidents"] == original
    during_update = entity("event", "events/incidents", "event")
    assert during_update.attributes["event_id"] == arriving["event_id"]
    publish("events/incidents", **arriving)
    assert entity("event", "events/incidents", "event").state == during_update.state
    assert not broker.listeners[PREFIX + "/" + topic]
    assert event["event_id"] in entry.runtime_data.seen
    publish(
        "state/probes/dns/local-udp", state="observed", success=False, duration_ms=8.0
    )
    assert (
        entity("binary_sensor", "state/probes/dns/local-udp", "success").state == "off"
    )
    publish(
        "state/probes/dns/local-udp",
        state="observed",
        success=False,
        probe_control="internal_error",
    )
    assert (
        entity("binary_sensor", "state/probes/dns/local-udp", "success").state
        == "unknown"
    )
    publish("availability", state="offline")
    assert entity("binary_sensor", "availability", "publisher").state == "off"
    assert entity("sensor", "state/incidents", "active").state == "unavailable"
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert not any(broker.listeners.values())
    assert not broker.connections


async def test_diagnostics_upgrade_and_downgrade(hass, broker):
    data = json.loads(Path(__file__).with_name("diagnostics_v1.json").read_text())
    entry = MockConfigEntry(
        domain=DOMAIN, title="West", data={"prefix": PREFIX, **CATALOG}
    )
    entry.add_to_hass(hass)
    broker.publish(PREFIX + "/availability", {"version": 1, "state": "online"})
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    registry = er.async_get(hass)

    def eid(topic, key, platform="sensor"):
        return registry.async_get_entity_id(
            platform, DOMAIN, f"{entry.entry_id}/{topic}/{key}"
        )

    previous = eid("state/incidents", "active")
    for topic, payload in data.items():
        payload["observed_at"] = dt_util.utcnow().isoformat()
        broker.publish(PREFIX + "/" + topic, payload)
    broker.publish(PREFIX + "/inventory", {**CATALOG, "state_topics": [*STATES, *data]})
    await hass.async_block_till_done()
    tcp = "state/diagnostics/tcp"
    wan = "state/plugins/north/wan"
    confirmed = eid(tcp, "confirmed_attempts")
    assert hass.states.get(confirmed).state == "0"
    assert hass.states.get(confirmed).attributes["state_class"] == "measurement"
    rx = hass.states.get(eid(wan, "rx_mbps"))
    assert float(rx.state) == 0
    assert rx.attributes["unit_of_measurement"] == "Mbit/s"
    dns = "state/probes/dns/public-tcp"
    assert hass.states.get(eid(dns, "success", "binary_sensor")).state == "on"
    assert hass.states.get(eid(dns, "duration_ms")).state == "42"
    for duration, expected in ((-17, "unknown"), (0, "0")):
        broker.publish(PREFIX + "/" + dns, {**data[dns], "duration_ms": duration})
        assert hass.states.get(eid(dns, "duration_ms")).state == expected
        assert hass.states.get(eid(dns, "success", "binary_sensor")).state == "on"
    for fields, expected in (
        ({"evidence_eligible": 0}, "unknown"),
        ({"confirmed_attempts": True}, "unknown"),
        ({"confirmed_attempts": 3}, "unknown"),
        ({"attempts": 7}, "unknown"),
        ({"state": "stale"}, "unavailable"),
        ({"state": "expired"}, "unknown"),
    ):
        broker.publish(PREFIX + "/" + tcp, {**data[tcp], **fields})
        assert hass.states.get(confirmed).state == expected
    for fields in (
        {"rx_mbps": -1},
        {"interval_s": 0},
        {"interval_s": 0.1},
        {"interval_s": 300, "freshness_s": 60},
        {"interval_s": 601},
        {"interval_s": True},
        {"measurement_point": "unknown"},
    ):
        broker.publish(PREFIX + "/" + wan, {**data[wan], **fields})
        assert hass.states.get(rx.entity_id).state == "unknown"
    for interval, lifetime in ((1, 60), (60, 60), (600, 600)):
        broker.publish(
            PREFIX + "/" + wan,
            {**data[wan], "interval_s": interval, "freshness_s": lifetime},
        )
        assert hass.states.get(rx.entity_id).state == "0"
    broker.publish(PREFIX + "/" + tcp, {**data[tcp], "suspected_only_attempts": 2})
    assert hass.states.get(eid(tcp, "suspected_only_attempts")).state == "unknown"
    broker.publish(PREFIX + "/inventory", CATALOG)
    await hass.async_block_till_done()
    assert registry.async_get(confirmed) is None
    assert registry.async_get(rx.entity_id) is None
    assert eid("state/incidents", "active") == previous


async def test_diagnostic_expiry_uses_observation_time(hass, broker):
    data = json.loads(Path(__file__).with_name("diagnostics_v1.json").read_text())
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="West",
        data={"prefix": PREFIX, **CATALOG, "state_topics": list(data)},
    )
    entry.add_to_hass(hass)
    broker.publish(PREFIX + "/availability", {"version": 1, "state": "online"})
    for topic, payload in data.items():
        broker.publish(
            PREFIX + "/" + topic, {**payload, "observed_at": "2000-01-01T00:00:00Z"}
        )
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    now = dt_util.utcnow()
    for topic, key, lifetime in (
        ("state/diagnostics/tcp", "confirmed_attempts", 45),
        ("state/probes/dns/public-tcp", "success", 45),
        ("state/plugins/north/wan", "rx_mbps", 60),
        ("state/plugins/north/wan", "rx_mbps", 600),
    ):
        entity_id = er.async_get(hass).async_get_entity_id(
            "binary_sensor" if key == "success" else "sensor",
            DOMAIN,
            f"{entry.entry_id}/{topic}/{key}",
        )
        assert hass.states.get(entity_id).state == "unavailable"
        payload = {
            **data[topic],
            "observed_at": (now - timedelta(seconds=15)).isoformat(),
        }
        if topic.endswith("/wan"):
            payload["freshness_s"] = lifetime
        with (
            patch.object(dt_util, "utcnow", return_value=now),
            patch.object(hass.loop, "call_later") as schedule,
        ):
            broker.publish(PREFIX + "/" + topic, payload)
        assert hass.states.get(entity_id).state in ("0", "on")
        for call in schedule.call_args_list:
            delay, expire = call.args
            assert delay == lifetime - 15
            expire()
        assert hass.states.get(entity_id).state == "unavailable"
        for invalid in (None, "bad", (now + timedelta(days=1)).isoformat()):
            broker.publish(PREFIX + "/" + topic, {**payload, "observed_at": invalid})
            assert hass.states.get(entity_id).state == "unavailable"
        if topic.endswith("/wan"):
            broker.publish(PREFIX + "/" + topic, {**payload, "freshness_s": 3600})
            assert hass.states.get(entity_id).state == "unavailable"
    dns = "state/probes/dns/public-tcp"
    first, replacement = [Mock(), Mock()], [Mock(), Mock()]
    with patch.object(hass.loop, "call_later", side_effect=[*first, *replacement]):
        for age in (10, 0):
            broker.publish(
                PREFIX + "/" + dns,
                {
                    **data[dns],
                    "observed_at": (now - timedelta(seconds=age)).isoformat(),
                },
            )
    for timer in first:
        timer.cancel.assert_called_once_with()
    for timer in replacement:
        timer.cancel.assert_not_called()
    assert await hass.config_entries.async_unload(entry.entry_id)
    for timer in replacement:
        timer.cancel.assert_called_once_with()


async def test_registry_follows_valid_inventory(hass, broker):
    entry = MockConfigEntry(
        domain=DOMAIN, title="Stormwarden", data={"prefix": PREFIX, **CATALOG}
    )
    entry.add_to_hass(hass)
    broker.publish(PREFIX + "/inventory", CATALOG)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    entities = er.async_get(hass)
    devices = dr.async_get(hass)
    radio_id = entities.async_get_entity_id(
        "sensor", DOMAIN, f"{entry.entry_id}/state/plugins/north/radio/radio.sinr_db"
    )
    sim_id = entities.async_get_entity_id(
        "sensor", DOMAIN, f"{entry.entry_id}/state/plugins/north/sim/slot"
    )
    north = entities.async_get(sim_id).device_id
    entities.async_update_entity(sim_id, name="Primary SIM")
    broker.publish(PREFIX + "/availability", {"version": 1, "state": "offline"})
    broker.publish(PREFIX + "/inventory", {"version": 2})
    await hass.async_block_till_done()
    assert entities.async_get(radio_id) is not None
    assert devices.async_get(north)

    async def inventory_with(*topics):
        broker.publish(PREFIX + "/inventory", {**CATALOG, "state_topics": list(topics)})
        await hass.async_block_till_done()

    await inventory_with("state/plugins/north/sim", "state/not-supported")
    assert devices.async_get(north)
    assert entities.async_get(sim_id).name == "Primary SIM"
    assert entities.async_get(radio_id) is None
    diagnostic = await async_get_config_entry_diagnostics(hass, entry)
    assert (
        diagnostic["supported_state_topics"]
        == diagnostic["supported_event_topics"]
        == 1
    )
    await inventory_with("state/network")
    assert devices.async_get(north) is None
    assert entities.async_get(sim_id) is None
    await inventory_with("state/plugins/north/radio")
    assert entities.async_get(radio_id)
    assert devices.async_get(entities.async_get(radio_id).device_id)


async def test_window_timer_without_more_messages(hass, broker):
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Stormwarden",
        data={
            "prefix": PREFIX,
            "state_topics": ["state/network", "state/incidents", "state/baseline"],
            "event_topics": [],
        },
    )
    entry.add_to_hass(hass)
    broker.publish(PREFIX + "/availability", {"version": 1, "state": "online"})
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    for example in (
        "binary_sensor.stormwarden_active_problem",
        "sensor.stormwarden_tcp_median",
        "sensor.stormwarden_tcp_p95",
    ):
        assert hass.states.get(example) is not None

    def publish_remaining(seconds):
        broker.publish(
            PREFIX + "/state/network",
            {
                "version": 1,
                "availability_24h_pct": 98,
                "window_computed_at": (
                    dt_util.utcnow() - timedelta(seconds=120 - seconds)
                ).isoformat(),
            },
        )

    entity_id = "sensor.stormwarden_24_hour_availability"
    now = dt_util.utcnow()
    first, replacement = Mock(), Mock()
    with (
        patch.object(dt_util, "utcnow", return_value=now),
        patch.object(
            hass.loop, "call_later", side_effect=[first, replacement]
        ) as schedule,
    ):
        publish_remaining(30)
        publish_remaining(90)
    assert [call.args[0] for call in schedule.call_args_list] == [30, 90]
    first.cancel.assert_called_once_with()
    replacement.cancel.assert_not_called()
    assert hass.states.get(entity_id).state == "98"
    expire = schedule.call_args.args[1]
    expire()
    assert hass.states.get(entity_id).state == "unavailable"


async def test_events_before_publisher_online(hass, broker):
    entry = MockConfigEntry(
        domain=DOMAIN, title="Stormwarden", data={"prefix": PREFIX, **CATALOG}
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    received = []
    entity_id = er.async_get(hass).async_get_entity_id(
        "event", DOMAIN, f"{entry.entry_id}/events/incidents/event"
    )

    @callback
    def record(change):
        state = change.data["new_state"]
        received.append((state.state, state.attributes.get("event_id")))

    unsubscribe = async_track_state_change_event(hass, entity_id, record)
    try:
        for letter, transition in (("a", "opened"), ("b", "closed")):
            data = {
                "version": 1,
                "event_id": letter * 32,
                "observed_at": "2026-01-01T00:00:00Z",
                "data": {"transition": transition},
            }
            for _ in range(2):
                broker.publish(PREFIX + "/events/incidents", data, retain=False)
        await hass.async_block_till_done()
        assert [event_id for _, event_id in received] == ["a" * 32, "b" * 32]
        assert all(
            timestamp not in ("unknown", "unavailable") for timestamp, _ in received
        )
        broker.publish(PREFIX + "/availability", {"version": 1, "state": "online"})
        await hass.async_block_till_done()
        assert len(received) == 2
    finally:
        unsubscribe()


async def test_checkpoint_during_event_stream(hass, hass_storage):
    entry = MockConfigEntry(domain=DOMAIN, data={"prefix": PREFIX})
    hub = Companion(hass, entry)
    key = f"{DOMAIN}.{entry.entry_id}.events"
    async with asyncio.timeout(5):
        while key not in hass_storage:
            hub.remember(str(len(hub.seen)))
            await asyncio.sleep(0.1)
    saved = hass_storage[key]["data"]
    assert len(saved) > 1
    assert saved == list(hub.seen)[: len(saved)]
    assert hub.remember("after checkpoint")
    assert hub.checkpoint_pending
    await hub.store.async_save(list(hub.seen))
