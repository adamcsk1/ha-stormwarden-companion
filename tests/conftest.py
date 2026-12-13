"""Use the Home Assistant test harness and an in-memory MQTT transport."""

import json
from collections import defaultdict
from unittest.mock import patch

import pytest
from homeassistant.components import mqtt
from homeassistant.components.mqtt.models import ReceiveMessage

pytest_plugins = ["pytest_homeassistant_custom_component"]


@pytest.fixture
def broker(hass, enable_custom_integrations):
    class Broker:
        connected = True

        def __init__(self):
            self.retained = {}
            self.listeners = defaultdict(list)
            self.connections = []

        def publish(self, topic, data, retain=True):
            raw = json.dumps(data)
            if retain:
                self.retained[topic] = raw
            for listener in list(self.listeners[topic]):
                listener(ReceiveMessage(topic, raw, 1, False, topic, 0))

        async def subscribe(self, hass, topic, listener, qos):
            self.listeners[topic].append(listener)
            if topic in self.retained:
                hass.loop.call_soon(
                    listener,
                    ReceiveMessage(topic, self.retained[topic], 1, True, topic, 0),
                )
            return lambda: self.listeners[topic].remove(listener)

        def subscribe_status(self, hass, listener):
            self.connections.append(listener)
            return lambda: self.connections.remove(listener)

    transport = Broker()
    with (
        patch.object(mqtt, "async_subscribe", transport.subscribe),
        patch.object(mqtt, "is_connected", lambda hass: transport.connected),
        patch.object(mqtt, "async_wait_for_mqtt_client", return_value=True),
        patch.object(
            mqtt, "async_subscribe_connection_status", transport.subscribe_status
        ),
    ):
        yield transport
