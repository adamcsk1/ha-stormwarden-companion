"""Historical transitions; never use an event to update a state sensor."""

import re

from homeassistant.components import mqtt
from homeassistant.components.event import EventEntity
from homeassistant.core import callback

from .entity import CompanionEntity
from .protocol import EVENT_TYPES, message, timestamp, topic_group


class Transition(CompanionEntity, EventEntity):
    def __init__(self, hub, topic, kind):
        super().__init__(
            hub, topic, "event", kind.replace("/", " ").capitalize() + " event"
        )
        self.kind = kind
        self._attr_event_types = EVENT_TYPES[kind]

    @property
    def available(self):
        return mqtt.is_connected(self.hass)

    @callback
    def receive(self, msg):
        if msg.retain:
            return
        payload = message(msg.payload)
        data, event_id, observed = (
            payload.get(k) for k in ("data", "event_id", "observed_at")
        )
        if (
            not isinstance(data, dict)
            or not isinstance(event_id, str)
            or not re.fullmatch("[0-9a-f]{32}", event_id)
        ):
            return
        if timestamp(observed) is None:
            return
        kind = {"device": "device_event", "dns/correlation": "correlation"}.get(
            self.kind, data.get("transition")
        )
        if kind not in self.event_types or not self.hub.remember(event_id):
            return
        attributes = {"event_id": event_id, "observed_at": observed}
        for key in (
            "incident_id",
            "attempt_id",
            "switch_id",
            "severity",
            "category",
            "outcome",
            "event",
            "reason",
            "previous",
            "target",
            "query",
            "command_result",
        ):
            if type(data.get(key)) in (int, str):
                attributes[key] = data[key]
        self._trigger_event(kind, attributes)
        self.async_write_ha_state()


def entities_for_topic(hub, topic):
    if (kind := topic_group(topic)) in EVENT_TYPES:
        yield Transition(hub, topic, kind)


async def async_setup_entry(hass, entry, async_add_entities):
    await entry.runtime_data.register_platform("event_topics", entities_for_topic)
