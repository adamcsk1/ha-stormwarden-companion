"""Native connectivity and incident tiles."""

from homeassistant.components import mqtt
from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)

from .entity import CompanionEntity, Reading
from .protocol import topic_group


class Publisher(CompanionEntity, BinarySensorEntity):
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY

    @property
    def available(self):
        return mqtt.is_connected(self.hass)

    @property
    def is_on(self):
        return self.hub.online


class Status(Reading, BinarySensorEntity):
    @property
    def is_on(self):
        return self.value


def entities_for_topic(hub, topic):
    group = topic_group(topic)
    if group == "state/incidents":
        entity = Status(hub, topic, "active", "Active problem", "problem")
        entity._attr_device_class = BinarySensorDeviceClass.PROBLEM
    elif group == "dns":
        entity = Status(
            hub, topic, "success", f"DNS {topic.split('/')[-1]} reachable", "bool"
        )
        entity._attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    elif group == "state/integrations/storage":
        entity = Status(
            hub, topic, "last_write_success", "Last storage write successful", "bool"
        )
    else:
        return
    yield entity


async def async_setup_entry(hass, entry, async_add_entities):
    hub = entry.runtime_data
    async_add_entities(
        [Publisher(hub, "availability", "publisher", "Publisher connection")]
    )
    await hub.register_platform("state_topics", entities_for_topic)
