"""Native measurement and status sensors."""

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.const import EntityCategory, UnitOfDataRate

from .entity import Reading
from .protocol import topic_group

# Key, display name, unit. A missing optional field remains unknown.
FIELDS = {
    "state/network": [
        ("severity", "Network severity", None),
        ("availability_24h_pct", "24-hour availability", "%"),
    ],
    "state/incidents": [("active", "Active incidents", "count")],
    "state/diagnostics/tcp": [
        ("attempts", "TCP attempts", "count"),
        ("evidence_eligible", "TCP attempts with socket evidence", "count"),
        ("confirmed_attempts", "TCP attempts with confirmed retries", "count"),
        ("suspected_only_attempts", "TCP attempts with suspected retries", "count"),
    ],
    "plugin/wan": [
        ("rx_mbps", "WAN receive rate", UnitOfDataRate.MEGABITS_PER_SECOND),
        ("tx_mbps", "WAN send rate", UnitOfDataRate.MEGABITS_PER_SECOND),
        ("interval_s", "WAN measurement interval", "s"),
        ("measurement_point", "WAN measurement point", None),
    ],
    "state/baseline": [
        ("tcp_median_ms", "TCP median", "ms"),
        ("tcp_p95_ms", "TCP P95", "ms"),
    ],
    "state/integrations/smtp": [("status", "Last SMTP check", None)],
    "state/delivery": [
        ("pending", "Pending events", "count"),
        ("dropped_total", "Dropped events", "count"),
        ("rejected_total", "Rejected events", "count"),
    ],
    "plugin/radio": [
        ("radio.rsrp_dbm", "Signal strength", "dBm"),
        ("radio.sinr_db", "Signal quality", "dB"),
        ("radio.network_type", "Network type", None),
    ],
    "plugin/sim": [
        ("slot", "Active SIM", None),
        ("last_switch.outcome", "Last SIM switch", None),
    ],
    "plugin/recovery": [("last_attempt.outcome", "Last recovery", None)],
}


class StormwardenSensor(Reading, SensorEntity):
    def __init__(self, hub, topic, key, name, unit):
        kind = "count" if key == "active" else "number" if unit else "text"
        super().__init__(hub, topic, key, name, kind)
        self._attr_native_unit_of_measurement = None if unit == "count" else unit
        if key in ("dropped_total", "rejected_total"):
            self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        elif unit:
            self._attr_state_class = SensorStateClass.MEASUREMENT
        if unit in ("ms", "s"):
            self._attr_device_class = SensorDeviceClass.DURATION
        if unit == UnitOfDataRate.MEGABITS_PER_SECOND:
            self._attr_device_class = SensorDeviceClass.DATA_RATE
        if unit == "dBm":
            self._attr_device_class = SensorDeviceClass.SIGNAL_STRENGTH
        if topic.startswith(("state/integrations/", "state/delivery")):
            self._attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def native_value(self):
        return self.value


def entities_for_topic(hub, topic):
    group = topic_group(topic)
    fields = FIELDS.get(group, ())
    if group == "dns":
        fields = [("duration_ms", f"DNS {topic.split('/')[-1]} latency", "ms")]
    for key, name, unit in fields:
        yield StormwardenSensor(hub, topic, key, name, unit)


async def async_setup_entry(hass, entry, async_add_entities):
    await entry.runtime_data.register_platform("state_topics", entities_for_topic)
