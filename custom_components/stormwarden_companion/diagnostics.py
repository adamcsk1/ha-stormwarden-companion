"""Export setup status without broker details, telemetry, or device identifiers."""

from homeassistant.components import mqtt


async def async_get_config_entry_diagnostics(hass, entry):
    return {
        "mqtt_connected": mqtt.is_connected(hass),
        "publisher_online": entry.runtime_data.online,
        "supported_state_topics": len(entry.data["state_topics"]),
        "supported_event_topics": len(entry.data["event_topics"]),
    }
