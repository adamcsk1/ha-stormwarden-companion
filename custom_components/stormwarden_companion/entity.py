"""Shared MQTT entities and installation/device identity."""

from homeassistant.components import mqtt
from homeassistant.core import callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity import Entity
from homeassistant.util import dt as dt_util

from .protocol import DOMAIN, message, timestamp


class CompanionEntity(Entity):
    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(self, hub, topic, key, name):
        self.hub = hub
        self.topic = topic
        entry = hub.entry
        self._attr_name = name
        self._attr_unique_id = f"{entry.entry_id}/{topic}/{key}"
        root = (DOMAIN, entry.entry_id)
        parts = topic.split("/")
        if len(parts) > 3 and parts[1] == "plugins":
            plugin = parts[2]
            self._attr_device_info = DeviceInfo(
                identifiers={(DOMAIN, f"{entry.entry_id}/{plugin}")},
                name=f"{entry.title} {plugin}",
                manufacturer="Stormwarden",
                model="Plugin",
                via_device=root,
            )
        else:
            self._attr_device_info = DeviceInfo(
                identifiers={root},
                name=entry.title,
                manufacturer="Stormwarden",
                model="Installation",
            )

    @property
    def available(self):
        return self.hub.online is True and mqtt.is_connected(self.hass)

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self.async_on_remove(
            async_dispatcher_connect(
                self.hass, self.hub.signal, self.connection_changed
            )
        )
        if self.topic != "availability":
            self.async_on_remove(
                await mqtt.async_subscribe(
                    self.hass, f"{self.hub.prefix}/{self.topic}", self.receive, 1
                )
            )

    @callback
    def connection_changed(self):
        self.async_write_ha_state()


class Reading(CompanionEntity):
    def __init__(self, hub, topic, key, name, kind):
        super().__init__(hub, topic, key, name)
        self.key = key
        self.kind = kind
        self.value = None
        self.valid = False
        self.window_timer = None

    @callback
    def expire_window(self):
        self.window_timer = None
        self.valid = False
        self.async_write_ha_state()

    async def async_will_remove_from_hass(self):
        if self.window_timer:
            self.window_timer.cancel()
        await super().async_will_remove_from_hass()

    @property
    def available(self):
        return super().available and self.valid

    @callback
    def connection_changed(self):
        if not mqtt.is_connected(self.hass):
            self.valid, self.value = False, None
        super().connection_changed()

    def _schedule_expiry(self, at, lifetime):
        if at is None:
            return False
        age = (dt_util.utcnow() - at).total_seconds()
        if not 0 <= age < lifetime:
            return False
        self.window_timer = self.hass.loop.call_later(
            lifetime - age, self.expire_window
        )
        return True

    @callback
    def receive(self, msg):
        payload = message(msg.payload)
        state = payload.get("state")
        if self.window_timer:
            self.window_timer.cancel()
            self.window_timer = None
        wan = self.topic.startswith("state/plugins/") and self.topic.endswith("/wan")
        fast = self.topic in ("state/diagnostics/tcp", "state/probes/dns/public-tcp")
        if self.key == "availability_24h_pct":
            # Stormwarden refreshes its rolling window once a minute.
            at = timestamp(payload.get("window_computed_at"))
            if self._schedule_expiry(at, 120):
                state = "observed"
            elif at or self.key in payload:
                state = "stale"
        elif (fast or wan) and state == "observed":
            lifetime = payload.get("freshness_s", 600) if wan else 45
            if (
                type(lifetime) is not int
                or (wan and lifetime not in (60, 600))
                or not self._schedule_expiry(
                    timestamp(payload.get("observed_at")), lifetime
                )
            ):
                state = "stale"
        elif self.key in ("last_switch.outcome", "last_attempt.outcome"):
            record = payload.get(self.key.split(".")[0])
            if isinstance(record, dict):
                state = record.get("state")
        valid = bool(payload) and state not in ("stale", "unavailable")
        value = payload
        for field in self.key.split("."):
            value = value.get(field) if isinstance(value, dict) else None
        if self.kind == "count" or self.kind == "problem":
            value = len(value) if isinstance(value, list) else None
            if self.kind == "problem" and value is not None:
                value = value > 0
        elif self.kind == "number":
            if (
                type(value) not in (int, float)
                or not -1e308 < value < 1e308
                or (self.topic == "state/probes/dns/public-tcp" and value < 0)
            ):
                value = None
        elif self.kind == "bool":
            value = value if type(value) is bool else None
        else:
            value = value if isinstance(value, str) and len(value) <= 255 else None
        if self.topic == "state/diagnostics/tcp":
            attempts = payload.get("attempts")
            coverage = payload.get("evidence_eligible")
            if (
                state != "observed"
                or type(attempts) is not int
                or not 1 <= attempts <= 6
                or type(value) is not int
                or not 0 <= value <= attempts
                or (
                    self.key == "suspected_only_attempts"
                    and not (
                        type(coverage) is int and 0 <= coverage <= attempts - value
                    )
                )
                or (
                    self.key == "confirmed_attempts"
                    and not (
                        type(coverage) is int
                        and 0 < coverage <= attempts
                        and value <= coverage
                    )
                )
            ):
                value = None
        elif wan:
            interval = payload.get("interval_s")
            if (
                state != "observed"
                or type(interval) not in (int, float)
                or not 1 <= interval <= lifetime
                or payload.get("measurement_point")
                not in ("modem", "uplink", "gateway")
                or (self.kind == "number" and (value is None or value < 0))
            ):
                value = None
        if (
            not valid
            or (fast and state != "observed")
            or state == "expired"
            or payload.get("probe_control")
            in ("internal_error", "cancellation_timeout")
        ):
            value = None
        if (valid, value) != (self.valid, self.value):
            self.valid, self.value = valid, value
            self.async_write_ha_state()
