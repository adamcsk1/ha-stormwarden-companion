"""Stormwarden Companion integration."""

from homeassistant.components import mqtt
from homeassistant.const import Platform
from homeassistant.core import callback
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.entity_platform import async_get_current_platform
from homeassistant.helpers.storage import Store

from .protocol import DOMAIN, inventory, message

PLATFORMS = [Platform.SENSOR, Platform.BINARY_SENSOR, Platform.EVENT]


class Companion:
    def __init__(self, hass, entry):
        self.hass = hass
        self.entry = entry
        self.prefix = entry.data["prefix"]
        self.signal = f"{DOMAIN}_{entry.entry_id}"
        self.online = None
        self.store = Store(
            hass, 1, f"{DOMAIN}.{entry.entry_id}.events", atomic_writes=True
        )
        self.seen = {}
        self.checkpoint_pending = False
        self.received_inventory = False
        self.platforms = []
        self.update_task = None
        self.stopping = False
        self.ready = False

    async def register_platform(self, topic_key, factory):
        platform = async_get_current_platform()
        active = {}

        async def reconcile():
            topics = set(self.entry.data[topic_key])
            for topic in active.keys() - topics:
                for entity in active.pop(topic):
                    if platform.entities.get(entity.entity_id) is entity:
                        await platform.async_remove_entity(entity.entity_id)
            additions = []
            for topic in sorted(topics - active.keys()):
                active[topic] = list(factory(self, topic))
                additions.extend(active[topic])
            if additions:
                await platform.async_add_entities(additions)

        await reconcile()
        self.platforms.append(reconcile)

    async def reconcile_catalog(self):
        while not self.stopping:
            snapshot = self.entry.data
            for reconcile in self.platforms:
                await reconcile()
            if self.entry.data is snapshot:
                if self.received_inventory:
                    self.prune_registry()
                break

    @callback
    def prune_registry(self):
        entry_id = self.entry.entry_id
        topics = {
            "availability",
            *self.entry.data["state_topics"],
            *self.entry.data["event_topics"],
        }
        entities = er.async_get(self.hass)
        devices = dr.async_get(self.hass)
        for entity in er.async_entries_for_config_entry(entities, entry_id):
            owner, _, relative = entity.unique_id.partition("/")
            topic, _, _key = relative.rpartition("/")
            if entity.platform == DOMAIN and owner == entry_id and topic not in topics:
                entities.async_remove(entity.entity_id)
        current_devices = {(DOMAIN, entry_id)} | {
            (DOMAIN, f"{entry_id}/{topic.split('/')[2]}")
            for topic in topics
            if topic.startswith(("state/plugins/", "events/plugins/"))
        }
        for device in dr.async_entries_for_config_entry(devices, entry_id):
            if device.identifiers.isdisjoint(current_devices) and any(
                domain == DOMAIN and identifier.startswith(entry_id + "/")
                for domain, identifier in device.identifiers
            ):
                devices.async_update_device(device.id, remove_config_entry_id=entry_id)

    @callback
    def remember(self, event_id):
        if event_id in self.seen:
            return False
        self.seen[event_id] = None
        if len(self.seen) > 4096:
            del self.seen[next(iter(self.seen))]
        if not self.checkpoint_pending:
            self.checkpoint_pending = True
            self.store.async_delay_save(self.checkpoint, 2)
        return True

    @callback
    def checkpoint(self):
        self.checkpoint_pending = False
        return list(self.seen)

    @callback
    def availability(self, msg):
        state = message(msg.payload).get("state")
        online = (
            {"online": True, "offline": False}.get(state)
            if isinstance(state, str)
            else None
        )
        if self.online != online:
            self.online = online
            async_dispatcher_send(self.hass, self.signal)

    @callback
    def connection(self, connected):
        if not connected:
            self.online = None
        async_dispatcher_send(self.hass, self.signal)

    @callback
    def inventory_changed(self, msg):
        try:
            catalog = inventory(msg.payload)
        except ValueError:
            return
        changed = any(self.entry.data[k] != v for k, v in catalog.items())
        if self.received_inventory and not changed:
            return
        self.received_inventory = True
        if changed:
            self.hass.config_entries.async_update_entry(
                self.entry, data={**self.entry.data, **catalog}
            )
        if (
            self.ready
            and not self.stopping
            and (self.update_task is None or self.update_task.done())
        ):
            self.update_task = self.entry.async_create_task(
                self.hass, self.reconcile_catalog(), "Update Stormwarden entities"
            )


async def async_setup_entry(hass, entry):
    if not await mqtt.async_wait_for_mqtt_client(hass):
        raise ConfigEntryNotReady("Home Assistant MQTT client is unavailable")
    hub = entry.runtime_data = Companion(hass, entry)
    hub.seen = dict.fromkeys(await hub.store.async_load() or [])
    entry.async_on_unload(mqtt.async_subscribe_connection_status(hass, hub.connection))
    for topic, listener in (
        ("availability", hub.availability),
        ("inventory", hub.inventory_changed),
    ):
        entry.async_on_unload(
            await mqtt.async_subscribe(hass, f"{hub.prefix}/{topic}", listener, 1)
        )
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    hub.ready = True
    hub.update_task = entry.async_create_task(
        hass, hub.reconcile_catalog(), "Finish Stormwarden discovery"
    )
    await hub.update_task
    return True


async def async_unload_entry(hass, entry):
    hub = entry.runtime_data
    hub.stopping = True
    if hub.update_task:
        await hub.update_task
    if not await hass.config_entries.async_unload_platforms(entry, PLATFORMS):
        hub.stopping = False
        await hub.reconcile_catalog()
        return False
    await entry.runtime_data.store.async_save(list(entry.runtime_data.seen))
    return True


async def async_remove_entry(hass, entry):
    await Store(hass, 1, f"{DOMAIN}.{entry.entry_id}.events").async_remove()
