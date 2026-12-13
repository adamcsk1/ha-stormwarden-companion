"""Set up using Home Assistant's existing MQTT client."""

import asyncio

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.components import mqtt
from homeassistant.core import callback

from .protocol import DEFAULT_PREFIX, DOMAIN, inventory, valid_prefix


class StormwardenFlow(config_entries.ConfigFlow, domain=DOMAIN):
    VERSION = 1

    async def async_step_user(self, user_input=None):
        errors = {}
        prefix = (user_input or {}).get("prefix", DEFAULT_PREFIX)
        if user_input is not None:
            if not valid_prefix(prefix):
                errors["prefix"] = "invalid_prefix"
            elif not await mqtt.async_wait_for_mqtt_client(
                self.hass
            ) or not mqtt.is_connected(self.hass):
                errors["base"] = "mqtt_required"
            else:
                await self.async_set_unique_id(prefix)
                self._abort_if_unique_id_configured()
                received = self.hass.loop.create_future()

                @callback
                def receive(msg):
                    if msg.retain and not received.done():
                        received.set_result(msg.payload)

                unsubscribe = await mqtt.async_subscribe(
                    self.hass, f"{prefix}/inventory", receive, 1
                )
                try:
                    async with asyncio.timeout(8):
                        catalog = inventory(await received)
                except TimeoutError:
                    errors["base"] = "inventory_timeout"
                except ValueError:
                    errors["base"] = "invalid_inventory"
                else:
                    if any(catalog.values()):
                        self._data = {"prefix": prefix, **catalog}
                        self._title = (
                            user_input.get("name", "").strip() or "Stormwarden"
                        )
                        return await self.async_step_confirm()
                    errors["base"] = "no_supported_topics"
                finally:
                    unsubscribe()
        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required("prefix", default=prefix): str,
                    vol.Optional(
                        "name", default=(user_input or {}).get("name", "Stormwarden")
                    ): str,
                }
            ),
            errors=errors,
            description_placeholders={"topic": f"{prefix}/inventory"},
        )

    async def async_step_confirm(self, user_input=None):
        if user_input is not None:
            self._abort_if_unique_id_configured()
            return self.async_create_entry(title=self._title, data=self._data)
        return self.async_show_form(
            step_id="confirm",
            data_schema=vol.Schema({}),
            description_placeholders={
                "prefix": self._data["prefix"],
                "states": str(len(self._data["state_topics"])),
                "events": str(len(self._data["event_topics"])),
            },
        )
