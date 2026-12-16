# Stormwarden Companion

Stormwarden Companion shows [Stormwarden](https://github.com/adamcsk1/stormwarden) network health and active incidents in [Home Assistant](https://www.home-assistant.io/). It uses your existing MQTT integration. If Stormwarden monitors a modem, its signal, SIM, and recovery sensors appear on a separate device when those readings are supported.

## Requirements

- Home Assistant **2026.10.4 or newer** with the MQTT integration connected.
- Stormwarden publishing [MQTT telemetry](https://github.com/adamcsk1/stormwarden/blob/main/docs/mqtt.md) to the same broker.
- A separate topic prefix for each Stormwarden installation. Only Stormwarden should have write access to its prefix; Home Assistant needs read access there.

## Install with HACS

1. In [HACS](https://www.hacs.xyz/), add `https://github.com/adamcsk1/ha-stormwarden-companion` as a custom **Integration** repository.
2. Install **Stormwarden Companion** and restart Home Assistant.
3. Go to **Settings > Devices & services > Add integration**, then select **Stormwarden Companion**.
4. Enter the topic prefix and confirm the supported topics found.

### Manual install

Copy `custom_components/stormwarden_companion/` into `/config/custom_components/stormwarden_companion/`, restart Home Assistant, then add the integration through **Settings > Devices & services**.

## Quick start

Leave **MQTT topic prefix** set to `stormwarden` unless you changed `MQTT_TOPIC_PREFIX` in Stormwarden. For a nested prefix such as `sites/west/stormwarden`, enter it exactly as configured, without a trailing slash or `/#`.

Open the installation device and check **Publisher connection** and **Active problem**. Publisher connection tells you whether Stormwarden is online. Active problem tells you whether it has an open incident. A connected publisher with an active problem means Stormwarden is reporting trouble on the network.

## Dashboard

Add a **Tile** card for the current incident status:

```yaml
type: tile
entity: binary_sensor.stormwarden_active_problem
name: Network incident
```

To compare typical and high TCP latency over the last day, add a **History graph** card:

```yaml
type: history-graph
title: TCP baseline
hours_to_show: 24
entities:
  - entity: sensor.stormwarden_tcp_median
    name: Median
  - entity: sensor.stormwarden_tcp_p95
    name: P95
```

These examples use the default installation name. If your entity IDs differ, select them from the device's entity list. Home Assistant history starts when Recorder first records the entity. Earlier Stormwarden measurements are not imported.

## Optional diagnostics in 0.2.0

The companion discovers these sensors from the retained v1 inventory. Existing installations and entity IDs carry over. Older publishers still work.

- **TCP attempts**, **attempts with socket evidence**, and **confirmed** and **suspected retries** describe the latest routine batch. These counts are gauges, not lifetime totals. No socket coverage means the confirmed count is unknown. A local retry does not identify where loss occurred.
- **WAN receive and send rates** use Mbit/s on the selected plugin device. The averaging interval must be at least one second and no longer than the reading's lifetime. An invalid interval makes the rate unknown. A measured zero is valid.
- **DNS public-tcp** reachability and latency appear only for scheduled measurements. A negative latency is unknown and does not override the reachability result. Burst results and individual connections stay local to Stormwarden.

These readings expire independently of **Publisher connection**. TCP batches and public TCP DNS become unavailable 45 seconds after observation. WAN rates expire after 60 seconds for managed modem status reads or 600 seconds for other sources. Reconnecting to MQTT does not refresh old measurements. If fresh readings appear unavailable, check that Stormwarden and Home Assistant agree on the time.

These readings do not add active incidents or events. Removing a topic from a valid inventory removes its entities.

## Alerts and troubleshooting

**Which entity should trigger an incident alert?** Trigger on **Active problem** changing from `off` to `on`. For individual transitions, use the incident event entity instead. An event received after reconnect can describe an incident that has already closed; check `observed_at` for the original time.

**Why did setup find nothing?** In Home Assistant's MQTT integration, listen to `stormwarden/inventory` (substitute your prefix). You should receive a retained version 1 inventory. Stormwarden's **Test publish** confirms the broker acknowledged a message; it does not check whether Home Assistant can read the inventory. If setup reports no compatible telemetry, the inventory arrived but contained no supported topics. The companion accepts messages up to 256 KiB and inventories of up to 512 advertised topics.

**Why is 24-hour availability unavailable?** The percentage expires two minutes after Stormwarden calculated its rolling window. It can expire independently of network severity. If all readings are unavailable, check the MQTT connection and publisher status first.

## Development and support

On Linux with Python 3.14, run `python -m pip install -r requirements_test.txt`, `python -m ruff check .`, and `python -m pytest --timeout=20`. Set `STORMWARDEN_TEST_BROKER=1` to include the reconnect test against an isolated Mosquitto broker at `127.0.0.1:1883`.

[Report an issue](https://github.com/adamcsk1/ha-stormwarden-companion/issues) with your Home Assistant and integration versions. The integration diagnostics include MQTT connection status, publisher status, and supported state and event topic counts. Leave broker credentials out of reports.

## License

[MIT](LICENSE)
