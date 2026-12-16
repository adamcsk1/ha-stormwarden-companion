"""Stormwarden MQTT v1 wire contract."""

import json
import re

from homeassistant.util import dt as dt_util

DOMAIN = "stormwarden_companion"
DEFAULT_PREFIX = "stormwarden"
MAX_PAYLOAD_BYTES = 256 * 1024
MAX_TOPICS = 512

# These keys are also used by the platform entity factories.
STATE_GROUPS = {
    "state/network",
    "state/incidents",
    "state/baseline",
    "state/diagnostics/tcp",
    "state/delivery",
    "state/integrations/smtp",
    "state/integrations/storage",
}
EVENT_TYPES = {
    "incidents": ["opened", "severity_changed", "closed"],
    "sim": ["started", "finished"],
    "recovery": ["started", "updated"],
    "failover": ["configured", "updated", "removed"],
    "device": ["device_event"],
    "dns/correlation": ["correlation"],
}


def topic_group(topic):
    if topic in STATE_GROUPS:
        return topic
    if re.fullmatch(r"state/probes/dns/[^/]+", topic):
        return "dns"
    if match := re.fullmatch(r"state/plugins/[^/]+/(radio|sim|recovery|wan)", topic):
        return "plugin/" + match[1]
    if topic == "events/incidents":
        return "incidents"
    match = re.fullmatch(r"events/plugins/[^/]+/(.+)", topic)
    if match and match[1] in EVENT_TYPES and match[1] != "incidents":
        return match[1]
    return None


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        at = dt_util.parse_datetime(value)
    except ValueError, OverflowError:
        return None
    return at if at and at.tzinfo else None


def valid_prefix(value: str) -> bool:
    return (
        0 < len(value.encode("utf-8")) <= 1024
        and not value.startswith("$")
        and all(value.split("/"))
        and not any(ch in value for ch in "#+\x00")
    )


def message(payload):
    try:
        if not isinstance(payload, (str, bytes)) or len(payload) > MAX_PAYLOAD_BYTES:
            return {}
        if isinstance(payload, str) and len(payload.encode()) > MAX_PAYLOAD_BYTES:
            return {}
        value = json.loads(payload)
    except ValueError, TypeError, RecursionError:
        return {}
    if (
        not isinstance(value, dict)
        or type(value.get("version")) is not int
        or value["version"] != 1
    ):
        return {}
    return value


def inventory(payload):
    """Return only literal, advertised relative topic names, in stable order."""
    data = message(payload)
    result = {}
    remaining = MAX_TOPICS
    for kind in ("state", "event"):
        key = kind + "_topics"
        topics = data.get(key)
        root = "state/" if kind == "state" else "events/"
        if (
            not isinstance(topics, list)
            or len(topics) > remaining
            or any(
                not isinstance(t, str) or not valid_prefix(t) or not t.startswith(root)
                for t in topics
            )
        ):
            raise ValueError("invalid_inventory")
        remaining -= len(topics)
        result[key] = sorted({t for t in topics if topic_group(t)})
    return result
