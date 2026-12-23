"""Kafka and Event Hubs subscription strategies.

Spark's Kafka source needs exactly one of ``subscribe``, ``subscribePattern``
or ``assign``. The rules live in this Spark-free module so onboarding, bundle
tooling and the pipeline readers all accept and reject the same configuration.
"""
import json

SUBSCRIPTION_OPTIONS = ("subscribe", "subscribePattern", "assign")
EVENTHUB_NAME = "eventhub.name"
KAFKA_SOURCE_FORMATS = frozenset({"kafka", "eventhub"})

# Spark matches option names case-insensitively, so conflicts must be too.
_CANONICAL_OPTIONS = {option.lower(): option for option in SUBSCRIPTION_OPTIONS}


def _unique_topics(pairs):
    """Build the ``assign`` object, refusing topics that JSON would overwrite."""
    topics = {}
    for topic, partitions in pairs:
        if topic in topics:
            raise ValueError(f"topic {topic!r} is listed more than once")
        topics[topic] = partitions
    return topics


def _canonical_assign(value, kind):
    """Validate an ``assign`` value and return it as canonical JSON."""
    expected = (
        f"{kind}: `assign` must be a JSON object string mapping topic names to "
        f"arrays of non-negative partition numbers, for example "
        f'{{"orders":[0,1]}}'
    )
    if not isinstance(value, str):
        raise ValueError(f"{expected}; got {type(value).__name__}")
    try:
        topics = json.loads(value, object_pairs_hook=_unique_topics)
    except ValueError as exc:
        raise ValueError(f"{expected}; {exc}") from exc
    if not isinstance(topics, dict) or not topics:
        raise ValueError(f"{expected}; got {value!r}")
    for topic, partitions in topics.items():
        if not topic.strip():
            raise ValueError(f"{expected}; topic names must not be empty")
        # bool is an int subclass, so compare the type exactly.
        if not isinstance(partitions, list) or not partitions or any(
            type(partition) is not int or partition < 0 for partition in partitions
        ):
            raise ValueError(f"{expected}; invalid partitions for topic {topic!r}")
    return json.dumps(topics, sort_keys=True, separators=(",", ":"))


def _canonical_value(option, value, field, kind):
    """Validate one strategy's value and return the value Spark receives."""
    if option == "assign":
        return _canonical_assign(value, kind)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{kind}: `{field}` must be a non-empty string")
    return value


def resolve_kafka_subscription(
    source_format, source_details, reader_options=None, *, kind="source_details"
):
    """Return the one Spark subscription option selected by a source.

    ``eventhub.name`` is the backward-compatible name for ``subscribe`` on
    Event Hubs sources. ``reader_options`` may repeat the selected option with
    the same value, but cannot add or replace a strategy.

    Raises:
        ValueError: If no strategy, several strategies or an invalid value is given.
    """
    is_eventhub = source_format.lower() == "eventhub"
    selected = []
    for field, value in (source_details or {}).items():
        if value is None:
            continue
        if is_eventhub and field == EVENTHUB_NAME:
            selected.append((field, "subscribe", value))
        elif field.lower() in _CANONICAL_OPTIONS:
            selected.append((field, _CANONICAL_OPTIONS[field.lower()], value))

    allowed = ((EVENTHUB_NAME,) if is_eventhub else ()) + SUBSCRIPTION_OPTIONS
    choices = ", ".join(f"`{option}`" for option in allowed)
    if not selected:
        raise ValueError(
            f"{kind}: Kafka topic details not found; specify exactly one of {choices}"
        )
    if len(selected) > 1:
        conflicts = ", ".join(sorted(f"`{field}`" for field, _, _ in selected))
        raise ValueError(
            f"{kind}: conflicting subscription options {conflicts}; "
            f"specify exactly one of {choices}"
        )
    field, option, value = selected[0]
    value = _canonical_value(option, value, field, kind)

    for reader_field, reader_value in (reader_options or {}).items():
        reader_option = _CANONICAL_OPTIONS.get(reader_field.lower())
        if reader_option is None or reader_value is None:
            continue
        if reader_option != option or _canonical_value(
            reader_option, reader_value, reader_field, kind
        ) != value:
            raise ValueError(
                f"{kind}: reader option `{reader_field}` conflicts with `{field}`; "
                f"set the subscription only in source_details"
            )
    return {option: value}


def without_subscription_options(reader_options):
    """Return the reader options without any subscription strategy."""
    return {
        key: value
        for key, value in (reader_options or {}).items()
        if key.lower() not in _CANONICAL_OPTIONS
    }


def kafka_subscription_errors(flow, layer):
    """Return subscription errors for every Kafka source in an onboarding row.

    Covers the primary Bronze source, append flows and multi-source CDC flows.
    """
    flow_id = flow.get("data_flow_id", "<unknown>")
    sources = []
    if layer == "bronze":
        sources.append(("source_details", flow, "bronze_reader_options"))
    append_flows = flow.get(f"{layer}_append_flows")
    cdc_flows = flow.get(f"{layer}_cdc_apply_changes_flows")
    nested = (
        (f"{layer}_append_flows", append_flows),
        (
            f"{layer}_cdc_apply_changes_flows.flows",
            cdc_flows.get("flows") if isinstance(cdc_flows, dict) else None,
        ),
    )
    for name, entries in nested:
        if isinstance(entries, list):
            sources.extend(
                (f"{name}[{index}].source_details", entry, "reader_options")
                for index, entry in enumerate(entries)
                if isinstance(entry, dict)
            )

    errors = []
    for field, source, reader_field in sources:
        source_format = source.get("source_format")
        source_details = source.get("source_details")
        reader_options = source.get(reader_field)
        if (
            not isinstance(source_format, str)
            or source_format.lower() not in KAFKA_SOURCE_FORMATS
            or not isinstance(source_details, dict)
        ):
            continue
        try:
            resolve_kafka_subscription(
                source_format,
                source_details,
                reader_options if isinstance(reader_options, dict) else None,
                kind=f"flow {flow_id} {field}",
            )
        except ValueError as exc:
            errors.append(str(exc))
    return errors
