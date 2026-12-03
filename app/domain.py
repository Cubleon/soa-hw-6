import re
from dataclasses import asdict, dataclass, replace
from uuid import UUID

from app.common import EventError

IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
MAX_ORDER_LINES = 20
EVENT_FIELDS = {
    "PRODUCT_RECEIVED": {"product_id", "zone_id", "quantity", "supplier_id"},
    "PRODUCT_SHIPPED": {"product_id", "zone_id", "quantity"},
    "PRODUCT_MOVED": {"product_id", "from_zone_id", "to_zone_id", "quantity"},
    "PRODUCT_RESERVED": {"product_id", "zone_id", "quantity"},
    "PRODUCT_RELEASED": {"product_id", "zone_id", "quantity"},
    "INVENTORY_COUNTED": {"product_id", "zone_id", "counted_quantity"},
    "ORDER_CREATED": {"order_id", "items"},
    "ORDER_COMPLETED": {"order_id"},
}
COMMON_FIELDS = {"event_id", "event_type", "timestamp_us"}


def require(condition, reason, code="VALIDATION_ERROR"):
    if not condition:
        raise EventError(code, reason)


def identifier(value, field):
    require(isinstance(value, str) and IDENTIFIER.fullmatch(value), f"Invalid {field}: {value!r}")
    return value


def quantity(value, field="quantity", minimum=1):
    require(type(value) is int and value >= minimum, f"Invalid {field}: {value!r} (minimum: {minimum})")
    return value


def event_id(event):
    try:
        return UUID(event["event_id"])
    except (ValueError, TypeError, AttributeError) as exc:
        raise EventError("VALIDATION_ERROR", f"Invalid event_id: {event.get('event_id')!r}") from exc


@dataclass(frozen=True)
class Stock:
    available: int = 0
    reserved: int = 0
    order_reserved: int = 0
    supplier_id: str | None = None


@dataclass(frozen=True)
class Total:
    available: int = 0
    reserved: int = 0
    last_event_us: int = 0


@dataclass(frozen=True)
class Zone:
    capacity: int
    occupied: int = 0


@dataclass(frozen=True)
class Order:
    status: str
    items: list
    last_event_us: int


@dataclass(frozen=True)
class Change:
    product: str
    zone: str
    available: int = 0
    reserved: int = 0
    order_reserved: int = 0
    counted: int | None = None


def stock_changes(kind, event):
    product = identifier(event["product_id"], "product_id")
    if kind == "PRODUCT_MOVED":
        source = identifier(event["from_zone_id"], "from_zone_id")
        target = identifier(event["to_zone_id"], "to_zone_id")
        require(source != target, "Source and destination zones must differ")
        amount = quantity(event["quantity"])
        return [Change(product, source, available=-amount), Change(product, target, available=amount)]

    zone = identifier(event["zone_id"], "zone_id")
    if kind == "INVENTORY_COUNTED":
        return [Change(product, zone, counted=quantity(event["counted_quantity"], "counted_quantity", minimum=0))]

    amount = quantity(event["quantity"])
    available, reserved = {
        "PRODUCT_RECEIVED": (amount, 0),
        "PRODUCT_SHIPPED": (-amount, 0),
        "PRODUCT_RESERVED": (-amount, amount),
        "PRODUCT_RELEASED": (amount, -amount),
    }[kind]
    return [Change(product, zone, available=available, reserved=reserved)]


def order_changes(kind, event, order):
    if kind == "ORDER_CREATED":
        items = event["items"]
        require(items is not None and 1 <= len(items) <= MAX_ORDER_LINES,
                f"An order must contain 1 to {MAX_ORDER_LINES} lines")
        changes = []
        for item in items:
            product = identifier(item["product_id"], "items.product_id")
            zone = identifier(item["zone_id"], "items.zone_id")
            amount = quantity(item["quantity"], "items.quantity")
            changes.append(Change(product, zone, -amount, amount, amount))
        return changes, Order("CREATED", items, event["timestamp_us"])

    require(order is not None, f"Unknown order {event['order_id']}", "ORDER_NOT_FOUND")
    changes = [
        Change(item["product_id"], item["zone_id"], reserved=-item["quantity"], order_reserved=-item["quantity"])
        for item in order.items
    ]
    return changes, Order("COMPLETED", order.items, event["timestamp_us"])


def build_plan(store, event, version):
    kind = event["event_type"]
    unexpected = sorted(field for field, value in event.items()
                        if value is not None and field not in (COMMON_FIELDS | EVENT_FIELDS[kind]))
    require(not unexpected, f"Unexpected fields for {kind}: {unexpected}")
    timestamp = quantity(event["timestamp_us"], "timestamp_us")

    # V1 writers have no supplier field. V2 writers can explicitly send null.
    supplier = event["supplier_id"] if version == 2 else None
    if supplier is not None:
        identifier(supplier, "supplier_id")

    plan = {"outcome": "stale", "event": event, "schema_version": version, "supplier_id": supplier}
    order_id = None
    next_order = None
    if kind in ("ORDER_CREATED", "ORDER_COMPLETED"):
        order_id = identifier(event["order_id"], "order_id")
        order = store.order(order_id)
        if order is not None and timestamp <= order.last_event_us:
            return plan
        changes, next_order = order_changes(kind, event, order)
    else:
        changes = stock_changes(kind, event)

    totals = {product: store.total(product) for product in sorted({change.product for change in changes})}
    if any(timestamp <= total.last_event_us for total in totals.values()):
        return plan
    if next_order is not None:
        if kind == "ORDER_CREATED":
            require(order is None, f"Order {order_id} already exists", "ORDER_ALREADY_EXISTS")
        else:
            require(order.status == "CREATED", f"Order {order_id} is already {order.status}", "ORDER_NOT_OPEN")

    stocks = {}
    zones = {}
    for change in changes:
        key = (change.product, change.zone)
        previous = stocks[key] if key in stocks else store.stock(*key)
        available = previous.available + change.available if change.counted is None else change.counted
        reserved = previous.reserved + change.reserved
        order_reserved = previous.order_reserved + change.order_reserved
        require(available >= 0, f"Insufficient available stock for {key}", "INSUFFICIENT_AVAILABLE")
        require(reserved >= order_reserved >= 0, f"Insufficient reserved stock for {key}", "INSUFFICIENT_RESERVED")
        stocks[key] = Stock(available, reserved, order_reserved,
                            supplier if kind == "PRODUCT_RECEIVED" else previous.supplier_id)

        available_delta = available - previous.available
        reserved_delta = reserved - previous.reserved
        total = totals[change.product]
        totals[change.product] = Total(total.available + available_delta, total.reserved + reserved_delta, timestamp)

        zone = zones[change.zone] if change.zone in zones else store.zone(change.zone)
        zones[change.zone] = replace(zone, occupied=zone.occupied + available_delta + reserved_delta)

    for zone_id, zone in zones.items():
        require(0 <= zone.occupied <= zone.capacity,
                f"Zone {zone_id} occupancy {zone.occupied} outside 0..{zone.capacity}", "ZONE_CAPACITY")

    plan.update(
        outcome="applied",
        stocks=[{"product_id": product, "zone_id": zone, **asdict(stock)} for (product, zone), stock in stocks.items()],
        totals={product: asdict(total) for product, total in totals.items()},
        zones={zone: asdict(state) for zone, state in zones.items()},
        order=None if next_order is None else {"order_id": order_id, **asdict(next_order)},
    )
    return plan
