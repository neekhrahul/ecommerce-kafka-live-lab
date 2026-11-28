"""Turn source.sql rows (one row per order line) into one Kafka event per order.

Event shape:
    {
      <order fields>,
      "payment":    {<payment fields>} or null,
      "invoice":    {<invoice fields>} or null,
      "line_items": [{<line + product fields>}, ...]
    }

Money and other NUMERIC values stay exact decimals (5097.00 is written as 5097.00).
Timestamps and dates are written in ISO 8601.

Each message also carries one Kafka header:
    trace_id = a random UUID4 string, new for every event sent
"""

import uuid
from datetime import date, datetime

import simplejson

TRACE_ID_HEADER = "trace_id"

# Column names as returned by db/source.sql.
ORDER_FIELDS = (
    "order_id", "order_number", "order_date", "customer_name", "customer_email",
    "shipping_address", "order_status", "total_items", "order_subtotal",
    "order_discount", "order_tax", "order_total", "currency", "created_at",
)
LINE_ITEM_FIELDS = (
    "order_detail_id", "quantity", "sold_unit_price", "line_tax_rate",
    "line_subtotal", "line_tax", "line_total",
    "product_id", "sku", "product_name", "category", "current_unit_price",
    "stock_quantity", "reorder_level",
)
PAYMENT_FIELDS = (
    "payment_id", "payment_mode", "payment_gateway", "transaction_id",
    "payment_amount", "payment_status", "card_last4", "upi_vpa",
    "gateway_response", "paid_at",
)
INVOICE_FIELDS = (
    "invoice_id", "invoice_number", "invoice_date", "due_date", "billing_name",
    "billing_address", "gstin", "invoice_total", "invoice_status",
)
ALL_FIELDS = ORDER_FIELDS + LINE_ITEM_FIELDS + PAYMENT_FIELDS + INVOICE_FIELDS


def _pick(row: dict, fields: tuple) -> dict:
    return {field: row[field] for field in fields}


def check_columns(rows: list[dict]) -> None:
    """Fail early with a clear message if source.sql no longer returns a needed column."""
    if not rows:
        return
    missing = [field for field in ALL_FIELDS if field not in rows[0]]
    if missing:
        raise KeyError(f"source.sql result is missing columns: {', '.join(missing)}")


def build_events(rows: list[dict]) -> list[dict]:
    """Group line-level rows by order_id into one event per order (in row order)."""
    check_columns(rows)
    events: dict[int, dict] = {}
    seen_lines: dict[int, set] = {}

    for row in rows:
        order_id = row["order_id"]
        event = events.get(order_id)
        if event is None:
            event = _pick(row, ORDER_FIELDS)
            # Payment and invoice are order level: taken once, from the first row.
            event["payment"] = _pick(row, PAYMENT_FIELDS) if row["payment_id"] is not None else None
            event["invoice"] = _pick(row, INVOICE_FIELDS) if row["invoice_id"] is not None else None
            event["line_items"] = []
            events[order_id] = event
            seen_lines[order_id] = set()

        # Guard against repeated line rows (would happen if an order had several payments).
        if row["order_detail_id"] not in seen_lines[order_id]:
            seen_lines[order_id].add(row["order_detail_id"])
            event["line_items"].append(_pick(row, LINE_ITEM_FIELDS))

    return list(events.values())


def _json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def event_key(event: dict) -> bytes:
    """Kafka message key: order_number."""
    return event["order_number"].encode("utf-8")


def event_value(event: dict) -> bytes:
    """Kafka message value: the event as UTF-8 JSON."""
    return simplejson.dumps(event, use_decimal=True, default=_json_default, ensure_ascii=False).encode("utf-8")


def new_trace_id() -> str:
    """A new trace id (UUID4) for one event."""
    return str(uuid.uuid4())


def event_headers(trace_id: str) -> list[tuple[str, bytes]]:
    """Kafka message headers: [("trace_id", <uuid4 as UTF-8 bytes>)]."""
    return [(TRACE_ID_HEADER, trace_id.encode("utf-8"))]
