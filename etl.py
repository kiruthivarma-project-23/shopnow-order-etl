"""Python implementation of the three Airflow tasks."""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import logging
import re
from tempfile import NamedTemporaryFile
from time import monotonic
from zoneinfo import ZoneInfo

from pathlib import Path

from openpyxl import Workbook, load_workbook

from settings import BOOTSTRAP, OUTPUT_PATH, PRODUCTS, TOPIC

LOG = logging.getLogger(__name__)
BATCH_SIZE = 100
ORDER_COLUMNS = (
    "Order ID", "Customer", "Phone", "Location", "Product ID", "Product",
    "Category", "Quantity", "Unit price (INR)", "Amount (INR)",
    "Placed at (UTC)", "Kafka offset", "Payment status",
    "Payment success date (IST)", "Payment success time (IST)", "Demo refund (INR)",
)
DAILY_COLUMNS = (
    "Payment date (IST)", "Customer", "Phone", "Latest location",
    "Paid orders", "Total paid (INR)", "Last payment (IST)",
)
INDIA = ZoneInfo("Asia/Kolkata")
REJECT_COLUMNS = ("Kafka offset", "Reason")


def extract_batch():
    from confluent_kafka import Consumer, TopicPartition

    checkpoint = None
    if OUTPUT_PATH.exists():
        with_workbook = load_workbook(OUTPUT_PATH, read_only=True)
        try:
            checkpoint = with_workbook["_checkpoint"]["A2"].value
        finally:
            with_workbook.close()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "shopnow-excel-etl",
        "enable.auto.commit": False,
        "auto.offset.reset": "error",
    })
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)
        start = low if checkpoint is None else checkpoint
        if not low <= start <= high:
            raise ValueError(f"Saved offset {start} is outside Kafka range [{low}, {high}]")
        stop = min(high, start + BATCH_SIZE)
        LOG.info("EXTRACT 1 | Kafka %s partition 0 offsets [%s, %s)", TOPIC, start, stop)
        records = []
        if start < stop:
            consumer.assign([TopicPartition(TOPIC, 0, start)])
            deadline = monotonic() + 20
            while start + len(records) < stop:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("Kafka batch read timed out before the target offset")
                message = consumer.poll(min(remaining, 1))
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                if message.offset() != start + len(records):
                    raise RuntimeError("Unexpected offset gap on the demo topic")
                try:
                    payload = json.loads(message.value())
                except (TypeError, ValueError):
                    payload = None
                records.append({"offset": message.offset(), "payload": payload})
                LOG.info("EXTRACT 2 | Read offset %s", message.offset())
        LOG.info("EXTRACT 3 | Read %s event(s)", len(records))
        return {"records": records, "next_offset": stop}
    finally:
        consumer.close()


def clean_text(value, field, limit):
    if not isinstance(value, str):
        raise ValueError(f"Missing or invalid {field}")
    result = " ".join(value.split())
    if not result or len(result) > limit or any(ord(char) < 32 for char in result):
        raise ValueError(f"Missing or invalid {field}")
    return result


def clean_order(data, offset):
    if not isinstance(data, dict):
        raise ValueError("Invalid JSON order object")
    order_id = clean_text(data.get("order_id"), "order ID", 64).upper()
    if not re.fullmatch(r"[A-Z0-9-]+", order_id):
        raise ValueError("Invalid order ID")
    customer = clean_text(data.get("name"), "customer name", 100)
    location = clean_text(data.get("location"), "location", 140)
    phone = re.sub(r"[\s()-]", "", clean_text(data.get("phone"), "phone", 32))
    if not re.fullmatch(r"\+?[0-9]{10,15}", phone):
        raise ValueError("Phone must contain 10 to 15 digits")
    sku = clean_text(data.get("sku"), "product ID", 20).upper()
    if sku not in PRODUCTS:
        raise ValueError("Unknown product")
    product, category, price = PRODUCTS[sku]
    quantity_text = str(data.get("quantity")).strip()
    if not re.fullmatch(r"[1-9][0-9]?", quantity_text):
        raise ValueError("Quantity must be a whole number from 1 to 99")
    quantity = int(quantity_text)
    amount_text = str(data.get("amount")).strip()
    if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,2})?", amount_text):
        raise ValueError("Amount must have up to two decimal places")
    try:
        amount = Decimal(amount_text)
    except InvalidOperation:
        raise ValueError("Invalid amount") from None
    if amount <= 0:
        raise ValueError("Amount must be positive")
    try:
        placed_at = datetime.fromisoformat(data["placed_at"])
        if placed_at.utcoffset() is None:
            raise ValueError
        placed_at = placed_at.astimezone(timezone.utc).isoformat()
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("Invalid order timestamp") from None
    payment_status = data.get("payment_status")
    paid_at = data.get("payment_succeeded_at")
    if payment_status is None and paid_at is None:
        payment = ["UNRECORDED", None, None]
    else:
        try:
            if payment_status != "SUCCESS":
                raise ValueError
            paid = datetime.fromisoformat(paid_at)
            if paid.utcoffset() is None or paid < datetime.fromisoformat(placed_at):
                raise ValueError
            paid = paid.astimezone(INDIA)
            payment = [payment_status, paid.date().isoformat(), paid.strftime("%H:%M:%S")]
        except (TypeError, ValueError, OverflowError):
            raise ValueError("Invalid payment success status or timestamp") from None

    refund = Decimal("0")
    if payment[0] == "SUCCESS" and data.get("demo_refund") is True:
        refund = max(refund, amount - price * quantity)

    return [
        order_id, customer, phone, location, sku, product, category,
        quantity, price, float(amount), placed_at, offset, *payment, float(refund),
    ]


def transform_batch(batch):
    orders = []
    rejected = []
    seen = set()
    LOG.info("TRANSFORM 1 | Normalize names, locations, IDs and phone numbers")
    LOG.info("TRANSFORM 2 | Validate amount, quantity, product, order timestamp and payment details")
    for record in batch["records"]:
        offset = record["offset"]
        try:
            order = clean_order(record["payload"], offset)
        except ValueError as error:
            rejected.append([offset, str(error)])
            LOG.info("TRANSFORM 3 | Rejected offset %s (%s)", offset, error)
            continue
        if order[0] in seen:
            LOG.info("TRANSFORM 3 | Removed duplicate at offset %s", offset)
            continue
        seen.add(order[0])
        orders.append(order)
        LOG.info("TRANSFORM 3 | Cleaned offset %s", offset)
    LOG.info("TRANSFORM 4 | Accepted %s, rejected %s", len(orders), len(rejected))
    return {"orders": orders, "rejected": rejected, "next_offset": batch["next_offset"]}


def append_text_safe(sheet, values):
    sheet.append(values)
    for cell in sheet[sheet.max_row]:
        if isinstance(cell.value, str):
            cell.data_type = "s"


def update_daily_customers(workbook):
    sheet_name = "Daily Customers"
    if sheet_name in workbook:
        del workbook[sheet_name]
    daily = workbook.create_sheet(sheet_name, index=1)
    daily.append(DAILY_COLUMNS)
    daily.freeze_panes = "A2"

    customers = {}
    for row in workbook["Orders"].iter_rows(min_row=2, values_only=True):
        _, name, phone, location, _, _, _, _, _, amount, _, _, status, day, paid_at, refund = row
        if status != "SUCCESS":
            continue
        key = (day, phone.lstrip("+"))
        summary = customers.setdefault(key, {
            "name": name, "phone": phone, "location": location, "last_payment": paid_at,
            "count": 0, "total": Decimal("0"),
        })
        summary["count"] += 1
        summary["total"] += Decimal(str(amount)) - Decimal(str(refund or 0))
        if paid_at >= summary["last_payment"]:
            summary.update(name=name, phone=phone, location=location, last_payment=paid_at)

    for (day, _), summary in sorted(customers.items()):
        append_text_safe(daily, [
            day, summary["name"], summary["phone"], summary["location"],
            summary["count"], float(summary["total"]), summary["last_payment"],
        ])
        daily.cell(daily.max_row, 6).number_format = "#,##0.00"
    daily.auto_filter.ref = daily.dimensions
    for column, width in zip("ABCDEFG", (22, 26, 20, 28, 15, 20, 22)):
        daily.column_dimensions[column].width = width


def update_refunds(workbook):
    if "Refunds" in workbook:
        del workbook["Refunds"]
    sheet = workbook.create_sheet("Refunds", index=2)
    sheet.append((
        "Order ID", "Customer", "Phone", "Location", "Product ID", "Product", "Quantity",
        "Amount paid (INR)", "Demo refund (INR)", "Net paid (INR)",
        "Payment date (IST)", "Payment time (IST)", "Kafka offset",
    ))
    for row in workbook["Orders"].iter_rows(min_row=2, values_only=True):
        if row[0] is None or not row[15]:
            continue
        net = Decimal(str(row[9])) - Decimal(str(row[15]))
        append_text_safe(sheet, [
            *row[:6], row[7], row[9], row[15], float(net), row[13], row[14], row[11],
        ])
        for column in (8, 9, 10):
            sheet.cell(sheet.max_row, column).number_format = "#,##0.00"
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions
    for column, width in zip("ABCDEFGHIJKLM", (40, 25, 20, 24, 14, 25, 12, 22, 22, 20, 22, 22, 15)):
        sheet.column_dimensions[column].width = width


def load_batch(batch):
    exists = OUTPUT_PATH.exists()
    workbook = load_workbook(OUTPUT_PATH) if exists else Workbook()
    temporary = None
    try:
        if not exists:
            workbook.active.title = "Orders"
            workbook["Orders"].append(ORDER_COLUMNS)
            workbook.create_sheet("Rejected").append(REJECT_COLUMNS)
            checkpoint = workbook.create_sheet("_checkpoint")
            checkpoint.append(["Next offset"])
            checkpoint.sheet_state = "hidden"
            workbook["Orders"].freeze_panes = "A2"
            workbook["Rejected"].freeze_panes = "A2"

        orders = workbook["Orders"]
        rejected = workbook["Rejected"]
        checkpoint = workbook["_checkpoint"]["A2"]
        needs_upgrade = orders.max_column < len(ORDER_COLUMNS) or not {"Daily Customers", "Refunds"}.issubset(workbook.sheetnames)
        if exists and batch["next_offset"] <= checkpoint.value and not needs_upgrade:
            LOG.info("LOAD | No newer offsets. Workbook %s", OUTPUT_PATH)
            return
        if orders.max_column < len(ORDER_COLUMNS):
            had_payment_columns = orders.max_column >= 15
            for column, heading in enumerate(ORDER_COLUMNS[12:], start=13):
                orders.cell(1, column, heading)
            for index, row in enumerate(orders.iter_rows(min_row=2, values_only=True), start=2):
                if row[0] is not None and not had_payment_columns:
                    orders.cell(index, 13, "UNRECORDED")

        existing_ids = {row[0] for row in orders.iter_rows(min_row=2, values_only=True)}
        existing_rejections = {row[0] for row in rejected.iter_rows(min_row=2, values_only=True)}
        LOG.info("LOAD 1 | Compare order IDs against saved rows")
        for order in batch["orders"]:
            if order[0] in existing_ids:
                LOG.info("LOAD 2 | Skipped duplicate at offset %s", order[11])
                continue
            append_text_safe(orders, order)
            orders.cell(orders.max_row, 10).number_format = "#,##0.00"
            orders.cell(orders.max_row, 16).number_format = "#,##0.00"
            existing_ids.add(order[0])
            LOG.info("LOAD 2 | Appended offset %s", order[11])
        for rejection in batch["rejected"]:
            if rejection[0] not in existing_rejections:
                rejected.append(rejection)
                existing_rejections.add(rejection[0])

        orders.auto_filter.ref = orders.dimensions
        for column, width in {"A": 40, "B": 24, "C": 20, "D": 24, "F": 25, "K": 29,
                              "M": 20, "N": 26, "O": 26, "P": 24}.items():
            orders.column_dimensions[column].width = width
        LOG.info("LOAD 3 | Refresh daily customer details by IST date and phone")
        update_daily_customers(workbook)
        update_refunds(workbook)
        checkpoint.value = batch["next_offset"] if checkpoint.value is None else max(
            checkpoint.value, batch["next_offset"]
        )
        OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=OUTPUT_PATH.parent, suffix=".xlsx", delete=False) as file:
            temporary = OUTPUT_PATH.with_name(Path(file.name).name)
        workbook.save(temporary)
        temporary.replace(OUTPUT_PATH)
        LOG.info("LOAD 4 | Saved %s (next offset %s)", OUTPUT_PATH, checkpoint.value)
    finally:
        workbook.close()
        if temporary is not None:
            temporary.unlink(missing_ok=True)
