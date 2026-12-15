"""Read the Excel report written by Airflow."""
from collections import Counter
from datetime import datetime, timedelta
import json
from time import monotonic
from decimal import Decimal
from zipfile import BadZipFile
from zoneinfo import ZoneInfo

from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException

from settings import BOOTSTRAP, OUTPUT_PATH, TOPIC, UNIT_COSTS

INDIA = ZoneInfo("Asia/Kolkata")


def dashboard_data():
    day = datetime.now(INDIA).date()
    today = day.isoformat()
    try:
        workbook = load_workbook(OUTPUT_PATH, read_only=True, data_only=True)
    except FileNotFoundError:
        return {"state": "waiting", "today": today}
    except (OSError, BadZipFile, InvalidFileException):
        return {"state": "unavailable", "today": today}

    try:
        orders = [row for row in workbook["Orders"].iter_rows(min_row=2, values_only=True) if row[0]]
        paid = [row for row in orders if len(row) >= 15 and row[12] == "SUCCESS"]
        refunds = {row[0]: Decimal(str(row[15] or 0)) if len(row) > 15 else Decimal("0") for row in paid}
        paid_today = [row for row in paid if row[13] == today]
        products = Counter()
        for row in paid_today:
            products[row[5]] += row[7]
        top_products = products.most_common(5)
        peak = top_products[0][1] if top_products else 1
        recent = sorted(paid, key=lambda row: (row[13], row[14], row[11]), reverse=True)[:10]
        trend = {(day - timedelta(days=days)).isoformat(): [Decimal("0"), Decimal("0")]
                 for days in range(6, -1, -1)}
        for row in paid:
            if row[13] not in trend:
                continue
            net = Decimal(str(row[9])) - refunds[row[0]]
            trend[row[13]][0] += net
            trend[row[13]][1] += net - UNIT_COSTS[row[4]] * row[7]
        scale = max(1, *(abs(value) for totals in trend.values() for value in totals))
        refunded = sorted(
            (row for row in paid if refunds[row[0]] > 0),
            key=lambda row: (row[13], row[14], row[11]), reverse=True,
        )
        return {
            "state": "ready",
            "today": today,
            "order_count": len(orders),
            "paid_today": len(paid_today),
            "customers_today": len({row[2].lstrip("+") for row in paid_today}),
            "revenue_today": trend[today][0],
            "profit_today": trend[today][1],
            "refund_today": sum((refunds[row[0]] for row in paid_today), Decimal("0")),
            "trend": [(date, revenue, profit, int(abs(revenue) * 100 / scale),
                       int(abs(profit) * 100 / scale))
                      for date, (revenue, profit) in trend.items()],
            "refunded": refunded,
            "products": [(name, count, round(100 * count / peak)) for name, count in top_products],
            "recent": recent,
            "refunds": refunds,
        }
    finally:
        workbook.close()


def recent_checkout_events():
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "shopnow-dashboard-preview",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=2)
        if low == high:
            return {"state": "ready", "events": []}
        consumer.assign([TopicPartition(TOPIC, 0, max(low, high - 15))])
        deadline = monotonic() + 2
        events = []
        while monotonic() < deadline:
            message = consumer.poll(max(0, deadline - monotonic()))
            if message is None:
                break
            if message.error():
                return {"state": "unavailable", "events": events}
            offset = message.offset()
            if offset >= high:
                break
            try:
                data = json.loads(message.value())
                if isinstance(data, dict) and isinstance(data.get("order_id"), str):
                    timestamp = datetime.fromisoformat(data["placed_at"]).astimezone(INDIA)
                    events.append({
                        "time": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                        "order_id": data["order_id"],
                        "action": "Checkout submitted" if data.get("event_type") == "checkout_submitted"
                                  else "Order published",
                        "partition": message.partition(),
                        "offset": offset,
                    })
            except (KeyError, TypeError, ValueError, OverflowError):
                pass
            if offset + 1 >= high:
                break
        return {"state": "ready", "events": events}
    except KafkaException:
        return {"state": "unavailable", "events": []}
    finally:
        consumer.close()
