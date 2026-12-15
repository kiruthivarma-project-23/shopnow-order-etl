from datetime import datetime, timezone
from io import BytesIO
import json
from uuid import uuid4

from confluent_kafka import KafkaException, Producer
from flask import Flask, jsonify, render_template, request, send_file

from dashboard import dashboard_data, recent_checkout_events
from etl import clean_order
from settings import BOOTSTRAP, OUTPUT_PATH, PRODUCTS, TOPIC

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 8192


@app.get("/dashboard")
def dashboard():
    return render_template("dashboard.html", report=dashboard_data())


@app.get("/dashboard/report.xlsx")
def download_report():
    try:
        report = OUTPUT_PATH.read_bytes()
    except FileNotFoundError:
        return "Excel report is not ready yet. Wait for Airflow Load to finish.", 404
    except OSError:
        return "Excel report is temporarily unavailable. Please try again.", 503

    response = send_file(
        BytesIO(report),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True,
        download_name="orders.xlsx",
    )
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/dashboard/kafka-events")
def kafka_events():
    return jsonify(recent_checkout_events())


@app.route("/", methods=["GET", "POST"])
def order_form():
    fields = request.form
    order_id = fields.get("order_id") or f"ORD-{uuid4().hex.upper()}"
    if request.method == "POST":
        checkout_time = datetime.now(timezone.utc).isoformat(timespec="seconds")
        event = {
            **{key: fields.get(key, "") for key in ("name", "phone", "location", "sku", "quantity", "amount")},
            "order_id": order_id,
            "placed_at": checkout_time,
            "payment_status": "SUCCESS",
            "demo_refund": True,
            "event_type": "checkout_submitted",
            "payment_succeeded_at": checkout_time,
        }
        try:
            order = clean_order(event, None)
        except ValueError as error:
            return render_template("order.html", products=PRODUCTS, fields=fields,
                                   order_id=order_id, error=str(error)), 400

        delivery = []
        try:
            producer = Producer({
                "bootstrap.servers": BOOTSTRAP,
                "enable.idempotence": True,
                "message.timeout.ms": 5000,
            })
            producer.produce(TOPIC, key=order_id, value=json.dumps(event),
                             on_delivery=lambda error, message: delivery.append((error, message)))
            pending = producer.flush(6)
            if not pending and delivery and delivery[0][0] is None:
                offset = delivery[0][1].offset()
                refund = order[15]
                success = f"Demo payment successful. {order_id} queued at Kafka offset {offset}."
                if refund:
                    success += (
                        f" Demo refund: INR {refund:,.2f}. Net paid: INR {order[9] - refund:,.2f}."
                    )
                return render_template("order.html", products=PRODUCTS, fields={},
                                       order_id=f"ORD-{uuid4().hex.upper()}",
                                       success=success)
        except (KafkaException, BufferError):
            app.logger.exception("Kafka publish failed")
        return render_template(
            "order.html", products=PRODUCTS, fields=fields, order_id=order_id,
            error="Kafka did not confirm this order. You can retry with the same order ID.",
        ), 503

    return render_template("order.html", products=PRODUCTS, fields=fields, order_id=order_id)
