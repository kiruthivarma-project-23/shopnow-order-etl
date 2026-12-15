# ShopNow — Kafka to Excel with Airflow

Submit an order in a web form. Kafka receives it immediately. Airflow checks Kafka every five minutes and runs three Python tasks in sequence. Excel holds the cumulative report.

## Review of the supplied project

- The supplied Python producer reads order ID, customer, item and amount from the terminal, publishes JSON to the `orders` topic and reports the broker offset. The consumer writes each event to `orders.jsonl`. Its `latest` reset setting can miss already-published messages when a new group starts without a saved offset.
- The README describes a FastAPI and Google Sheets flow. The supplied scripts show a CLI producer, a JSONL consumer, Google OAuth helpers and a separate Google Sheets append test. The sample JSONL has the earlier schema with no phone or location. This project starts on a fresh topic and uses the new form schema.
- The Kafka PDF explains publishing, subscribing and offsets. The Airflow PDF explains scheduling, retries and the Astro CLI. This version uses the Apache Airflow CLI through Docker Compose so the broker, UI and scheduler can start together from one VS Code terminal. Both the UI and Airflow use a shared Docker network and the same Kafka topic.
- The original ignore file excludes Google OAuth credentials and logs. Here the output folder is ignored because it contains order data.

## Start from the VS Code terminal

Extract the project, open the `order-etl` folder in VS Code, and open the integrated PowerShell terminal. Start Docker Desktop and wait until `docker info` reports that its Linux engine is ready. The first build downloads images and dependencies.

```powershell
New-Item -ItemType Directory -Force output | Out-Null
docker compose up --build -d
docker compose ps -a
docker compose logs --tail 60 airflow
```

The `kafka-init` service exiting with code 0 is expected. Open the [order form](http://localhost:8005) and [Airflow](http://localhost:8085). The Airflow demo uses loopback-only ports and local admin access. Use fictional customer data.

## See each ETL step

| Airflow task | Python function in `etl.py` | What to look for in the task logs |
| --- | --- | --- |
| `extract` | `extract_batch()` | Kafka partition, starting and ending offsets, and one log line per message |
| `transform` | `transform_batch()` | Trim and collapse whitespace, normalize the phone, validate required fields and types, add catalogue fields, remove repeated order IDs within the batch |
| `load` | `load_batch()` | Check saved order IDs for duplicates, append clean rows and rejection reasons, save the workbook, and report the next Kafka offset |

1. Submit a fictional order, for example `  Demo    Customer  `, phone `+91 90000 12345`, location `  Chennai  `, product Wireless Mouse, quantity 1 and amount 799. Click **Pay & place order (demo)** to record a simulated successful payment. The form displays the order ID and Kafka offset after Kafka acknowledges delivery. The amount is the entered amount paid and the catalogue unit price is stored separately.
2. Allow the next scheduled run to start. In Airflow open `shopnow_order_excel` → **Graph**, choose the run, then open **Logs** for each task in order. A run that picked up your order shows your offset in the Extract log. Up to 100 events are handled per run.
3. Open `output/orders.xlsx` after Load succeeds. The `Orders` sheet contains the clean rows, payment status, and separate success date and time in IST. `Daily Customers` groups successful payments by IST date and normalized phone number. It shows the most recent customer name and location, paid order count, total INR paid, and last payment time. `Rejected` contains offsets and validation reasons. The hidden `_checkpoint` sheet stores the next Kafka offset. Close the workbook in Excel before subsequent loads so Python can replace it.
4. Submit a second order and verify that both orders appear after the next successful run. A later empty run keeps the workbook intact.

## Airflow and Kafka CLI commands

```powershell
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags unpause shopnow_order_excel
docker compose exec airflow airflow dags trigger shopnow_order_excel
docker compose exec airflow airflow dags list-runs shopnow_order_excel
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic shopnow.excel.orders.v1
docker compose logs --tail 100 airflow
docker compose stop
```

The DAG is enabled automatically on first import. Use `unpause` if it was paused. The recurring schedule is `*/5 * * * *` in Asia/Kolkata. Airflow checks at minute 00, 05, 10 and so on while running. The manual trigger is useful for an immediate demo. Restart with `docker compose up -d`; the named volumes retain Kafka and Airflow state, and Excel stays in the project folder.

## Output path and retries

- **In VS Code and File Explorer** — `<project folder>\output\orders.xlsx`
- **In the Airflow container and Load log** — `/opt/order-etl/output/orders.xlsx`
- **In Python** — `OUTPUT_PATH` in `settings.py`. The container explicitly sets `ORDER_OUTPUT_PATH` in `compose.yaml`. Keep the output under the mounted output directory if customizing the filename.

Airflow allows one active DAG run at a time. Load saves data and the offset in the same workbook and atomically replaces the previous file. A failed write leaves the old offset available for retry. Deduplication uses the normalized order ID, so customers can legitimately place multiple orders with the same phone number. A rejected record advances the offset after its reason is saved. The demo uses one Kafka partition and Airflow XCom for the small batch payload. Keep the workbook and Kafka volume together across restarts. The next Load upgrades an existing workbook in place. Earlier rows with no recorded payment keep their order data and receive the `UNRECORDED` status. Daily customer totals include successful payments with a recorded time.

If the report looks stale, first match the form's offset to the Extract log. If Load failed while the workbook was open, close it and allow the retry or trigger a new run. If Extract reports that the checkpoint is outside Kafka's retained offsets, check that the broker volume and workbook are from the same demo before proceeding.

## Dashboard

Open [ShopNow Dashboard](http://localhost:8005/dashboard) or use **View dashboard** on the order page. It reads the same `output/orders.xlsx` as Airflow and refreshes every 30 seconds. Orders appear after Load writes the workbook. Today's sales, paid orders, unique customers and top products use the payment date in IST. Total orders and recent paid orders are cumulative.

To update an existing running project, keep its `output` directory and Docker volumes. Copy `app.py`, `dashboard.py`, and the two HTML templates from this version into the existing project, then run `docker compose restart ui` in its terminal. This restarts only the UI.
