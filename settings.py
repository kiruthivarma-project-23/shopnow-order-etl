from pathlib import Path
import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "shopnow.excel.orders.v1"
OUTPUT_PATH = Path(os.getenv(
    "ORDER_OUTPUT_PATH",
    str(Path(__file__).resolve().parent / "output" / "orders.xlsx"),
)).resolve()

# Product name, category, and catalogue unit price in INR.
PRODUCTS = {
    "P101": ("Wireless Mouse", "Accessories", 799),
    "P102": ("USB-C Hub", "Accessories", 1499),
    "P103": ("Mechanical Keyboard", "Peripherals", 2499),
    "P104": ("Laptop Stand", "Workspace", 1199),
}

# Assumed purchase cost per unit in INR for the demo gross profit report.
UNIT_COSTS = {"P101": 500, "P102": 950, "P103": 1600, "P104": 700}
