# app.py
import os
import csv
import json
import logging
from datetime import datetime

from flask import Flask, request, jsonify
from flask_sqlalchemy import SQLAlchemy
import pika

# -----------------------------------------------------------------------------
# Logging configuration (no PII in logs)
# -----------------------------------------------------------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)

db = SQLAlchemy()


# -----------------------------------------------------------------------------
# Task 1: Data models (core + staging)
# -----------------------------------------------------------------------------


class Customer(db.Model):
    """
    Core customer table – used by API and application logic.
    """
    __tablename__ = "customers"

    customer_id = db.Column(db.Integer, primary_key=True)
    firstname = db.Column(db.String(100), nullable=False)
    surname = db.Column(db.String(100), nullable=False)
    email = db.Column(db.String(255), nullable=False)
    address = db.Column(db.String(255), nullable=False)
    zip_code = db.Column(db.String(50), nullable=False)
    region = db.Column(db.String(100), nullable=False)
    status = db.Column(db.String(20), nullable=False)  # active / archived

    orders = db.relationship("Order", backref="customer", lazy=True)

    def to_dict(self, include_orders: bool = False) -> dict:
        """
        NOTE: This returns PII for API responses; code must NOT log this dict.
        """
        data = {
            "customer_id": self.customer_id,
            "firstname": self.firstname,
            "surname": self.surname,
            "email": self.email,
            "address": self.address,
            "zip_code": self.zip_code,
            "region": self.region,
            "status": self.status,
        }
        if include_orders:
            data["orders"] = [o.to_dict() for o in self.orders]
        return data


class Order(db.Model):
    """
    Core order table – used by API and application logic.
    """
    __tablename__ = "orders"

    order_id = db.Column(db.Integer, primary_key=True)
    date = db.Column(db.Date, nullable=False)
    customer_id = db.Column(db.Integer, db.ForeignKey("customers.customer_id"), nullable=False)
    amount = db.Column(db.Float, nullable=False)

    def to_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "date": self.date.isoformat(),
            "customer_id": self.customer_id,
            "amount": self.amount,
        }


class StagingCustomer(db.Model):
    """
    Staging table for raw customer CSV data.
    PII is stored here but NEVER logged. Logs only IDs / counts.
    """
    __tablename__ = "staging_customers"

    id = db.Column(db.Integer, primary_key=True)
    raw_customer_id = db.Column(db.String(50), nullable=False)
    firstname = db.Column(db.String(100), nullable=True)
    surname = db.Column(db.String(100), nullable=True)
    email = db.Column(db.String(255), nullable=True)
    address = db.Column(db.String(255), nullable=True)
    zip_code = db.Column(db.String(50), nullable=True)
    region = db.Column(db.String(100), nullable=True)
    status = db.Column(db.String(20), nullable=True)
    loaded_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


class StagingOrder(db.Model):
    """
    Staging table for raw order CSV data.
    """
    __tablename__ = "staging_orders"

    id = db.Column(db.Integer, primary_key=True)
    raw_order_id = db.Column(db.String(50), nullable=False)
    raw_date = db.Column(db.String(50), nullable=False)
    raw_customer_id = db.Column(db.String(50), nullable=False)
    raw_amount = db.Column(db.String(50), nullable=False)
    loaded_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)


# -----------------------------------------------------------------------------
# Task 4: RabbitMQ publisher helper (no PII logged)
# -----------------------------------------------------------------------------


def publish_order_created(order_dict: dict) -> None:
    """
    Publish an 'order.created' event to RabbitMQ.
    Only logs non-PII (order_id, customer_id).
    """
    amqp_url = os.getenv("AMQP_URL", "amqp://guest:guest@rabbitmq:5672/")
    params = pika.URLParameters(amqp_url)

    order_id = order_dict.get("order_id")
    customer_id = order_dict.get("customer_id")

    try:
        connection = pika.BlockingConnection(params)
        channel = connection.channel()

        exchange_name = "orders"
        routing_key = "order.created"

        channel.exchange_declare(
            exchange=exchange_name, exchange_type="direct", durable=True
        )

        body = json.dumps(order_dict).encode("utf-8")

        channel.basic_publish(
            exchange=exchange_name,
            routing_key=routing_key,
            body=body,
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,  # persistent
            ),
        )

        logger.info(
            "Task 4: Published order.created event (order_id=%s, customer_id=%s)",
            order_id,
            customer_id,
        )
    except Exception as e:
        logger.error(
            "Task 4: Failed to publish order.created event (order_id=%s, customer_id=%s, error=%s)",
            order_id,
            customer_id,
            e,
        )
        raise
    finally:
        try:
            connection.close()
        except Exception:
            pass


# -----------------------------------------------------------------------------
# Flask app factory + bootstrap (Task 1: CSV -> staging -> core)
# -----------------------------------------------------------------------------


def create_app() -> Flask:
    app = Flask(__name__)

    # Database: use SQLite file in project root by default
    app.config["SQLALCHEMY_DATABASE_URI"] = os.getenv(
        "DATABASE_URL", "sqlite:///app.db"
    )
    app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False

    db.init_app(app)

    with app.app_context():
        _bootstrap_database_if_needed(app)

    _register_routes(app)
    return app


def _bootstrap_database_if_needed(app: Flask) -> None:
    """
    Task 1:
    - Create all tables (core + staging) if DB does not exist.
    - Load CSV files into staging tables.
    - Load from staging into core tables.
    """
    uri = app.config["SQLALCHEMY_DATABASE_URI"]
    db_path = None
    if uri.startswith("sqlite:///"):
        db_path = uri.replace("sqlite:///", "", 1)

    first_time = db_path is not None and not os.path.exists(db_path)

    db.create_all()

    if first_time:
        logger.info("Task 1: Database not found, starting initial CSV load into staging.")
        try:
            seed_from_csv("customers.csv", "orders.csv")
            logger.info("Task 1: Initial CSV seeding completed successfully.")
        except Exception as e:
            logger.error("Task 1: Initial CSV seeding failed: %s", e)
    else:
        logger.info("Task 1: Database already exists, skipping initial seeding.")


def seed_from_csv(customers_path: str, orders_path: str) -> None:
    """
    Task 1:
    - Load CSV rows into staging tables.
    - Then load core tables from staging.
    Logging is detailed but does NOT include PII (only row counts / IDs).
    """
    # Clear existing staging data to keep this idempotent for initial load
    deleted_cust = StagingCustomer.query.delete()
    deleted_ord = StagingOrder.query.delete()
    db.session.commit()
    logger.info(
        "Task 1: Cleared existing staging data "
        "(staging_customers_deleted=%s, staging_orders_deleted=%s)",
        deleted_cust,
        deleted_ord,
    )

    # --- Load customers into staging ---
    customer_rows = 0
    with open(customers_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sc = StagingCustomer(
                raw_customer_id=row["customer_id"],
                firstname=row.get("firstname"),
                surname=row.get("surname"),
                email=row.get("email"),
                address=row.get("address"),
                zip_code=row.get("zip_code"),
                region=row.get("region"),
                status=row.get("status"),
            )
            db.session.add(sc)
            customer_rows += 1

    # --- Load orders into staging ---
    order_rows = 0
    with open(orders_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            so = StagingOrder(
                raw_order_id=row["order_id"],
                raw_date=row["date"],
                raw_customer_id=row["customer_id"],
                raw_amount=row["amount"],
            )
            db.session.add(so)
            order_rows += 1

    db.session.commit()
    logger.info(
        "Task 1: Loaded CSV data into staging tables "
        "(staging_customers_rows=%s, staging_orders_rows=%s)",
        customer_rows,
        order_rows,
    )

    # --- Now transform + load into core tables ---
    load_core_from_staging()


def load_core_from_staging() -> None:
    """
    Task 1:
    Transform and load from staging tables into core Customer/Order tables.
    All logs use counts / IDs only (no PII).
    """
    # Load customers from staging
    staging_customers = StagingCustomer.query.all()
    created_customers = 0
    skipped_customers = 0

    for sc in staging_customers:
        try:
            customer_id = int(sc.raw_customer_id)
        except ValueError:
            skipped_customers += 1
            logger.warning(
                "Task 1: Skipping staging customer due to invalid customer_id format."
            )
            continue

        existing = Customer.query.get(customer_id)
        if existing:
            skipped_customers += 1
            continue

        customer = Customer(
            customer_id=customer_id,
            firstname=sc.firstname or "",
            surname=sc.surname or "",
            email=sc.email or "",
            address=sc.address or "",
            zip_code=sc.zip_code or "",
            region=sc.region or "",
            status=sc.status or "active",
        )
        db.session.add(customer)
        created_customers += 1

    db.session.commit()
    logger.info(
        "Task 1: Loaded core customers from staging "
        "(created=%s, skipped=%s, total_staging=%s)",
        created_customers,
        skipped_customers,
        len(staging_customers),
    )

    # Load orders from staging
    staging_orders = StagingOrder.query.all()
    created_orders = 0
    skipped_orders = 0

    for so in staging_orders:
        try:
            order_id = int(so.raw_order_id)
            customer_id = int(so.raw_customer_id)
            date = datetime.strptime(so.raw_date, "%Y-%m-%d").date()
            amount = float(so.raw_amount)
        except ValueError:
            skipped_orders += 1
            logger.warning(
                "Task 1: Skipping staging order due to parse error (order_id raw=%s).",
                so.raw_order_id,
            )
            continue

        # Enforce FK: only load orders for existing customers
        if not Customer.query.get(customer_id):
            skipped_orders += 1
            logger.warning(
                "Task 1: Skipping order because customer does not exist "
                "(order_id=%s, customer_id=%s).",
                order_id,
                customer_id,
            )
            continue

        if Order.query.get(order_id):
            skipped_orders += 1
            continue

        order = Order(
            order_id=order_id,
            date=date,
            customer_id=customer_id,
            amount=amount,
        )
        db.session.add(order)
        created_orders += 1

    db.session.commit()
    logger.info(
        "Task 1: Loaded core orders from staging "
        "(created=%s, skipped=%s, total_staging=%s)",
        created_orders,
        skipped_orders,
        len(staging_orders),
    )


# -----------------------------------------------------------------------------
# Task 2 & 3 & 4: REST API endpoints
# -----------------------------------------------------------------------------


def _register_routes(app: Flask) -> None:
    @app.route("/health", methods=["GET"])
    def health():
        return {"status": "ok"}, 200

    @app.route("/customers", methods=["GET"])
    def get_customers():
        """
        Task 2:
        - GET /customers
        - Optional query param: ?status=active|archived
        Returns customers + their orders.
        """
        status = request.args.get("status")
        query = Customer.query
        if status in ("active", "archived"):
            query = query.filter_by(status=status)

        customers = query.all()
        logger.info(
            "Task 2: GET /customers called (status_filter=%s, result_count=%s)",
            status,
            len(customers),
        )
        return jsonify([c.to_dict(include_orders=True) for c in customers])

    @app.route("/customers/<int:customer_id>", methods=["GET"])
    def get_customer(customer_id: int):
        """
        Task 2:
        - GET /customers/<customer_id>
        """
        customer = Customer.query.get_or_404(customer_id)
        logger.info(
            "Task 2: GET /customers/%s called (found=True)", customer_id
        )
        return jsonify(customer.to_dict(include_orders=True))

    @app.route("/orders", methods=["POST"])
    def create_order():
        """
        Task 2 + Task 4:
        - Create a new order.
        - Publish RabbitMQ 'order.created' event on success.
        """
        data = request.get_json(silent=True) or {}
        required_fields = ["customer_id", "date", "amount"]

        for field in required_fields:
            if field not in data:
                logger.warning(
                    "Task 2: POST /orders missing field (field=%s).", field
                )
                return jsonify({"error": f"Missing field '{field}'"}), 400

        try:
            customer_id = int(data["customer_id"])
        except (ValueError, TypeError):
            logger.warning(
                "Task 2: POST /orders invalid customer_id format."
            )
            return jsonify({"error": "Invalid customer_id"}), 400

        customer = Customer.query.get(customer_id)
        if not customer:
            logger.warning(
                "Task 2: POST /orders customer not found (customer_id=%s).",
                customer_id,
            )
            return jsonify({"error": "Customer not found"}), 404

        try:
            order_date = datetime.strptime(data["date"], "%Y-%m-%d").date()
        except ValueError:
            logger.warning(
                "Task 2: POST /orders invalid date format (customer_id=%s).",
                customer_id,
            )
            return jsonify({"error": "Invalid date format, expected YYYY-MM-DD"}), 400

        try:
            amount = float(data["amount"])
        except (ValueError, TypeError):
            logger.warning(
                "Task 2: POST /orders invalid amount format (customer_id=%s).",
                customer_id,
            )
            return jsonify({"error": "Invalid amount"}), 400

        # Create order
        order = Order(
            date=order_date,
            customer_id=customer_id,
            amount=amount,
        )
        db.session.add(order)
        db.session.commit()

        order_dict = order.to_dict()
        logger.info(
            "Task 2: Created order (order_id=%s, customer_id=%s).",
            order.order_id,
            customer_id,
        )

        # Task 4: publish event to RabbitMQ (non-fatal if fails)
        try:
            publish_order_created(order_dict)
        except Exception:
            # Already logged inside publish_order_created; do not fail the API
            pass

        return jsonify(order_dict), 201

    @app.route("/run-etl", methods=["POST"])
    def run_etl_endpoint():
        """
        Task 3:
        - Run ETL job on demand (used by UI button).
        """
        from etl_job import run_etl  # local import to avoid cycles

        logger.info("Task 3: /run-etl endpoint called.")
        try:
            summary = run_etl(return_summary=True)
            return jsonify(
                {
                    "message": "ETL completed",
                    "summary": summary,
                }
            ), 200
        except Exception as e:
            logger.error("Task 3: /run-etl failed: %s", e)
            return jsonify({"error": "ETL failed"}), 500



# Global app for Flask CLI / Docker
app = create_app()

if __name__ == "__main__":
    app.run(host="0.0.0.0", debug=True)
