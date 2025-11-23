# worker.py
import os
import json
import time
import logging
from datetime import datetime

import pika

# -----------------------------------------------------------------------------
# Logging configuration (no PII – only IDs / filenames)
# -----------------------------------------------------------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)

OUTPUT_DIR = os.getenv("ORDER_EVENT_OUTPUT_DIR", "order_event_files")


# -----------------------------------------------------------------------------
# Task 4: RabbitMQ worker – consumes 'order.created' and writes files
# -----------------------------------------------------------------------------


def ensure_output_dir() -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)


def process_message(ch, method, properties, body: bytes) -> None:
    """
    Task 4:
    Callback for 'order.created' messages.
    Writes one text file per event. No PII in logs; we only log IDs and filenames.
    """
    try:
        payload = json.loads(body.decode("utf-8"))
    except json.JSONDecodeError:
        logger.error("Task 4: Received invalid JSON message, discarding.")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    order_id = payload.get("order_id")
    customer_id = payload.get("customer_id")

    ensure_output_dir()

    timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    filename = f"order_{order_id}_{timestamp}.txt"
    path = os.path.join(OUTPUT_DIR, filename)

    try:
        with open(path, "w", encoding="utf-8") as f:
            # File contents can include full payload; that's part of the task.
            f.write(json.dumps(payload, indent=2))

        logger.info(
            "Task 4: Wrote event file (order_id=%s, customer_id=%s, file=%s).",
            order_id,
            customer_id,
            filename,
        )
    except Exception as e:
        logger.error(
            "Task 4: Failed to write event file (order_id=%s, customer_id=%s, file=%s, error=%s).",
            order_id,
            customer_id,
            filename,
            e,
        )

    ch.basic_ack(delivery_tag=method.delivery_tag)


def run_worker() -> None:
    amqp_url = os.getenv("AMQP_URL", "amqp://guest:guest@rabbitmq:5672/")
    params = pika.URLParameters(amqp_url)

    while True:
        try:
            logger.info("Task 4: Worker connecting to RabbitMQ (url=%s).", amqp_url)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()

            exchange_name = "orders"
            queue_name = "order_created"
            routing_key = "order.created"

            channel.exchange_declare(
                exchange=exchange_name, exchange_type="direct", durable=True
            )
            channel.queue_declare(queue=queue_name, durable=True)
            channel.queue_bind(
                queue=queue_name, exchange=exchange_name, routing_key=routing_key
            )

            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=queue_name, on_message_callback=process_message)

            logger.info(
                "Task 4: Worker is now listening (exchange=%s, queue=%s, routing_key=%s).",
                exchange_name,
                queue_name,
                routing_key,
            )
            channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as e:
            logger.error("Task 4: RabbitMQ connection error: %s. Retrying in 5 seconds...", e)
            time.sleep(5)
        except KeyboardInterrupt:
            logger.info("Task 4: Worker interrupted, shutting down.")
            try:
                connection.close()
            except Exception:
                pass
            break
        except Exception as e:
            logger.error("Task 4: Unexpected worker error: %s. Retrying in 5 seconds...", e)
            time.sleep(5)


if __name__ == "__main__":
    run_worker()
