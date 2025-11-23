# etl_job.py
import os
import logging
from urllib.parse import urljoin

import requests

# -----------------------------------------------------------------------------
# Logging configuration (no PII – only IDs and counts)
# -----------------------------------------------------------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)

# Task 3: ETL – reads active customers from our API and posts to target API.
DEFAULT_API_BASE = "http://localhost:5000"  # when running inside web container itself
API_BASE_URL = os.getenv("API_BASE_URL", DEFAULT_API_BASE)
TARGET_URL = "https://postman-echo.com/post"


def run_etl(return_summary: bool = False):
    """
    Task 3:
    - Call /customers?status=active on our own API.
    - Transform firstname + surname -> name (in payload).
    - Send each active customer as a separate POST to TARGET_URL.
    - Log successes/failures without PII.
    - If return_summary=True, returns dict with counts.
    """
    url = urljoin(API_BASE_URL, "/customers")
    logger.info("Task 3: Starting ETL (api_base=%s, target=%s).", API_BASE_URL, TARGET_URL)

    try:
        resp = requests.get(url, params={"status": "active"}, timeout=10)
        resp.raise_for_status()
    except requests.RequestException as e:
        logger.error("Task 3: Failed to fetch active customers (error=%s).", e)
        raise

    customers = resp.json()
    total = len(customers)
    logger.info("Task 3: Retrieved active customers (count=%s).", total)

    success_count = 0
    failed_count = 0

    for c in customers:
        customer_id = c.get("customer_id")

        # Transformation – add "name" field (we do NOT log its contents).
        fullname = f"{c.get('firstname', '')} {c.get('surname', '')}".strip()
        transformed = dict(c)
        transformed["name"] = fullname

        try:
            r = requests.post(TARGET_URL, json=transformed, timeout=10)
            logger.info(
                "Task 3: Sent customer to target (customer_id=%s, http_status=%s).",
                customer_id,
                r.status_code,
            )
            success_count += 1
        except requests.RequestException as e:
            logger.error(
                "Task 3: Failed to send customer to target (customer_id=%s, error=%s).",
                customer_id,
                e,
            )
            failed_count += 1

    summary = {
        "total": total,
        "success": success_count,
        "failed": failed_count,
    }
    logger.info(
        "Task 3: ETL completed (total=%s, success=%s, failed=%s).",
        total,
        success_count,
        failed_count,
    )

    if return_summary:
        return summary


if __name__ == "__main__":
    run_etl(return_summary=False)
