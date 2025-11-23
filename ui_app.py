# ui_app.py
"""
Streamlit UI for the technical task.

Covers:
- Task 1: Show that customers/orders are loaded from CSV into the DB (staging -> core)
- Task 2: Browse customers, filter by status, view customer details, create orders
- Task 3: Trigger ETL via /run-etl endpoint
- Task 4: Show order event files written by the RabbitMQ worker
- Logs: View web / worker / UI logs directly from the browser
"""

import os
import json
from pathlib import Path

import requests
import streamlit as st
import pandas as pd

# Base API URL – inside Docker, this should be http://web:5000
API_BASE_URL = os.getenv("UI_API_BASE_URL", "http://localhost:5000")
EVENT_DIR = Path(os.getenv("ORDER_EVENT_OUTPUT_DIR", "order_event_files"))


# -----------------------------------------------------------------------------
# Helpers for talking to the Flask API
# -----------------------------------------------------------------------------


def api_get(path: str, **kwargs):
    """Helper for GET requests with basic error handling."""
    url = f"{API_BASE_URL}{path}"
    try:
        resp = requests.get(url, timeout=10, **kwargs)
        resp.raise_for_status()
        return resp.json(), None
    except requests.RequestException as e:
        return None, str(e)


def api_post(path: str, json_body: dict):
    """Helper for POST requests with basic error handling."""
    url = f"{API_BASE_URL}{path}"
    try:
        resp = requests.post(url, json=json_body, timeout=10)
        # API returns JSON body on both success & error
        return resp.status_code, resp.json()
    except requests.RequestException as e:
        return None, {"error": str(e)}


# -----------------------------------------------------------------------------
# Streamlit main
# -----------------------------------------------------------------------------


def main():
    st.set_page_config(page_title="Customer & Orders Demo", layout="wide")
    st.title("Customer & Orders Demo")

    st.markdown(
        """
This UI is a thin wrapper around the Flask API and worker:

- **Task 1:** Data loaded from CSV into database (staging → core)
- **Task 2:** REST API for customers & orders
- **Task 3:** ETL that posts active customers to an external endpoint
- **Task 4:** Event-based order processing with RabbitMQ + worker
- **Logs:** View logs from web, worker, and UI services
        """
    )

    # -------------------------------------------------------------------------
    # Task 1: Data overview + Task 3: ETL trigger
    # -------------------------------------------------------------------------
    st.subheader("Task 1: Data overview & Task 3: ETL")

    customers_data, err = api_get("/customers")
    if err:
        st.error(f"Failed to fetch customers from API: {err}")
        return

    total_customers = len(customers_data)
    total_orders = sum(len(c.get("orders", [])) for c in customers_data)

    col1, col2, col3 = st.columns(3)
    col1.metric("Total customers (all statuses)", total_customers)
    col2.metric("Total orders", total_orders)

    # Task 3: ETL trigger
    with col3:
        st.markdown("**Task 3: ETL**")
        if st.button("Run ETL now"):
            status_code, resp = api_post("/run-etl", {})
            if status_code == 200:
                summary = resp.get("summary", {})
                st.success(
                    f"ETL completed: "
                    f"total={summary.get('total')}, "
                    f"success={summary.get('success')}, "
                    f"failed={summary.get('failed')}"
                )
            else:
                st.error(f"ETL failed: {resp.get('error')}")

    # -------------------------------------------------------------------------
    # Task 2: Customers & orders
    # -------------------------------------------------------------------------
    st.subheader("Task 2: Customers & orders")

    tab_list, tab_details, tab_create, tab_logs = st.tabs(
        ["Browse customers", "Customer details", "Create order", "Logs"]
    )

    # --- Tab 1: Browse customers with status filter ---
    with tab_list:
        st.markdown("### Browse customers")

        status_filter = st.selectbox(
            "Filter by status:",
            options=["all", "active", "archived"],
            index=0,
        )

        params = {}
        if status_filter in ("active", "archived"):
            params["status"] = status_filter

        filtered_data, err = api_get("/customers", params=params)
        if err:
            st.error(f"Failed to fetch customers: {err}")
        else:
            if not filtered_data:
                st.info("No customers found for this filter.")
            else:
                df = pd.DataFrame(filtered_data)
                st.dataframe(df, use_container_width=True)

    # --- Tab 2: Customer details (including orders) ---
    with tab_details:
        st.markdown("### Customer details")

        customer_id_input = st.number_input(
            "Enter a customer ID to view:",
            min_value=1,
            step=1,
        )
        if st.button("Load customer details"):
            customer, err = api_get(f"/customers/{int(customer_id_input)}")
            if err:
                st.error(f"Failed to fetch customer: {err}")
            else:
                st.markdown("#### Raw JSON response")
                st.json(customer)

                orders = customer.get("orders", [])
                st.markdown(
                    f"#### Orders for customer_id={customer.get('customer_id')}"
                )
                if orders:
                    st.dataframe(pd.DataFrame(orders), use_container_width=True)
                else:
                    st.info("This customer has no orders.")

    # --- Tab 3: Create order (Task 2 + triggers Task 4) ---
    with tab_create:
        st.markdown("### Create a new order")

        with st.form("create_order_form"):
            co_col1, co_col2, co_col3 = st.columns(3)

            customer_id = co_col1.number_input(
                "Customer ID",
                min_value=1,
                step=1,
            )
            order_date = co_col2.date_input("Order date")
            amount = co_col3.number_input(
                "Amount",
                min_value=0.0,
                step=1.0,
                format="%.2f",
            )

            submitted = st.form_submit_button("Create order")

        if submitted:
            payload = {
                "customer_id": int(customer_id),
                "date": order_date.strftime("%Y-%m-%d"),
                "amount": float(amount),
            }
            status_code, resp_json = api_post("/orders", payload)

            if status_code is None:
                st.error(f"Failed to reach API: {resp_json.get('error')}")
            elif status_code == 201:
                st.success(
                    f"Order created successfully "
                    f"(order_id={resp_json.get('order_id')}, "
                    f"customer_id={resp_json.get('customer_id')})."
                )
            else:
                st.error(
                    f"API returned error (status={status_code}): {resp_json.get('error')}"
                )

    # --- Tab 4: Logs viewer (web, worker, UI) ---
    with tab_logs:
        st.markdown("### Logs (Tasks 1–4)")

        st.write(
            "These logs come from the containers and are written into files in the project directory. "
            "They intentionally avoid any personal data; only IDs, counts, and error messages are logged."
        )

        log_files = {
            "Web / API (Tasks 1,2,3,4)": "web.log",
            "Worker (Task 4)": "worker.log",
            "UI (Streamlit)": "ui.log",
        }

        selected_label = st.selectbox("Choose log file:", list(log_files.keys()))
        selected_path = Path(log_files[selected_label])

        auto_refresh = st.checkbox("Auto-refresh every run", value=False)

        if not selected_path.exists():
            st.info(f"Log file `{selected_path}` does not exist yet. "
                    "Once the corresponding service writes logs, it will appear here.")
        else:
            try:
                # For very large logs, you could tail the last N lines; here we just show the whole file
                content = selected_path.read_text(encoding="utf-8")
                st.code(content, language="log")
            except Exception as e:
                st.error(f"Could not read log file `{selected_path}`: {e}")

        col_btn1, col_btn2 = st.columns(2)
        with col_btn1:
            if st.button("Refresh now"):
                st.rerun()
        with col_btn2:
            if auto_refresh:
                # Trigger rerun automatically
                st.rerun()

    # -------------------------------------------------------------------------
    # Task 4: Show order event files created by worker
    # -------------------------------------------------------------------------
    st.subheader("Task 4: Order event files (from RabbitMQ worker)")

    if not EVENT_DIR.exists():
        st.info(f"No event directory yet. Expected: {EVENT_DIR}")
    else:
        files = sorted(EVENT_DIR.glob("order_*.txt"))
        if not files:
            st.info("No order event files found yet. Create an order first.")
        else:
            st.write(f"Found {len(files)} event file(s) in `{EVENT_DIR}`")

            file_names = [f.name for f in files]
            selected_name = st.selectbox("Select an event file to view:", file_names)

            selected_path = EVENT_DIR / selected_name
            try:
                content = selected_path.read_text(encoding="utf-8")
                st.markdown(f"#### Contents of `{selected_name}`")
                try:
                    # Pretty-print if it's valid JSON
                    st.json(json.loads(content))
                except json.JSONDecodeError:
                    st.code(content)
            except Exception as e:
                st.error(f"Failed to read file `{selected_name}`: {e}")


if __name__ == "__main__":
    main()
