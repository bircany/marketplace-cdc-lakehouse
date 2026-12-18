import argparse
import  csv
import os
import time
from collections import defaultdict
import psycopg

RAW_DIR = "data/raw"

def read_csv(name):
    with open(f"{RAW_DIR}/{name}", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=2.0, help="saniyedeki sipariş sayısı")
    parser.add_argument("--limit", type=int, default=200, help="eklenecek sipariş sayısı")
    return parser.parse_args()

def none_if_empty(value):
    return value if value != "" else None

def group_by_order(rows):
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["order_id"]].append(row)
    return grouped


def connect():
    return psycopg.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname="marketplace",
        user="olist",
        password=os.environ.get("PGPASSWORD", "olist"),
    )

def fetch_existing_order_ids(cur):
    cur.execute("SELECT order_id FROM orders")
    return {row[0] for row in cur.fetchall()}


def select_pending_orders(orders, existing_ids, limit):
    pending = [o for o in orders if o["order_id"] not in existing_ids]
    return pending[:limit]

def insert_order(cur, order):
    cur.execute(
        "INSERT INTO orders (order_id, customer_id, order_status, order_purchase_timestamp) "
        "VALUES (%s, %s, 'created', %s)",
        (
            order["order_id"],
            order["customer_id"],
            none_if_empty(order["order_purchase_timestamp"]),
        ),
    )

def insert_items(cur, order_id, items):
    for item in items:
        cur.execute(
            "INSERT INTO order_items VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (
                order_id,
                int(item["order_item_id"]),
                item["product_id"],
                item["seller_id"],
                none_if_empty(item["shipping_limit_date"]),
                item["price"],
                item["freight_value"],
            ),
        )


def insert_payments(cur, order_id, payments):
    for payment in payments:
        cur.execute(
            "INSERT INTO order_payments VALUES (%s, %s, %s, %s, %s)",
            (
                order_id,
                int(payment["payment_sequential"]),
                payment["payment_type"],
                int(payment["payment_installments"]),
                payment["payment_value"],
            ),
        )


def update_order(cur, order):
    cur.execute(
        "UPDATE orders SET order_status=%s, order_approved_at=%s, "
        "order_delivered_carrier_date=%s, order_delivered_customer_date=%s, "
        "order_estimated_delivery_date=%s WHERE order_id=%s",
        (
            order["order_status"],
            none_if_empty(order["order_approved_at"]),
            none_if_empty(order["order_delivered_carrier_date"]),
            none_if_empty(order["order_delivered_customer_date"]),
            none_if_empty(order["order_estimated_delivery_date"]),
            order["order_id"],
        ),
    )


def create_order(conn, cur, order, items, payments):
    insert_order(cur, order)
    insert_items(cur, order["order_id"], items)
    insert_payments(cur, order["order_id"], payments)
    conn.commit()


def main():
    args = parse_args()
    delay = 1.0 / args.rate

    orders = sorted(
        read_csv("olist_orders_dataset.csv"),
        key=lambda r: r["order_purchase_timestamp"],
    )
    items_by_order = group_by_order(read_csv("olist_order_items_dataset.csv"))
    payments_by_order = group_by_order(read_csv("olist_order_payments_dataset.csv"))

    conn = connect()
    cur = conn.cursor()

    existing_ids = fetch_existing_order_ids(cur)
    pending = select_pending_orders(orders, existing_ids, args.limit)
    print(f"{len(existing_ids)} sipariş zaten var, {len(pending)} yeni sipariş eklenecek")

    for i, order in enumerate(pending, start=1):
        order_id = order["order_id"]

        create_order(conn, cur, order, items_by_order[order_id], payments_by_order[order_id])
        time.sleep(delay / 2)

        update_order(cur, order)
        conn.commit()
        time.sleep(delay / 2)

        if i % 20 == 0:
            print(f"{i} sipariş eklendi")

    cur.close()
    conn.close()
    print("Bitti")




if __name__ == "__main__":
    main()