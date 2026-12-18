TABLES = {
    "orders": {
        "keys": ["order_id"],
        "ddl": (
            "order_id STRING, customer_id STRING, order_status STRING, "
            "order_purchase_timestamp BIGINT, order_approved_at BIGINT, "
            "order_delivered_carrier_date BIGINT, "
            "order_delivered_customer_date BIGINT, "
            "order_estimated_delivery_date BIGINT"
        ),
        "timestamps": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    },
    "order_items": {
        "keys": ["order_id", "order_item_id"],
        "ddl": (
            "order_id STRING, order_item_id BIGINT, product_id STRING, "
            "seller_id STRING, shipping_limit_date BIGINT, "
            "price DOUBLE, freight_value DOUBLE"
        ),
        "timestamps": ["shipping_limit_date"],
    },
    "order_payments": {
        "keys": ["order_id", "payment_sequential"],
        "ddl": (
            "order_id STRING, payment_sequential BIGINT, payment_type STRING, "
            "payment_installments BIGINT, payment_value DOUBLE"
        ),
        "timestamps": [],
    },
    "sellers": {
        "keys": ["seller_id"],
        "ddl": "seller_id STRING, seller_city STRING, seller_state STRING",
        "timestamps": [],
    },
}