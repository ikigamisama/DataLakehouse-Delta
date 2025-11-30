from pyspark.sql import SparkSession
from delta.pip_utils import configure_spark_with_delta_pip
from synthetic_data_crafter import SyntheticDataCrafter
from datetime import datetime, timezone, timedelta
import os
import json
import random

timestamp_now = datetime.now(timezone.utc)
date_str = timestamp_now.strftime('%Y%m%d')


def generate_sample_data():

    SCHEMA = {
        'orders': [
            {
                "label": 'order_id',
                "key_label": "character_sequence",
                "group": "advanced",
                "options": {"format": "ORD-#####-#####"}
            },
            {
                "label": 'customer_id',
                "key_label": "character_sequence",
                "group": "advanced",
                "options": {"format": "CUST-#####"}
            },
            {
                "label": 'order_date',
                "key_label": "lambda",
                "group": "advanced",
                "options": {'func': lambda: (timestamp_now - timedelta(minutes=random.randint(0, 2880))).isoformat()}
            },
            {
                "label": 'total_amount',
                "key_label": "money",
                "group": "commerce",
                "options": {"min": 10, "max": 1000, "currency": ""}
            },
            {
                "label": "status",
                "key_label": "custom_list",
                "group": "basic",
                "options": {"custom_format": "pending,confirmed,shipped,delivered,cancelled"}
            },
            {
                "label": "payment_method",
                "key_label": "custom_list",
                "group": "basic",
                "options": {"custom_format": "credit_card,debit_card,paypal,bank_transfer"}
            },
            {
                "label": "shipping_address",
                "key_label": "hospital_street_address",
                "group": "health",
                "options": {}
            },
            {
                "label": 'created_at',
                "key_label": "lambda",
                "group": "advanced",
                "options": {'func': lambda: timestamp_now.isoformat()}
            },

        ],
        'customers': [
            {
                "label": 'customer_id',
                "key_label": "character_sequence",
                "group": "advanced",
                "options": {"format": "CUST-#####"}
            },
            {
                "label": "first_name",
                "key_label": "first_name",
                "group": "personal",
                "options": {}
            },
            {
                "label": "last_name",
                "key_label": "last_name",
                "group": "personal",
                "options": {}
            },
            {
                "label": "email",
                "key_label": "email_address",
                "group": "it",
                "options": {}
            },
            {
                "label": "phone",
                "key_label": "phone",
                "group": "location",
                "options": {'format': '+639#########'}
            },
            {
                "label": "registration_date",
                "key_label": "datetime",
                "group": "basic",
                "options": {'from_date': '01/01/2020'}
            },
            {
                "label": "country",
                "key_label": "country",
                "group": "location",
                "options": {}
            },
            {
                "label": "city",
                "key_label": "city",
                "group": "location",
                "options": {}
            },
            {
                "label": "created_at",
                "key_label": "current_timestamp",
                "group": "basic",
                "options": {'format': "%Y-%m-%dT%H:%M:%S"}
            },
        ],
        'products': [
            {
                "label": 'product_id',
                "key_label": "character_sequence",
                "group": "advanced",
                "options": {"format": "PROD-#####"}
            },
            {
                "label": 'product_name',
                "key_label": "product_name",
                "group": "commerce",
                "options": {}
            },
            {
                "label": 'category',
                "key_label": "product_category",
                "group": "commerce",
                "options": {}
            },
            {
                "label": 'price',
                "key_label": "money",
                "group": "commerce",
                "options": {"min": 5, "max": 1000, "currency": ""}
            },
            {
                "label": 'stock_quantity',
                "key_label": "number",
                "group": "basic",
                "options": {"min": 0, "max": 100}
            },
            {
                "label": 'supplier',
                "key_label": "fake_company_name",
                "group": "personal",
                "options": {}
            },
            {
                "label": "created_at",
                "key_label": "current_timestamp",
                "group": "basic",
                "options": {'format': "%Y-%m-%dT%H:%M:%S"}
            },
        ],
    }

    orders = SyntheticDataCrafter(SCHEMA['orders']).many(
        random.randint(5000, 50000)).data
    customers = SyntheticDataCrafter(SCHEMA['customers']).many(
        random.randint(500, 5000)).data
    products = SyntheticDataCrafter(SCHEMA['products']).many(
        random.randint(100, 500)).data

    data_dir = '/opt/airflow/data/raw'
    os.makedirs(data_dir, exist_ok=True)

    with open(f'{data_dir}/orders_{date_str}.json', 'w') as f:
        json.dump(orders, f, indent=2)

    with open(f'{data_dir}/customers_{date_str}.json', 'w') as f:
        json.dump(customers, f, indent=2)

    with open(f'{data_dir}/products_{date_str}.json', 'w') as f:
        json.dump(products, f, indent=2)

    print(
        f"Generated {len(orders)} orders, {len(customers)} customers, {len(products)} products")
    return {'orders': len(orders), 'customers': len(customers), 'products': len(products)}
