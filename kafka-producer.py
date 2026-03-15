import pandas as pd
import json
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
import time

KAFKA_BROKER = "host.docker.internal:9092"
TOPIC_NAME = "restaurant_orders"
DATA_FILE = "updated_file.csv"  # replace with your CSV path

def parse_items(items_str):
    if pd.isna(items_str):
        return []
    items = []
    for part in items_str.split(","):
        if " x " in part:
            qty, name = part.split(" x ", 1)
            items.append({
                "item_name": name.strip(),
                "quantity": int(qty.strip())
            })
        else:
            # fallback if parsing fails
            items.append({"item_name": part.strip(), "quantity": 1})
    return items


def safe_value(val):
    """Convert NaN or missing values to None for JSON"""
    if pd.isna(val):
        return None
    return val

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5
)



df = pd.read_csv("updated_file.csv")


for idx, row in df.iterrows():
    try:
        # ---- 1. Parse Event Time ----
        raw_time = row["Order Placed At"]

        if pd.isna(raw_time) or not isinstance(raw_time, str):
            # fallback if missing or invalid
            event_time = datetime.now(timezone.utc)
        else:
            try:
                event_time = datetime.strptime(
                    raw_time.strip(), "%I:%M %p, %B %d %Y"
                )
            except ValueError:
                # fallback if format is unexpected
                event_time = datetime.now(timezone.utc)

        ingestion_time = datetime.now(timezone.utc)

        # convert to ISO 8601 strings
        event_time_str = event_time.isoformat()
        ingestion_time_str = ingestion_time.isoformat()

        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "ORDER_EVENT",

            # timestamps
            "event_time": event_time_str,         # Timestamp when the order was placed
            "ingestion_time": ingestion_time_str,

            # identifiers
            "order_id": row["Order ID"],  # Unique identifier for each order
            "restaurant_id": row["Restaurant ID"],        # Unique ID assigned to each restaurant
            "restaurant_name": row["Restaurant name"],    # Name of the restaurant (e.g., Swaad, Aura Pizzas, Dilli Burger Adda)
            "subzone": row["Subzone"],    # Location subzone of the restaurant
            "city": row["City"],          # City where the restaurant is located
            "customer_id": row["Customer ID"],            # Hashed identifier for customer privacy

            # order details
            "order_status": safe_value(row["Order Status"]),          # Status of the order (Delivered, Canceled, Rejected, In Progress)
            "delivery": safe_value(row["Delivery"]),                  # Mode of delivery (Zomato Delivery, Self Pickup, etc.)
            "distance_km": safe_value(row["Distance"]),               # Distance between restaurant and customer (e.g., <1km, 2km, 5km)
            "items_in_order": parse_items(row["Items in order"]),      # List of food items ordered
            "instructions": safe_value(row["Instructions"]),          # Special instructions from the customer

            # pricing
            "bill_subtotal": row["Bill subtotal"],        # Total cost before discounts
            "packaging_charges": safe_value(row["Packaging charges"]),        # Additional packaging fees
            "discount_construct": safe_value(row["Discount construct"]),      # Discounts
            "restaurant_discount_promo": safe_value(row["Restaurant discount (Promo)"]),  # Discounts provided by restaurant promos 
            "restaurant_discount_other": safe_value(row["Restaurant discount (Flat offs, Freebies & others)"]), # Additional discounts
            "gold_discount": safe_value(row["Gold discount"]),        # Zomato Gold membership discount
            "brand_pack_discount": safe_value(row["Brand pack discount"]),    # Discount for branded packaging
            "total": row["Total"],              # Final bill amount after all discounts

            # outcomes
            "rating": safe_value(row["Rating"]),        # Customer rating (1 to 5)
            "review": safe_value(row["Review"]),        # Text reviews given by customers
            "cancellation_reason": safe_value(row["Cancellation / Rejection reason"]),            # Reason for order cancellation or rejection
            "restaurant_compensation": safe_value(row["Restaurant compensation (Cancellation)"]), # Refund amount for canceled orders
            "restaurant_penalty": safe_value(row["Restaurant penalty (Rejection)"]),              # Penalty applied for rejected orders

            # timing metrics
            "kpt_duration_minutes": safe_value(row["KPT duration (minutes)"]),          # Kitchen Preparation Time (order preparation duration)
            "rider_wait_time_minutes": safe_value(row["Rider wait time (minutes)"]),    # Time the rider had to wait before picking up the order
            "order_ready_marked": safe_value(row["Order Ready Marked"]),                # Whether the order was marked ready correctly

            # support
            "customer_complaint_tag": safe_value(row["Customer complaint tag"])         # Any complaints registered by customers
        }

        producer.send(TOPIC_NAME, event)
        print(f"Sent event {idx+1}: {event['order_id']} at {event_time_str}")


    except Exception as e:
        print(f"Error processing row {idx}: {e}")

