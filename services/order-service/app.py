# Order Service - FastAPI Application

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import sqlite3
import uvicorn
import requests
import json
from typing import List, Optional
import logging
from datetime import datetime
import asyncio
from kafka import KafkaProducer
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Order Service",
    description="Microservice for managing orders",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://localhost:8001")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Pydantic models
class OrderItem(BaseModel):
    product_id: int
    quantity: int

class Order(BaseModel):
    id: Optional[int] = None
    customer_name: str
    customer_email: str
    items: List[OrderItem]
    total_amount: Optional[float] = None
    status: Optional[str] = "pending"
    created_at: Optional[str] = None

class Invoice(BaseModel):
    order_id: int
    customer_name: str
    customer_email: str
    items: List[dict]
    total_amount: float
    invoice_date: str

# Database initialization
def init_db():
    conn = sqlite3.connect('orders.db')
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_name TEXT NOT NULL,
            customer_email TEXT NOT NULL,
            total_amount REAL NOT NULL,
            status TEXT DEFAULT 'pending',
            created_at TEXT NOT NULL
        )
    ''')
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS order_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL,
            product_id INTEGER NOT NULL,
            quantity INTEGER NOT NULL,
            price REAL NOT NULL,
            FOREIGN KEY (order_id) REFERENCES orders (id)
        )
    ''')
    conn.commit()
    conn.close()

def get_db_connection():
    conn = sqlite3.connect('orders.db')
    conn.row_factory = sqlite3.Row
    return conn

# Kafka producer
def get_kafka_producer():
    try:
        return KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
    except Exception as e:
        logger.warning(f"Kafka not available: {e}")
        return None

# Initialize database
init_db()

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "order-service"}

@app.post("/orders", response_model=dict)
async def create_order(order: Order):
    try:
        total_amount = 0
        order_items_with_prices = []
        
        # Check inventory and calculate total
        for item in order.items:
            # Get product details from inventory service
            try:
                response = requests.get(f"{INVENTORY_SERVICE_URL}/products/{item.product_id}")
                if response.status_code != 200:
                    raise HTTPException(status_code=404, detail=f"Product {item.product_id} not found")
                
                product = response.json()
                
                if product["quantity"] < item.quantity:
                    raise HTTPException(status_code=400, detail=f"Insufficient inventory for product {item.product_id}")
                
                item_total = product["price"] * item.quantity
                total_amount += item_total
                
                order_items_with_prices.append({
                    "product_id": item.product_id,
                    "product_name": product["name"],
                    "quantity": item.quantity,
                    "price": product["price"],
                    "total": item_total
                })
                
            except requests.RequestException as e:
                logger.error(f"Error calling inventory service: {e}")
                raise HTTPException(status_code=503, detail="Inventory service unavailable")
        
        # Create order in database
        conn = get_db_connection()
        cursor = conn.cursor()
        
        created_at = datetime.now().isoformat()
        cursor.execute(
            "INSERT INTO orders (customer_name, customer_email, total_amount, status, created_at) VALUES (?, ?, ?, ?, ?)",
            (order.customer_name, order.customer_email, total_amount, "pending", created_at)
        )
        order_id = cursor.lastrowid
        
        # Insert order items
        for item_data in order_items_with_prices:
            cursor.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, price) VALUES (?, ?, ?, ?)",
                (order_id, item_data["product_id"], item_data["quantity"], item_data["price"])
            )
        
        conn.commit()
        conn.close()
        
        # Update inventory quantities
        for item in order.items:
            try:
                requests.patch(
                    f"{INVENTORY_SERVICE_URL}/products/{item.product_id}/quantity",
                    json=-item.quantity
                )
            except requests.RequestException as e:
                logger.error(f"Error updating inventory: {e}")
                # In production, implement compensation logic here
        
        # Generate invoice
        invoice = Invoice(
            order_id=order_id,
            customer_name=order.customer_name,
            customer_email=order.customer_email,
            items=order_items_with_prices,
            total_amount=total_amount,
            invoice_date=created_at
        )
        
        # Publish order event to Kafka
        producer = get_kafka_producer()
        if producer:
            try:
                order_event = {
                    "order_id": order_id,
                    "customer_name": order.customer_name,
                    "customer_email": order.customer_email,
                    "total_amount": total_amount,
                    "items": order_items_with_prices,
                    "created_at": created_at
                }
                producer.send("order.created", value=order_event)
                producer.flush()
                logger.info(f"Order event published for order {order_id}")
            except Exception as e:
                logger.error(f"Error publishing order event: {e}")
        
        return {
            "order_id": order_id,
            "status": "created",
            "invoice": invoice.dict(),
            "message": "Order created successfully"
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating order: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Get order details
        cursor.execute("SELECT * FROM orders WHERE id = ?", (order_id,))
        order = cursor.fetchone()
        
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        
        # Get order items
        cursor.execute("""
            SELECT oi.*, p.name as product_name 
            FROM order_items oi
            LEFT JOIN products p ON oi.product_id = p.id
            WHERE oi.order_id = ?
        """, (order_id,))
        items = cursor.fetchall()
        
        conn.close()
        
        return {
            "order": dict(order),
            "items": [dict(item) for item in items]
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching order {order_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/orders")
async def get_orders():
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM orders ORDER BY created_at DESC")
        orders = cursor.fetchall()
        conn.close()
        
        return [dict(order) for order in orders]
    except Exception as e:
        logger.error(f"Error fetching orders: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8002)