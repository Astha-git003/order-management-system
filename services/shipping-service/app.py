# Shipping Service - FastAPI Application

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import sqlite3
import uvicorn
import json
from typing import Optional
import logging
from datetime import datetime, timedelta
from kafka import KafkaConsumer
import threading
import os
import random

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Shipping Service",
    description="Microservice for managing shipping",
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
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Pydantic models
class Shipping(BaseModel):
    id: Optional[int] = None
    order_id: int
    customer_name: str
    customer_email: str
    status: str
    tracking_number: str
    estimated_delivery: str
    created_at: str

# Database initialization
def init_db():
    conn = sqlite3.connect('shipping.db')
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS shipping (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER UNIQUE NOT NULL,
            customer_name TEXT NOT NULL,
            customer_email TEXT NOT NULL,
            status TEXT DEFAULT 'processing',
            tracking_number TEXT NOT NULL,
            estimated_delivery TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    ''')
    conn.commit()
    conn.close()

def get_db_connection():
    conn = sqlite3.connect('shipping.db')
    conn.row_factory = sqlite3.Row
    return conn

def generate_tracking_number():
    return f"TRK{random.randint(100000, 999999)}"

def calculate_estimated_delivery():
    # Estimate delivery in 3-7 days
    delivery_date = datetime.now() + timedelta(days=random.randint(3, 7))
    return delivery_date.isoformat()

# Kafka consumer function
def consume_order_events():
    try:
        consumer = KafkaConsumer(
            'order.created',
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='shipping-service-group',
            auto_offset_reset='latest'
        )
        
        logger.info("Started consuming order events...")
        
        for message in consumer:
            try:
                order_event = message.value
                logger.info(f"Received order event: {order_event}")
                
                # Create shipping record
                conn = get_db_connection()
                cursor = conn.cursor()
                
                tracking_number = generate_tracking_number()
                estimated_delivery = calculate_estimated_delivery()
                created_at = datetime.now().isoformat()
                
                cursor.execute('''
                    INSERT INTO shipping 
                    (order_id, customer_name, customer_email, status, tracking_number, estimated_delivery, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                ''', (
                    order_event['order_id'],
                    order_event['customer_name'],
                    order_event['customer_email'],
                    'processing',
                    tracking_number,
                    estimated_delivery,
                    created_at
                ))
                
                conn.commit()
                conn.close()
                
                logger.info(f"Created shipping record for order {order_event['order_id']}")
                
            except Exception as e:
                logger.error(f"Error processing order event: {e}")
                
    except Exception as e:
        logger.warning(f"Kafka consumer error: {e}")

# Initialize database
init_db()

# Start Kafka consumer in background thread
consumer_thread = threading.Thread(target=consume_order_events, daemon=True)
consumer_thread.start()

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "shipping-service"}

@app.get("/shipping/{order_id}", response_model=Shipping)
async def get_shipping_status(order_id: int):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM shipping WHERE order_id = ?", (order_id,))
        shipping = cursor.fetchone()
        conn.close()
        
        if shipping is None:
            raise HTTPException(status_code=404, detail="Shipping record not found")
        
        return dict(shipping)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching shipping status for order {order_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/shipping/tracking/{tracking_number}", response_model=Shipping)
async def get_shipping_by_tracking(tracking_number: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM shipping WHERE tracking_number = ?", (tracking_number,))
        shipping = cursor.fetchone()
        conn.close()
        
        if shipping is None:
            raise HTTPException(status_code=404, detail="Tracking number not found")
        
        return dict(shipping)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching shipping status for tracking {tracking_number}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.put("/shipping/{order_id}/status")
async def update_shipping_status(order_id: int, status: str):
    try:
        valid_statuses = ['processing', 'shipped', 'in_transit', 'delivered', 'cancelled']
        if status not in valid_statuses:
            raise HTTPException(status_code=400, detail=f"Invalid status. Valid statuses: {valid_statuses}")
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        cursor.execute("SELECT * FROM shipping WHERE order_id = ?", (order_id,))
        existing = cursor.fetchone()
        
        if existing is None:
            raise HTTPException(status_code=404, detail="Shipping record not found")
        
        cursor.execute("UPDATE shipping SET status = ? WHERE order_id = ?", (status, order_id))
        conn.commit()
        conn.close()
        
        return {"order_id": order_id, "status": status, "message": "Status updated successfully"}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating shipping status for order {order_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/shipping")
async def get_all_shipping():
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM shipping ORDER BY created_at DESC")
        shipping_records = cursor.fetchall()
        conn.close()
        
        return [dict(record) for record in shipping_records]
    except Exception as e:
        logger.error(f"Error fetching all shipping records: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.post("/shipping", response_model=Shipping)
async def create_shipping_record(order_id: int, customer_name: str, customer_email: str):
    """Manual endpoint to create shipping record (for testing without Kafka)"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Check if shipping record already exists
        cursor.execute("SELECT * FROM shipping WHERE order_id = ?", (order_id,))
        existing = cursor.fetchone()
        
        if existing is not None:
            raise HTTPException(status_code=400, detail="Shipping record already exists for this order")
        
        tracking_number = generate_tracking_number()
        estimated_delivery = calculate_estimated_delivery()
        created_at = datetime.now().isoformat()
        
        cursor.execute('''
            INSERT INTO shipping 
            (order_id, customer_name, customer_email, status, tracking_number, estimated_delivery, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        ''', (order_id, customer_name, customer_email, 'processing', tracking_number, estimated_delivery, created_at))
        
        shipping_id = cursor.lastrowid
        conn.commit()
        conn.close()
        
        return {
            "id": shipping_id,
            "order_id": order_id,
            "customer_name": customer_name,
            "customer_email": customer_email,
            "status": "processing",
            "tracking_number": tracking_number,
            "estimated_delivery": estimated_delivery,
            "created_at": created_at
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error creating shipping record: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8003)