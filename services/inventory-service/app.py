# Inventory Service - FastAPI Application

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import sqlite3
import uvicorn
from typing import List, Optional
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Inventory Service",
    description="Microservice for managing product inventory",
    version="1.0.1"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Pydantic models
class Product(BaseModel):
    id: Optional[int] = None
    name: str
    price: float
    quantity: int
    description: Optional[str] = None

class ProductUpdate(BaseModel):
    name: Optional[str] = None
    price: Optional[float] = None
    quantity: Optional[int] = None
    description: Optional[str] = None

# Database helpers
def init_db():
    conn = sqlite3.connect('inventory.db')
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS products (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            price REAL NOT NULL,
            quantity INTEGER NOT NULL,
            description TEXT
        )
    ''')
    conn.commit()
    conn.close()

def get_db_connection():
    conn = sqlite3.connect('inventory.db')
    conn.row_factory = sqlite3.Row
    return conn

# Initialize database
init_db()

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "inventory-service"}

@app.get("/products", response_model=List[Product])
async def get_products():
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT id, name, price, quantity, description FROM products")
        rows = cursor.fetchall()
        conn.close()
        return [dict(r) for r in rows]
    except Exception as e:
        logger.error(f"Error fetching products: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.get("/products/{product_id}", response_model=Product)
async def get_product(product_id: int):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(
            "SELECT id, name, price, quantity, description FROM products WHERE id = ?",
            (product_id,)
        )
        row = cursor.fetchone()
        conn.close()
        if row is None:
            raise HTTPException(status_code=404, detail="Product not found")
        return dict(row)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching product {product_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.post("/products", response_model=Product)
async def create_product(product: Product):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO products (name, price, quantity, description) VALUES (?, ?, ?, ?)",
            (product.name, product.price, product.quantity, product.description)
        )
        product_id = cursor.lastrowid
        conn.commit()
        conn.close()

        # Explicit dict to avoid id=None overwriting the real ID
        return {
            "id": product_id,
            "name": product.name,
            "price": product.price,
            "quantity": product.quantity,
            "description": product.description
        }
    except Exception as e:
        logger.error(f"Error creating product: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.put("/products/{product_id}", response_model=Product)
async def update_product(product_id: int, product_update: ProductUpdate):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Ensure the product exists
        cursor.execute("SELECT id FROM products WHERE id = ?", (product_id,))
        if cursor.fetchone() is None:
            conn.close()
            raise HTTPException(status_code=404, detail="Product not found")

        # Build dynamic update
        update_data = product_update.dict(exclude_unset=True)
        if update_data:
            set_clause = ", ".join([f"{k} = ?" for k in update_data.keys()])
            values = list(update_data.values()) + [product_id]
            cursor.execute(f"UPDATE products SET {set_clause} WHERE id = ?", values)
            conn.commit()

        # Return updated row explicitly
        cursor.execute(
            "SELECT id, name, price, quantity, description FROM products WHERE id = ?",
            (product_id,)
        )
        row = cursor.fetchone()
        conn.close()
        return dict(row)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating product {product_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

@app.patch("/products/{product_id}/quantity")
async def update_product_quantity(product_id: int, quantity_change: int):
    """Increment/decrement product quantity by quantity_change"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("SELECT quantity FROM products WHERE id = ?", (product_id,))
        row = cursor.fetchone()
        if row is None:
            conn.close()
            raise HTTPException(status_code=404, detail="Product not found")

        current_quantity = row["quantity"]
        new_quantity = current_quantity + quantity_change
        if new_quantity < 0:
            conn.close()
            raise HTTPException(status_code=400, detail="Insufficient inventory")

        cursor.execute(
            "UPDATE products SET quantity = ? WHERE id = ?",
            (new_quantity, product_id)
        )
        conn.commit()
        conn.close()

        return {
            "product_id": product_id,
            "old_quantity": current_quantity,
            "new_quantity": new_quantity
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating quantity for product {product_id}: {e}")
        raise HTTPException(status_code=500, detail="Internal server error")

if __name__ == "__main__":
    # 8001 is the expected port exposed by Docker and Compose
    uvicorn.run(app, host="0.0.0.0", port=8001)
