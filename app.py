# app.py
from fastapi import FastAPI, Query
from motor.motor_asyncio import AsyncIOMotorClient
from datetime import datetime
import random
import asyncio
import uvicorn
from pydantic import BaseModel

app = FastAPI(title="Sharded Cluster Load Generator")

# ========================= CONFIG =========================
MONGODB_URI = "mongodb://clusterAdmin:StrongPass123!@192.168.152.30:27018/?authSource=admin"
DB_NAME = "appdb"
COLLECTION_NAME = "orders"

client = AsyncIOMotorClient(MONGODB_URI)
db = client[DB_NAME]
collection = db[COLLECTION_NAME]

# Global variable to control insertion rate
insertion_task = None
current_rate = 0  # documents per second

PRODUCTS = ["Laptop Pro", "Wireless Mouse", "Mechanical Keyboard", "27\" Monitor", 
            "Noise Cancelling Headphones", "SSD 2TB", "Smartphone", "USB-C Dock"]

# ========================= MODELS =========================
class RateControl(BaseModel):
    rate: int = Query(..., gt=0, le=500, description="Documents per second (1-500)")

# ========================= HELPERS =========================
def generate_order():
    year = random.choice([2023, 2024, 2025, 2026])
    month = random.randint(1, 12)
    day = random.randint(1, 28)
    
    return {
        "customerId": f"CUST-{random.randint(1000, 9999)}",
        "product": random.choice(PRODUCTS),
        "quantity": random.randint(1, 10),
        "amount": round(random.uniform(49.99, 2499.99), 2),
        "orderDate": datetime(year, month, day),
        "status": random.choice(["pending", "shipped", "delivered", "cancelled"]),
        "insertedAt": datetime.utcnow()
    }

# ========================= BACKGROUND TASK =========================
async def continuous_insert(rate_per_second: int):
    global current_rate
    current_rate = rate_per_second
    delay = 1.0 / rate_per_second if rate_per_second > 0 else 1

    print(f"🚀 Started inserting at {rate_per_second} documents/second")

    while True:
        try:
            await collection.insert_one(generate_order())
            await asyncio.sleep(delay)
        except Exception as e:
            print(f"Error: {e}")
            await asyncio.sleep(1)

# ========================= API ENDPOINTS =========================
@app.post("/start")
async def start_insertion(rate: int = Query(10, gt=0, le=500, description="Documents per second")):
    global insertion_task
    
    if insertion_task and not insertion_task.done():
        insertion_task.cancel()
    
    insertion_task = asyncio.create_task(continuous_insert(rate))
    return {"status": "started", "rate": rate, "message": f"Inserting at {rate} docs/sec"}


@app.post("/stop")
async def stop_insertion():
    global insertion_task, current_rate
    if insertion_task and not insertion_task.done():
        insertion_task.cancel()
        current_rate = 0
        return {"status": "stopped"}
    return {"status": "already stopped"}


@app.get("/status")
async def get_status():
    count = await collection.count_documents({})
    return {
        "status": "running" if current_rate > 0 else "stopped",
        "current_rate": current_rate,
        "total_documents": count
    }


@app.get("/health")
async def health():
    return {"status": "ok", "database": DB_NAME, "collection": COLLECTION_NAME}

# ========================= STARTUP =========================
@app.on_event("startup")
async def startup():
    # Optional: Start with 10 docs/sec automatically
    global insertion_task
    insertion_task = asyncio.create_task(continuous_insert(10))

if __name__ == "__main__":
    uvicorn.run("app:app", host="0.0.0.0", port=8001, reload=False)
