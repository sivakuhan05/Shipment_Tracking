from fastapi import FastAPI, HTTPException
from datetime import datetime, timezone
import uuid
from kafka_utils import send_event, TOPIC_CREATED, TOPIC_ARRIVED, TOPIC_CLEARED, TOPIC_DELIVERED, TOPIC_CANCELLED

# ------------------------
# Local imports
# ------------------------
from config import (
    shipments_collection,
    delivered_shipments_collection,
    cancelled_shipments_collection
)
from models import ShipmentCreate, shipment_helper

app = FastAPI()

# ------------------------
# Create shipment (Stage 1: IN_TRANSIT_TO_PORT)
# ------------------------
@app.post("/shipments")
def create_shipment(data: ShipmentCreate):
    shipment = {
        "shipment_id": str(uuid.uuid4()),                       # system-wide unique ID
        "tracking_number": "TRK" + str(uuid.uuid4().int)[:8],   # auto-generated tracking number
        "status": "IN_TRANSIT_TO_PORT",                         # first stage
        "origin": data.origin,
        "destination": data.destination,
        "timestamps": {
            "created_at": datetime.now(timezone.utc),
            "updated_at": datetime.now(timezone.utc)
        }
    }
    shipments_collection.insert_one(shipment)

    # 🔥 Publish Kafka "created" event
    send_event(TOPIC_CREATED, shipment_helper(shipment))
    
    return {
        "shipment_id": shipment["shipment_id"],
        "tracking_number": shipment["tracking_number"],
        "status": shipment["status"]
    }

# ------------------------
# Fetch shipment by shipment_id
# ------------------------
@app.get("/shipments/{shipment_id}")
def get_shipment(shipment_id: str):
    # First, look in the active shipments collection
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    
    # If not found, look in the delivered shipments collection
    if not shipment:
        shipment = delivered_shipments_collection.find_one({"shipment_id": shipment_id})
    
    # If found in either, return it
    if shipment:
        return shipment_helper(shipment)
    
    # If not found anywhere, return 404
    raise HTTPException(status_code=404, detail="Shipment not found")


# ------------------------
# Stage 2: Arrived at Destination Port → AWAITING_CUSTOMS
# ------------------------
@app.post("/shipments/{shipment_id}/arrive_port")
def arrive_at_port(shipment_id: str):
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if not shipment:
        raise HTTPException(status_code=404, detail="Shipment not found")

    if shipment["status"] != "IN_TRANSIT_TO_PORT":
        raise HTTPException(status_code=400, detail="Invalid transition. Must be IN_TRANSIT_TO_PORT before arrival.")

    shipments_collection.update_one(
        {"shipment_id": shipment_id},
        {"$set": {
            "status": "AWAITING_CUSTOMS",
            "timestamps.updated_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})

    # 🔥 Publish Kafka "arrived" event
    send_event(TOPIC_ARRIVED, shipment_helper(updated_shipment))

    return {"message": f"Shipment {shipment_id} arrived at destination port and is awaiting customs.",
            "shipment": shipment_helper(updated_shipment)}

# ------------------------
# Stage 3: Customs Clearance → CLEARED_CUSTOMS
# ------------------------
@app.post("/shipments/{shipment_id}/clear_customs")
def clear_customs(shipment_id: str):
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if not shipment:
        raise HTTPException(status_code=404, detail="Shipment not found")

    if shipment["status"] != "AWAITING_CUSTOMS":
        raise HTTPException(status_code=400, detail="Invalid transition. Must be AWAITING_CUSTOMS before clearance.")

    shipments_collection.update_one(
        {"shipment_id": shipment_id},
        {"$set": {
            "status": "CLEARED_CUSTOMS",
            "timestamps.updated_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})  

    # 🔥 Publish Kafka "cleared" event
    send_event(TOPIC_CLEARED, shipment_helper(updated_shipment))

    return {"message": f"Shipment {shipment_id} cleared customs successfully.",
            "shipment": shipment_helper(updated_shipment)}

# ------------------------
# Stage 4: Final Delivery → DELIVERED
# ------------------------
@app.post("/shipments/{shipment_id}/deliver")
def deliver_shipment(shipment_id: str):
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if not shipment:
        raise HTTPException(status_code=404, detail="Shipment not found")

    if shipment["status"] != "CLEARED_CUSTOMS":
        raise HTTPException(status_code=400, detail="Invalid transition. Must be CLEARED_CUSTOMS before delivery.")

    shipments_collection.update_one(
        {"shipment_id": shipment_id},
        {"$set": {
            "status": "DELIVERED",
            "timestamps.updated_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    delivered_shipments_collection.insert_one(updated_shipment)
    shipments_collection.delete_one({"shipment_id": shipment_id})

    # 🔥 Publish Kafka "delivered" event
    send_event(TOPIC_DELIVERED, shipment_helper(updated_shipment))

    return {
        "message": f"Shipment {shipment_id} delivered successfully.",
        "shipment": shipment_helper(updated_shipment)
    }

# ------------------------
# Cancel shipment
# ------------------------
@app.post("/shipments/{shipment_id}/cancel")
def cancel_shipment(shipment_id: str):
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if not shipment:
        raise HTTPException(status_code=404, detail="Shipment not found")
    
    shipment["status"] = "CANCELLED"
    shipment["timestamps"]["updated_at"] = datetime.now(timezone.utc)

    cancelled_shipments_collection.insert_one(shipment)
    shipments_collection.delete_one({"shipment_id": shipment_id})

    # 🔥 Publish Kafka "cancelled" event
    send_event(TOPIC_CANCELLED, shipment_helper(shipment))

    return {
        "message": f"Shipment {shipment_id} has been cancelled",
        "shipment": shipment_helper(shipment)
    }
