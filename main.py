from fastapi import FastAPI, HTTPException
from datetime import datetime, timezone
import uuid

# ------------------------
# Local imports
# ------------------------
from kafka_utils import send_event, TOPIC_CREATED, TOPIC_ARRIVED, TOPIC_CLEARED, TOPIC_DELIVERED
from config import shipments_collection
from models import ShipmentCreate, ShipmentUpdate, shipment_helper

app = FastAPI()

# ------------------------
# Stage 1: Create shipment (IN_TRANSIT_TO_PORT)
# ------------------------
@app.post("/shipments")
def create_shipment(data: ShipmentCreate):
    shipment = {
        "shipment_id": str(uuid.uuid4()),                       # unique ID
        "tracking_number": "TRK" + str(uuid.uuid4().int)[:8],   # auto-generated tracking number
        "status": "IN_TRANSIT_TO_PORT",
        "origin": data.origin,
        "destination": data.destination,
        "timestamps": {
            "created_at": datetime.now(timezone.utc)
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
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if shipment:
        return shipment_helper(shipment)
    raise HTTPException(status_code=404, detail="Shipment not found")

# ------------------------
# Stage 2: Arrive at Destination Port → AWAITING_CUSTOMS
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
            "timestamps.arrived_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})

    # 🔥 Publish Kafka "arrived" event
    send_event(TOPIC_ARRIVED, shipment_helper(updated_shipment))

    return {
        "message": f"Shipment {shipment_id} arrived at destination port and is awaiting customs.",
        "shipment": shipment_helper(updated_shipment)
    }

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
            "timestamps.cleared_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})  

    # 🔥 Publish Kafka "cleared" event
    send_event(TOPIC_CLEARED, shipment_helper(updated_shipment))

    return {
        "message": f"Shipment {shipment_id} cleared customs successfully.",
        "shipment": shipment_helper(updated_shipment)
    }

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
            "timestamps.delivered_at": datetime.now(timezone.utc)
        }}
    )

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})

    # 🔥 Publish Kafka "delivered" event
    send_event(TOPIC_DELIVERED, shipment_helper(updated_shipment))

    return {
        "message": f"Shipment {shipment_id} delivered successfully.",
        "shipment": shipment_helper(updated_shipment)
    }

# ------------------------
# Patch shipment (broker, port, delivery agent, status)
# ------------------------
@app.patch("/shipments/{shipment_id}")
def update_shipment(shipment_id: str, update_data: ShipmentUpdate):
    shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    if not shipment:
        raise HTTPException(status_code=404, detail="Shipment not found")

    update_fields = {}

    if update_data.status:
        update_fields["status"] = update_data.status
    if update_data.broker_name:
        update_fields["broker_name"] = update_data.broker_name
    if update_data.port_name:
        update_fields["port_name"] = update_data.port_name
    if update_data.delivery_agent_name:
        update_fields["delivery_agent_name"] = update_data.delivery_agent_name

    if not update_fields:
        raise HTTPException(status_code=400, detail="No fields provided for update")

    result = shipments_collection.update_one(
        {"shipment_id": shipment_id},
        {"$set": update_fields}
    )

    if result.modified_count == 0:
        raise HTTPException(status_code=400, detail="No fields were updated")

    updated_shipment = shipments_collection.find_one({"shipment_id": shipment_id})
    return {
        "message": "Shipment updated successfully",
        "shipment": shipment_helper(updated_shipment)
    }
