from pydantic import BaseModel
from datetime import datetime   
# ------------------------
# Pydantic models (for request bodies and validation)
# ------------------------
class ShipmentCreate(BaseModel):
    origin: str
    destination: str

class ShipmentUpdateStatus(BaseModel):
    status: str

# ------------------------
# Helper to convert MongoDB docs to JSON
# ------------------------
def shipment_helper(shipment) -> dict:
    def serialize_datetime(value):
        if isinstance(value, datetime):
            return value.isoformat()
        return value

    # Convert timestamps dict values to ISO strings
    timestamps = {
        k: serialize_datetime(v)
        for k, v in shipment["timestamps"].items()
    }

    return {
        "shipment_id": shipment["shipment_id"],
        "tracking_number": shipment["tracking_number"],
        "status": shipment["status"],
        "origin": shipment["origin"],
        "destination": shipment["destination"],
        "timestamps": timestamps
    }
