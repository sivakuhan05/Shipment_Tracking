from pydantic import BaseModel
from datetime import datetime
from typing import Optional

# ------------------------
# Pydantic models (for request bodies and validation)
# ------------------------

class ShipmentCreate(BaseModel):
    origin: str
    destination: str


class ShipmentUpdateStatus(BaseModel):
    status: str


class ShipmentUpdate(BaseModel):
    """
    Used by PATCH endpoint to update broker, port, delivery agent and/or status.
    """
    status: Optional[str] = None
    broker_name: Optional[str] = None
    port_name: Optional[str] = None
    delivery_agent_name: Optional[str] = None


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
        "timestamps": timestamps,
        "broker_name": shipment.get("broker_name"),
        "port_name": shipment.get("port_name"),
        "delivery_agent_name": shipment.get("delivery_agent_name")
    }
