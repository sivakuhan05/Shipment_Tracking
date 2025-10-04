from pymongo import MongoClient

# ------------------------
# MongoDB connection
# ------------------------
client = MongoClient("mongodb://localhost:27017/")
db = client["project_compass"]

# MongoDB collections
shipments_collection = db["shipments"]                      # Active shipments
delivered_shipments_collection = db["delivered_shipments"]  # Completed shipments
cancelled_shipments_collection = db["cancelled_shipments"]  # Cancelled shipments
