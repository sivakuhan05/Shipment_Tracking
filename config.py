from pymongo import MongoClient

# ------------------------
# MongoDB connection
# ------------------------
client = MongoClient("mongodb://localhost:27017/")
db = client["project_compass"]

# MongoDB collections
shipments_collection = db["shipments"]
