from pymongo import MongoClient

client = MongoClient(
    "mongodb://admin:admin123@localhost:27017/learntrackHK?authSource=admin"
)

db = client["learntrackHK"]

print("Collections:", db.list_collection_names())
