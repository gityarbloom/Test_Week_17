from pymongo import MongoClient
import time
import os


mongo_uri = os.getenv("MONGO_URI")
mongo_db_name = os.getenv("MONGO_DATABASE_NAME")
mongo_coll_name = os.getenv("MONGO_COLLECTION_NAME")

_mongo_client = None
def get_mongo_client():
    global _mongo_client
    if _mongo_client is None:
        for i in range(10):
            try:
                mongo_client = MongoClient(mongo_uri)
                mongo_client[mongo_db_name].command('ping')
                return _mongo_client
            except Exception as e:
                print(f"Mongo retry {i+1}/10...", e)
                if i == 9:
                    raise Exception("Mongo failed")
                time.sleep(2)
    return _mongo_client