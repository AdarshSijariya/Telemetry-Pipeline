# --- services/mongo.py ---

import asyncio

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError

from config import CONFIG
from .logger import ECHO
from utils.security import _mask_url

class MongoManager:
    """
    Factory:
    - Create DB objects
    - Create Collection objects
    """
    _instance = None

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(MongoManager, cls).__new__(cls, *args, **kwargs)
        return cls._instance

    def __init__(self):
        if not hasattr(self, 'initialized'):
            self.client = None
            self.connected = False
            self.initialized = True

    async def connect_to_mongo(self):
        try:
            self.client = AsyncIOMotorClient(CONFIG["MONGO_URL"])

            # Ping the db to force connection
            await asyncio.wait_for(self.client.admin.command("ping"), timeout=3.0)

            self.connected = True
            ECHO.info(f"[white]mongo:[/] connected to {_mask_url(CONFIG["MONGO_URL"])}")

        except (PyMongoError, asyncio.TimeoutError) as e:
            self.connected = False
            ECHO.error(f"[white]mongo:[/] failed to connect to MongoDB: {e}")
            raise RuntimeError("[white]mongo:[/] MongoDB connection failed. Shutting down.")

    async def close(self):
        try:
            if self.client:
                self.client.close()
                ECHO.info("[white]mongo:[/] Connection closed.")
        except Exception as e:
            ECHO.warning(f"[white]mongo:[/] failed to close MongoDB connection: {e}")

    def get_db(self, db_name: str):
        """Gets a handle to a specific collection within the 'nexus' DB."""
        if not self.connected or db_name is None:
            raise RuntimeError(f"MongoManager cannot get database {db_name}")
        return self.client[db_name]

    def get_collection(self, db_name: str, collection_name: str):
        """Gets a handle to a specific collection within the 'nexus' DB."""
        if not self.connected or db_name is None or collection_name is None:
            raise RuntimeError(f"MongoManager cannot get collection {collection_name}")
        return self.client[db_name][collection_name]

# Singleton instance
MONGO = MongoManager()