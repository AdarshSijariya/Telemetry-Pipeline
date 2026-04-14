# --- config/config.py ---

import os

from dotenv import load_dotenv
load_dotenv()

# RMQ helper logic 
rmq_nodes_str = os.getenv("RMQ_NODES", "localhost:5672")
rmq_nodes_list = [node.strip() for node in rmq_nodes_str.split(',')]

#Master Config Dictionary
CONFIG = {
    # Global Versioning
    # Logging
    "LOG_LEVEL": os.getenv("LOG_LEVEL", "INFO").upper(),

    # Database
    "MONGO_URL": os.getenv("MONGO_URL", "mongodb://localhost:27017"),

    # RabbitMQ
    "RMQ": {
        "NODES": rmq_nodes_list,
        "USER": os.getenv("RMQ_USER", "guest"),
        "PASS": os.getenv("RMQ_PASS", "guest"),
        "POOL_SIZE": int(os.getenv("RMQ_POOL_SIZE", 1)),
    },


    # Agent Specific Config
    "AGENT": {
        "TARGET_EXCHANGE": os.getenv("AGENT_TARGET_EXCHANGE", "telemetry_exchange"),
        "ROUTING_KEY": os.getenv("AGENT_ROUTING_KEY", "logs.decoy"),
        "LOG_FILE_PATH": os.getenv("AGENT_LOG_FILE_PATH", "/app/decoy_output.log"),
        "TARGET_CONTAINER": os.getenv("AGENT_TARGET_CONTAINER", "decoy")
    }
}