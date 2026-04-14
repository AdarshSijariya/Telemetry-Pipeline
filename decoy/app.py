# --- decoy/app.py ---

import time
import random
import logging
import sys
from logging.handlers import RotatingFileHandler


RAW_EVENTS = [
    "User login successful",
    "Connection timed out",
    "Failed SSH login from 185.23.44.1 using root",
    "SQL Injection attempt detected: ' OR 1=1 --",
    "Port scan detected from 192.168.1.5",
    "Credential stuffing attack from 45.33.32.1",
    "Suspicious file upload: webshell.php",
    "Lateral movement attempt using SMB",
    "Data exfiltration attempt via DNS tunneling",
    "Privilege escalation using sudo exploit",
    "Unauthorized access attempt to /admin panel",
    "Multiple failed login attempts from same IP"
]

def setup_logger():
    logger = logging.getLogger("decoy_logger")
    logger.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] [PID:%(process)d] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ"
    )
    formatter.converter = time.gmtime  

    
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    
    file_handler = logging.FileHandler("decoy_output.log")
    file_handler.setFormatter(formatter)

    logger.addHandler(stream_handler)
    logger.addHandler(file_handler)

    return logger

def main():
    logger = setup_logger()
    logger.info("Starting decoy telemetry emitter...")

    try:
        while True:
            event = random.choice(RAW_EVENTS)
            
            logger.info(event)
            time.sleep(random.uniform(0.5, 2.5))
    except KeyboardInterrupt:
        logger.info("Shutting down decoy telemetry emitter...")

if __name__ == "__main__":
    main()