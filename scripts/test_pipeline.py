"""
scripts/test_pipeline.py

End-to-end smoke test for the Treacle telemetry pipeline.
No test framework — run with: python scripts/test_pipeline.py

Requires: requests, pymongo, pika (or aio-pika installed in your venv)
Set your connection details via environment variables or edit the constants below.
"""

import os
import sys
import time
import json
import socket

# ---------------------------------------------------------------------------
# Config — override with env vars or edit directly
# ---------------------------------------------------------------------------

BACKEND_HOST = os.getenv("BACKEND_HOST", "localhost")
BACKEND_PORT = int(os.getenv("BACKEND_PORT", "8000"))

MONGO_HOST   = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT   = int(os.getenv("MONGO_PORT", "27017"))
MONGO_DB     = os.getenv("MONGO_DB", "treacle")

RMQ_HOST     = os.getenv("RMQ_HOST", "localhost")
RMQ_PORT     = int(os.getenv("RMQ_PORT", "5672"))
RMQ_USER     = os.getenv("RMQ_USER", "guest")
RMQ_PASS     = os.getenv("RMQ_PASS", "guest")
RMQ_QUEUE    = os.getenv("RMQ_QUEUE", "telemetry_queue")

PASS = "\033[92m[PASS]\033[0m"
FAIL = "\033[91m[FAIL]\033[0m"
INFO = "\033[94m[INFO]\033[0m"

results = []

def check(name, condition, detail=""):
    status = PASS if condition else FAIL
    print(f"  {status} {name}" + (f" — {detail}" if detail else ""))
    results.append((name, condition))
    return condition

# ---------------------------------------------------------------------------
# Test 1: Backend health
# ---------------------------------------------------------------------------

def test_backend_health():
    print("\n[1] Backend health check")
    try:
        import urllib.request
        url = f"http://{BACKEND_HOST}:{BACKEND_PORT}/health"
        with urllib.request.urlopen(url, timeout=5) as r:
            body = json.loads(r.read())
        check("HTTP 200", r.status == 200)
        check("status == ok", body.get("status") == "ok", str(body))
    except Exception as e:
        check("Backend reachable", False, str(e))

# ---------------------------------------------------------------------------
# Test 2: Backend /logs endpoint
# ---------------------------------------------------------------------------

def test_backend_logs():
    print("\n[2] Backend /logs endpoint")
    try:
        import urllib.request
        url = f"http://{BACKEND_HOST}:{BACKEND_PORT}/logs?limit=10"
        with urllib.request.urlopen(url, timeout=5) as r:
            body = json.loads(r.read())
        check("HTTP 200", r.status == 200)
        check("Returns a list", isinstance(body, list), f"type={type(body).__name__}")

        if isinstance(body, list) and len(body) > 0:
            first = body[0]
            check("Log has 'id' field",     "id"      in first)
            check("Log has 'source' field", "source"  in first)
            check("Log has 'raw_log' field","raw_log" in first)
            print(f"  {INFO} Sample log: {json.dumps(first, indent=4)}")
        else:
            check("At least 1 log returned", False, "0 logs — is the pipeline running?")
    except Exception as e:
        check("Backend /logs reachable", False, str(e))

# ---------------------------------------------------------------------------
# Test 3: MongoDB has data
# ---------------------------------------------------------------------------

def test_mongo():
    print("\n[3] MongoDB data check")
    try:
        import pymongo
        client = pymongo.MongoClient(MONGO_HOST, MONGO_PORT, serverSelectionTimeoutMS=3000)
        client.server_info()
        db = client[MONGO_DB]
        count = db["logs"].count_documents({})
        check("MongoDB reachable", True)
        check("logs collection exists", "logs" in db.list_collection_names())
        check("logs collection has documents", count > 0, f"{count} documents")

        if count > 0:
            sample = db["logs"].find_one()
            check("Document has 'source'",  "source"  in sample)
            check("Document has 'raw_log'", "raw_log" in sample)
        client.close()
    except Exception as e:
        check("MongoDB reachable", False, str(e))

# ---------------------------------------------------------------------------
# Test 4: RabbitMQ queue exists and has (or had) messages
# ---------------------------------------------------------------------------

def test_rabbitmq():
    print("\n[4] RabbitMQ queue check")
    try:
        import pika
        creds = pika.PlainCredentials(RMQ_USER, RMQ_PASS)
        params = pika.ConnectionParameters(RMQ_HOST, RMQ_PORT, "/", creds, socket_timeout=3)
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
        q = ch.queue_declare(queue=RMQ_QUEUE, passive=True)  # passive = don't create
        msg_count = q.method.message_count
        check("RabbitMQ reachable", True)
        check(f"Queue '{RMQ_QUEUE}' exists", True)
        # Message count may be 0 if backend already consumed them — that's fine
        print(f"  {INFO} Messages currently in queue: {msg_count}")
        conn.close()
    except Exception as e:
        check("RabbitMQ reachable", False, str(e))

# ---------------------------------------------------------------------------
# Test 5: TCP port checks (quick sanity)
# ---------------------------------------------------------------------------

def test_ports():
    print("\n[5] Port reachability")
    services = [
        ("Backend",   BACKEND_HOST, BACKEND_PORT),
        ("MongoDB",   MONGO_HOST,   MONGO_PORT),
        ("RabbitMQ",  RMQ_HOST,     RMQ_PORT),
    ]
    for name, host, port in services:
        try:
            s = socket.create_connection((host, port), timeout=2)
            s.close()
            check(f"{name} {host}:{port}", True)
        except Exception as e:
            check(f"{name} {host}:{port}", False, str(e))

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def summarise():
    print("\n" + "=" * 50)
    passed = sum(1 for _, ok in results if ok)
    total  = len(results)
    print(f"  Result: {passed}/{total} checks passed")
    if passed == total:
        print("  \033[92mAll checks passed.\033[0m")
    else:
        failed = [name for name, ok in results if not ok]
        print("  \033[91mFailed:\033[0m " + ", ".join(failed))
    print("=" * 50)
    sys.exit(0 if passed == total else 1)

if __name__ == "__main__":
    print("Treacle Pipeline Smoke Test")
    print("=" * 50)
    test_ports()
    test_backend_health()
    test_backend_logs()
    test_mongo()
    test_rabbitmq()
    summarise()