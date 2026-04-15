# --- backend/app.py ---

import json
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query
from pydantic import BaseModel

from config import CONFIG
from services import ECHO, RMQ, MONGO
from services.topology import load_topology_config


class LogResponse(BaseModel):
    id: str
    source: str
    raw_log: str


async def consume_logs(db):
    """
    Background task to consume logs from RMQ and insert them into MongoDB.
    The topology defines a queue named 'telemetry_queue' bound to the exchange.
    """
    try:
        channel = await RMQ.connection.channel()

        queue = await channel.get_queue("telemetry_queue", ensure=False)

        ECHO.info("[green]Backend:[/] Started RMQ consumer on 'telemetry_queue'")

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                async with message.process():
                    try:
                        payload = json.loads(message.body.decode())

                        await db["logs"].insert_one(payload)

                        ECHO.debug(f"[blue]Inserted log:[/] {payload}")

                    except json.JSONDecodeError:
                        ECHO.error("[red]Invalid JSON received[/]")

                    except Exception as e:
                        ECHO.error(f"[red]Insert failed:[/] {e}")

    except Exception as e:
        ECHO.error(f"[red]Backend:[/] RMQ Consumer failed: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    
    await MONGO.connect_to_mongo()
    app.state.db = MONGO.get_db("treacle")

    
    for i in range(20):
        try:
            await RMQ.connect()
            break
        except Exception:
            ECHO.warning(f"Retrying RMQ connection... ({i+1})")
            await asyncio.sleep(3)
    else:
        raise RuntimeError("RMQ not available")

    try:
        topology = load_topology_config("topology.yaml")
        await RMQ.setup_topology(topology)
    except Exception as e:
        ECHO.error(f"[red]Topology setup failed:[/] {e}")

    
    consumer_task = asyncio.create_task(consume_logs(app.state.db))

    yield  

    consumer_task.cancel()
    await RMQ.close()
    await MONGO.close()
    


app = FastAPI(title="Treacle Telemetry API", lifespan=lifespan)


@app.get("/logs", response_model=list[LogResponse])
async def get_logs(
    skip: int = Query(0, ge=0, description="Number of records to skip"),
    limit: int = Query(50, ge=1, le=500, description="Maximum number of records to return")
):
    db = app.state.db

    cursor = db["logs"].find().skip(skip).limit(limit)

    results = []
    async for doc in cursor:
        results.append(
            LogResponse(
                id=str(doc["_id"]),
                source=doc.get("source", ""),
                raw_log=doc.get("raw_log", "")
            )
        )

    return results

@app.get("/health")
async def health_check():
    return {"status": "ok"}