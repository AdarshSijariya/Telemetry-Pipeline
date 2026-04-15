# --- agent/app.py ---

import asyncio
import os
import aiohttp
from config import CONFIG
from services import ECHO, RMQ
from services.topology import load_topology_config

DOCKER_SOCKET = "/var/run/docker.sock"

async def tail_docker_logs():
    
    container_name = CONFIG["AGENT"]["TARGET_CONTAINER"]  # "decoy"

    connector = aiohttp.UnixConnector(path=DOCKER_SOCKET)
    async with aiohttp.ClientSession(connector=connector) as session:

        async with session.get(f"http://localhost/containers/{container_name}/json") as resp:
            if resp.status != 200:
                ECHO.error(f"[red]Container {container_name} not found[/]")
                return

        params = {
            "follow": "true",
            "stdout": "true",
            "stderr": "true",
            "timestamps": "false"
        }

        async with session.get(
            f"http://localhost/containers/{container_name}/logs",
            params=params
        ) as resp:

            while True:
                chunk = await resp.content.read(1024)

                if not chunk:
                    await asyncio.sleep(0.1)
                    continue

                
                if len(chunk) > 8:
                    chunk = chunk[8:]

                line = chunk.decode(errors="ignore").strip()
                if line:
                    yield line

async def tail_file_logs():
    
    log_path = CONFIG["AGENT"]["LOG_FILE_PATH"]

    while not os.path.exists(log_path):
        await asyncio.sleep(1)

    file = open(log_path, "r")
    file.seek(0, os.SEEK_END)

    current_inode = os.fstat(file.fileno()).st_ino

    while True:
        line = file.readline()

        if line:
            yield line
        else:
            await asyncio.sleep(0.1)

            try:
                new_inode = os.stat(log_path).st_ino
                if new_inode != current_inode:
                    file.close()
                    file = open(log_path, "r")
                    current_inode = new_inode
                    ECHO.info("[yellow]Log file rotated[/]")
            except FileNotFoundError:
                continue

async def process_and_publish(source_name: str, log_stream):
    exchange_name = CONFIG["AGENT"].get("EXCHANGE", "telemetry_exchange")
    routing_key = CONFIG["AGENT"].get("ROUTING_KEY", "telemetry")

    try:
        async for line in log_stream:
            clean_line = line.strip()
            if not clean_line:
                continue

            payload = {
                "source": source_name,
                "raw_log": clean_line
            }

            try:
                await RMQ.publish_task(exchange_name, routing_key, payload)
                ECHO.info(f"[blue]Published:[/] {payload}")
            except Exception as e:
                ECHO.error(f"[red]Publish failed:[/] {e}")

    except Exception as e:
        ECHO.error(f"[red]{source_name} crashed:[/] {e}")
    

async def main():
    ECHO.info("[green]Agent:[/] Starting telemetry agent...")

    try:
    
        for i in range(20):
            try:
                await RMQ.connect()
                break
            except Exception:
                ECHO.warning(f"Retrying RMQ connection... ({i+1})")
                await asyncio.sleep(3)
        else:
            raise Exception("RMQ not available")

        # Setup topology
        try:
            topology = load_topology_config("topology.yaml")
            await RMQ.setup_topology(topology)
        except Exception as e:
            ECHO.error(f"[red]Topology setup failed:[/] {e}")

        is_docker = os.path.exists("/var/run/docker.sock")

        if is_docker:
            ECHO.info("[cyan]Running in Docker mode (dual source)[/]")

            tasks = [
                asyncio.create_task(process_and_publish("docker_socket", tail_docker_logs())),
                asyncio.create_task(process_and_publish("file_stream", tail_file_logs()))
            ]

            results = await asyncio.gather(*tasks, return_exceptions=True)

            for r in results:
                if isinstance(r, Exception):
                    ECHO.error(f"[red]Task failed:[/] {r}")

        else:
            ECHO.info("[cyan]Running in LOCAL mode (file only)[/]")
            await process_and_publish("file_stream", tail_file_logs())

    except asyncio.CancelledError:
        ECHO.info("[yellow]Agent cancelled[/]")

    except Exception as e:
        ECHO.error(f"[red]Agent error:[/] {e}")

    finally:
        await RMQ.close()
                
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        ECHO.info("[green]Agent:[/] Exited gracefully.")
