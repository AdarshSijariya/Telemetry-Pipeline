# --- services/rabbit.py ---

import json
import aio_pika
import random
import asyncio
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool

from config import CONFIG
from .logger import ECHO
from utils.security import _mask_url
from .topology import TopologyConfig

class RabbitManager:
    """
    Cluster-aware, resilient RabbitMQ manager.
    - Connects to any available node in a cluster.
    - Maintains a persistent connection with auto-retry.
    - Provides pooled channels.
    """
    _instances = {}

    def __new__(cls, config_key: str = "RMQ"):
        # Singleton-per-config-key pattern
        if config_key not in cls._instances:
            cls._instances[config_key] = super(RabbitManager, cls).__new__(cls)
        return cls._instances[config_key]

    def __init__(self, config_key: str = "RMQ"):
        if hasattr(self, 'initialized'): return
        
        self.config_key = config_key
        self.connection = None
        self.channel_pool = None
        self._nodes = []
        self._reconnect_delay = 5
        self._stop_event = asyncio.Event()
        self._maintenance_task = None

        try:
            conf = CONFIG[self.config_key]
            user = conf["USER"]
            pw = conf["PASS"]
            # Build full AMQP strings
            self._nodes = [f"amqp://{user}:{pw}@{node}/%2f" for node in conf["NODES"]]
            self.initialized = True
        except Exception as e:
            ECHO.error(f"[cyan]{self.config_key}[/]: Failed to load config: {e}")

    async def connect(self, shared_manager=None):
        """
        Connects to RMQ. If shared_manager is provided and the nodes match,
        it reuses that connection but creates its own channel pool.
        """
        # Check if we can share the connection
        if shared_manager and shared_manager.connection and set(self._nodes) == set(shared_manager._nodes):
            ECHO.info(f"[cyan]{self.config_key}[/]: Nodes match {shared_manager.config_key}. Reusing connection.")
            self.connection = shared_manager.connection
            # Create our own channel pool (don't share it!)
            # BUGFIX: Channel pool is usually the issue if messages arent published!!
            self.channel_pool = Pool(self.connection.channel, max_size=CONFIG[self.config_key]["POOL_SIZE"])
            # Don't start maintenance task - shared_manager already has one
            return

        # Otherwise, create new connection
        try:
            ECHO.debug(f"[cyan]{self.config_key}[/]: Connecting to cluster...")
            self.connection = await self._connect_to_any()
            self.channel_pool = Pool(self.connection.channel, max_size=CONFIG[self.config_key]["POOL_SIZE"])
            # Keep reference to the maintenance task
            self._maintenance_task = asyncio.create_task(self._maintain_connection())
        except Exception as e:
            ECHO.error(f"[cyan]{self.config_key}:[/] Connection failed: {e}")
            raise
    
    async def publish_task(self, exchange_name: str, routing_key: str, payload: dict):
        """
        Improved publisher that supports custom exchanges and routing keys.
        """
        ECHO.debug(f"[cyan]rabbit:[/] publishing...")
        if not self.channel_pool:
            raise RuntimeError(f"[cyan]{self.config_key}:[/] Channel pool not initialized.")

        async with self.channel_pool.acquire() as channel:
            ECHO.debug(f"[cyan]rabbit:[/] publishing... acquired channel...")
            # If exchange_name is empty, it uses the Default Exchange (Direct to Queue)
            # If exchange_name is provided, it uses your Topic/Fanout exchange
            exchange = await channel.get_exchange(exchange_name, ensure=False)
            
            await exchange.publish(
                aio_pika.Message(
                    body=json.dumps(payload).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    content_type="application/json"
                ),
                routing_key=routing_key,
            )
            # If this doesn't succeed increase pool size
            ECHO.debug(f"[cyan]rabbit:[/] publish success...")

    async def _connect_to_any(self, timeout=10) -> AbstractRobustConnection:
        """Try connecting to any available node (randomized for load distribution)."""
        if not self._nodes:
            raise RuntimeError("No RabbitMQ nodes configured.")

        urls = self._nodes[:]
        random.shuffle(urls)
        last_exc = None

        for url in urls:
            try:
                ECHO.debug(f"[cyan]rabbit:[/] Trying node: [bold]{_mask_url(url)}[/]")
                conn = await aio_pika.connect_robust(url, timeout=timeout)
                ECHO.info(f"[cyan]rabbit:[/] Connected to {_mask_url(url)}")
                return conn
            except Exception as e:
                ECHO.warning(f"[cyan]rabbit:[/] Failed to connect {_mask_url(url)}: {e}")
                last_exc = e
                continue

        raise RuntimeError("Failed to connect to any RabbitMQ node.") from last_exc

    async def _maintain_connection(self):
        """Background task to monitor and auto-reconnect."""
        while not self._stop_event.is_set():
            try:
                if not self.connection or self.connection.is_closed:
                    ECHO.warning("[cyan]rabbit:[/] Connection lost. Reconnecting...")
                    self.connection = await self._connect_to_any()
                    self.channel_pool = Pool(self.connection.channel, max_size=CONFIG[self.config_key]["POOL_SIZE"])
                    ECHO.info("[cyan]rabbit:[/] Reconnected successfully.")
            except Exception as e:
                ECHO.error(f"[cyan]rabbit:[/] Reconnect failed: {e}")

            await asyncio.sleep(self._reconnect_delay)

    async def close(self):
        """Gracefully close the connection and background monitor."""
        self._stop_event.set()
        
        # Cancel the maintenance task if it exists
        if self._maintenance_task and not self._maintenance_task.done():
            self._maintenance_task.cancel()
            try:
                await self._maintenance_task
            except asyncio.CancelledError:
                pass
        
        try:
            if self.channel_pool:
                await self.channel_pool.close()
                ECHO.debug("[cyan]rabbit:[/] Channel pool closed.")
            if self.connection and not self.connection.is_closed:
                await self.connection.close()
                ECHO.info("[cyan]rabbit:[/] Connection closed.")
        except Exception as e:
            ECHO.warning(f"[cyan]rabbit:[/] Error during close: {e}")

    async def setup_topology(self, config: TopologyConfig):
        """Declare and bind all exchanges and queues defined in the TopologyConfig."""
        if not self.connection:
            raise RuntimeError("RabbitMQ connection not established yet.")

        async with self.channel_pool.acquire() as channel:
            
            ECHO.info("[cyan]rabbit:[/] Deploying shared RabbitMQ topology...")

            # 1. Declare Exchanges (Idempotent)
            exchanges = {}
            for ex in config.exchanges:
                exchange = await channel.declare_exchange(
                    ex.name,
                    ex.kind,
                    durable=True,
                    auto_delete=False,
                )
                exchanges[ex.name] = exchange
                ECHO.debug(f"[cyan]rabbit:[/] Declared exchange: [magenta]{ex.name}[/]")

            # 2. Declare Queues (Idempotent)
            queues = {}
            for q in config.queues:
                # Start with empty arguments dict
                arguments = {}
                
                # Add queue type if quorum
                if q.queue_type == "quorum":
                    arguments["x-queue-type"] = "quorum"
                
                # Merge in any additional arguments from YAML (DLX, TTL, etc.)
                # This ensures DLX settings and other custom args are included
                if q.arguments:
                    arguments.update(q.arguments)
                    ECHO.debug(f"[cyan]rabbit:[/] Adding custom arguments for {q.name}: {q.arguments}")
                
                queue = await channel.declare_queue(
                    q.name,
                    durable=True,
                    auto_delete=False,
                    arguments=arguments,
                )
                queues[q.name] = queue
                ECHO.debug(f"[cyan]rabbit:[/] Declared {q.queue_type} queue: [magenta]{q.name}[/] with args: {arguments}")

            # 3. Apply Bindings
            for b in config.bindings:
                if b.destination_type == "queue":
                    if b.destination in queues and b.source in exchanges:
                        queue_obj = queues[b.destination]
                        exchange_obj = exchanges[b.source]
                        
                        await queue_obj.bind(
                            exchange_obj, 
                            routing_key=b.routing_key,
                        )
                        ECHO.debug(f"[cyan]rabbit:[/] Bound Q [magenta]{b.destination}[/] to E [magenta]{b.source}[/] with key '{b.routing_key}'")
                    else:
                        ECHO.warning(f"[cyan]rabbit:[/] Skipping bind: Source E or Dest Q not found: {b.source} -> {b.destination}")
            
                elif b.destination_type == "exchange":
                    if b.destination in exchanges and b.source in exchanges:
                        dest_exchange_obj = exchanges[b.destination]
                        source_exchange_obj = exchanges[b.source]
                        
                        await dest_exchange_obj.bind(
                            source_exchange_obj, 
                            routing_key=b.routing_key,
                        )
                        ECHO.debug(f"[cyan]rabbit:[/] Bound E [magenta]{b.destination}[/] to E [magenta]{b.source}[/] with key '{b.routing_key}'")
                    else:
                        ECHO.warning(f"[cyan]rabbit:[/] Skipping E2E bind: Source or Dest E not found: {b.source} -> {b.destination}")

            ECHO.info("[cyan]rabbit:[/] Shared topology deployment complete.")

    def get_channel_pool(self) -> Pool:
            """Returns the channel pool for consumers to use."""
            if not self.channel_pool:
                ECHO.warning(f"[cyan]rabbit:[/] An error occurred!")
                raise RuntimeError("RabbitManager is not connected or channel pool is not initialized.")
            return self.channel_pool

# Global singleton
RMQ = RabbitManager("RMQ")