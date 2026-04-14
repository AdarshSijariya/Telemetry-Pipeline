##  Component 1: Decoy (Honeypot Emitter)

The decoy component **simulates** a deception technology honeypot. It runs in a **continuous loop**, emitting realistic-looking security events simultaneously to both stdout and a local log file `(decoy_output.log)`. The current implementation is an **incomplete skeleton**.

### Your Tasks:
Configure **Dual-Output Logging**: Implement setup_logger() to write logs to both stdout (so the Docker socket can capture them) and a **rolling log file** on disk. The file logger must be configured with a maximum size of 1MB, keeping up to 3 backups.

Enhance Telemetry Realism: The provided RAW_EVENTS list is basic. Add at least 5 new, **highly realistic honeypot signals** to the list (e.g., port scans, credential stuffing, lateral movement, exfiltration attempts, or suspicious SQL queries).

Implement the Emission Loop: Update the main() function to **randomly select and emit these events** continuously using your configured logger.

## Component 2: Agent (Dual-Source Log Capture)
The agent acts as a **lightweight daemon** responsible for capturing logs from the decoy service from two distinct sources concurrently, formatting them, and forwarding them to a **RabbitMQ** message broker.

### Your Tasks:
Implement **Docker Socket Tailing**: Complete the `tail_docker_logs` function in `agent/app.py`. The agent must read the local Docker socket `(/var/run/docker.sock)`, resolve the container defined in CONFIG, and stream its stdout in real-time (follow=true). Note: You must properly strip the 8-byte Docker multiplex header from each chunk before yielding the decoded line.

Implement **Resilient File Tailing**: Complete the tail_file_logs function. The agent must behave like tail -f to continuously read the shared log file. It should wait for the file to exist, seek to the end upon opening (**ignoring historical data)**, and yield new lines. Crucially, it must gracefully detect and recover from log rotation (e.g., detecting file shrinkage or inode changes).

Process and Publish: Complete the process_and_publish function. Read the target exchange and routing key from CONFIG, format the ingested lines into a structured JSON payload `({"source": source_name, "raw_log": clean_line})`, and publish them using the shared `RMQ.publish_task()` method.

**Orchestrate Concurrency**: Update main() to connect to RabbitMQ, deploy the topology, and run both tailing tasks concurrently using asyncio.gather().

## Component 3: Backend (Consumer & REST API)
The backend is an **asynchronous application** that ingests the telemetry stream from RabbitMQ, persists it to MongoDB, and serves the data via a REST API.

### Your Tasks:
Implement the **RMQ Consumer**: Complete the `consume_logs(db)` background task. It must get a channel from the active RMQ connection, declare/get the **telemetry_queue**, parse incoming JSON messages, and insert them directly into the logs collection of the database.

Manage Application Lifespan: Complete the FastAPI **lifespan context manager**. Connect to MongoDB (storing the reference in app.state.db), connect to RabbitMQ, apply the topology, and launch the consumer as a background task. Ensure all connections and tasks are gracefully closed on shutdown.

Expose the REST API: Complete the **GET /logs** endpoint to query the database using the provided skip and limit parameters, returning a list of structured LogResponse objects.

## Component 4: Infrastructure & Orchestration
The pipeline is orchestrated using `docker-compose.yml`. You must wire the infrastructure and application components together so they can be launched with a single command.

### Your Tasks:
Define Infrastructure: Add MongoDB and RabbitMQ to the compose file using official images. Expose their standard ports (27017 and 5672/15672) so they are accessible for local testing.

Wire the Applications: Define the decoy, agent, and backend services. Ensure they build from their respective Dockerfiles using the repository root as the build context.

Configure the Environment: Load the `.env` file and set the correct depends_on ordering (infrastructure must be healthy before applications start).

Mount Volumes: Ensure the agent has read-only access to `/var/run/docker.sock` and shares a volume with the decoy container to access decoy_output.log.

PS: `.env` has been added for your convenience