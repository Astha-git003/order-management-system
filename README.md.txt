Order Management System (Python + FastAPI + Docker + Kafka)
A microservices-based Order Management System with three Python FastAPI services: Inventory, Order, and Shipping. Each service owns its database, services communicate via REST and Kafka events, and everything runs via Docker Compose. This meets the requirement for a functional, containerized microservices project with event-driven communication and clear documentation.

Overview
Inventory Service: CRUD for products and stock management; owns its SQLite DB.

Order Service: Places orders, checks inventory, generates an invoice, and publishes order.created to Kafka; owns its SQLite DB.

Shipping Service: Consumes order.created events and creates shipping records; exposes shipping status endpoints; owns its SQLite DB.

Orchestration: Docker Compose for local development and demo; Kafka/Zookeeper included for eventing.

Automation: End-to-end test script validates the complete flow for submission/demo.

Architecture
Tech: FastAPI (Python), SQLite per service, REST + Kafka.

Topics: order.created (Order → Shipping).

Deployment: Docker Compose; ready to extend to Kubernetes later.

Assignment alignment: working functional project, APIs with docs, event flow, containerization, and reproducible steps.

Repository Structure
services/

inventory-service/ (app.py, requirements.txt, Dockerfile)

order-service/ (app.py, requirements.txt, Dockerfile)

shipping-service/ (app.py, requirements.txt, Dockerfile)

test-scripts/

test-system.py (E2E test runner)

docker-compose.yml

README.md

Prerequisites
Docker Desktop installed and “Engine running”.

Python 3.10+ if running tests/scripts outside containers (optional).

Quick Start (Docker Compose)
From the project root:

bash
docker compose up -d --build
Verify containers:

bash
docker compose ps
Should show “Up” and ports mapped:

Inventory: 8001 → 8001

Order: 8002 → 8002

Shipping: 8003 → 8003

Open Swagger docs:

Inventory: http://localhost:8001/docs

Order: http://localhost:8002/docs

Shipping: http://localhost:8003/docs

Run the end-to-end test:

bash
cd test-scripts
python test-system.py
What it does:

Creates sample products (Inventory)

Places an order (Order) → verifies inventory, returns invoice, emits order.created

Confirms Shipping record created after Kafka consumption

Core APIs
Inventory Service (http://localhost:8001)

GET /health

GET /products

GET /products/{id}

POST /products

PUT /products/{id}

PATCH /products/{id}/quantity

Order Service (http://localhost:8002)

GET /health

GET /orders

GET /orders/{id}

POST /orders

Shipping Service (http://localhost:8003)

GET /health

GET /shipping

GET /shipping/{order_id}

GET /shipping/tracking/{tracking_number}

PUT /shipping/{order_id}/status

POST /shipping (manual testing without Kafka)

Example curl Commands
Add a product:

bash
curl -X POST http://localhost:8001/products \
  -H "Content-Type: application/json" \
  -d '{"name":"Phone","price":499.0,"quantity":5,"description":"Smartphone"}'
Create an order (ensure product_id exists):

bash
curl -X POST http://localhost:8002/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_name":"Alice","customer_email":"a@b.com","items":[{"product_id":1,"quantity":1}]}'
Check shipping:

bash
curl http://localhost:8003/shipping/1
Implementation Notes
One database per service (SQLite) ensures isolation; no shared databases.

Order → Inventory via REST; Order → Shipping via Kafka events (order.created).

Shipping creates records with tracking number and estimated delivery.

Swagger UI available at /docs for each service.

Common Issues and Fixes
Docker engine unreachable:

Start Docker Desktop and wait for “Engine running”.

Build error “sqlite3 not found”:

Remove sqlite3 from requirements.txt (it’s in Python standard library).

404 on /health:

Ensure /health route exists and ports are mapped in docker-compose.yml.

Use ports 8001/8002/8003 directly if no API gateway is configured.

Kafka delay:

Shipping may take a few seconds to show a record; retry after 5–10 seconds.

Stop/Start
Stop all:

bash
docker compose down
Clean slate (remove volumes/images):

bash
docker compose down -v --rmi all
Rebuild and start:

bash
docker compose up -d --build
Rebuild a single service:

bash
docker compose build inventory-service
docker compose up -d inventory-service
Submission
Push code, Dockerfiles, docker-compose.yml, and test script to a public repository.


Future Enhancements (Optional Bonus)
Payment integration in Order service.

Simple UI (React/Angular) calling the service APIs.

Swap SQLite to Postgres/MySQL per service; add Kubernetes manifests later.