# Order Management System - Project Execution Plan

## Time Remaining: ~14 hours (9:12 PM to 11:00 AM IST)

## Overview
Building a microservices-based Order Management System with Docker and Kubernetes deployment.

## Project Structure
```
order-management-system/
├── services/
│   ├── inventory-service/
│   ├── order-service/
│   └── shipping-service/
├── k8s/
│   ├── databases/
│   ├── kafka/
│   └── ingress/
├── docker-compose.yml (for local testing)
├── README.md
└── test-scripts/
```

## Phase 1: Environment Setup (9:15 PM - 10:00 PM)

### Install Prerequisites
```bash
# Install Docker Desktop (if not installed)
# Install Minikube or enable Kubernetes in Docker Desktop
# Install kubectl
# Install Python 3.8+
```

### Create Project Structure
```bash
mkdir order-management-system
cd order-management-system
mkdir -p services/{inventory-service,order-service,shipping-service}
mkdir -p k8s/{databases,kafka,ingress}
mkdir test-scripts
```

### Initialize Git Repository
```bash
git init
echo "__pycache__/\n*.pyc\n.env\n.vscode/\nnode_modules/" > .gitignore
```

## Phase 2: Service Development (10:00 PM - 2:00 AM)

### 2.1 Inventory Service (10:00 PM - 10:45 PM)

Create `services/inventory-service/`:
- `app.py` - FastAPI application
- `models.py` - Database models
- `requirements.txt` - Dependencies
- `Dockerfile` - Container config

**Key Features:**
- REST API: GET /products, POST /products, PUT /products/{id}
- SQLite database for simplicity
- OpenAPI/Swagger docs at /docs
- Health check endpoint

### 2.2 Order Service (10:45 PM - 11:45 PM)

Create `services/order-service/`:
- `app.py` - FastAPI application
- `models.py` - Database models
- `kafka_producer.py` - Event publishing
- `requirements.txt`
- `Dockerfile`

**Key Features:**
- REST API: POST /orders, GET /orders/{id}
- Check inventory availability
- Generate simple JSON invoice
- Publish order events to Kafka
- Health check endpoint

### 2.3 Shipping Service (11:45 PM - 12:30 AM)

Create `services/shipping-service/`:
- `app.py` - FastAPI application
- `models.py` - Database models
- `kafka_consumer.py` - Event consumption
- `requirements.txt`
- `Dockerfile`

**Key Features:**
- Kafka consumer for order events
- REST API: GET /shipping/{order_id}
- Create shipping records
- Health check endpoint

### 2.4 Test Services Locally (12:30 AM - 1:00 AM)

Create `docker-compose.yml` for local testing:
- All three services
- PostgreSQL/SQLite databases
- Kafka + Zookeeper
- Test the complete flow

## Phase 3: Kubernetes Deployment (1:00 AM - 3:00 AM)

### 3.1 Database Manifests (1:00 AM - 1:30 AM)

Create `k8s/databases/`:
- `postgres-deployment.yml`
- `postgres-service.yml`
- `postgres-pvc.yml`

### 3.2 Kafka Manifests (1:30 AM - 2:00 AM)

Create `k8s/kafka/`:
- `zookeeper-deployment.yml`
- `kafka-deployment.yml`
- `kafka-service.yml`

### 3.3 Service Manifests (2:00 AM - 2:30 AM)

For each service, create:
- `{service}-deployment.yml`
- `{service}-service.yml`
- `{service}-configmap.yml`

### 3.4 Ingress Setup (2:30 AM - 3:00 AM)

Create `k8s/ingress/`:
- `ingress.yml` - Route traffic to services
- `nginx-controller.yml` (if needed)

## Phase 4: Integration & Testing (3:00 AM - 6:00 AM)

### 4.1 Deploy to Kubernetes (3:00 AM - 4:00 AM)

```bash
# Start minikube
minikube start

# Apply all manifests
kubectl apply -f k8s/databases/
kubectl apply -f k8s/kafka/
kubectl apply -f k8s/services/
kubectl apply -f k8s/ingress/

# Check deployments
kubectl get pods
kubectl get services
```

### 4.2 Create Test Scripts (4:00 AM - 5:00 AM)

Create `test-scripts/`:
- `test-flow.py` - End-to-end test
- `sample-data.json` - Test products/orders
- `postman-collection.json` - API testing

### 4.3 End-to-End Testing (5:00 AM - 6:00 AM)

Test complete flow:
1. Add products via Inventory API
2. Place orders via Order API
3. Verify shipping records via Shipping API
4. Check Kafka message flow

## Phase 5: Documentation & Submission (6:00 AM - 10:30 AM)

### 5.1 Create README.md (6:00 AM - 7:30 AM)

Include:
- Project overview
- Prerequisites installation
- Local setup with Docker Compose
- Kubernetes deployment steps
- API endpoints and usage
- Testing instructions
- Sample curl commands

### 5.2 Final Testing & Bug Fixes (7:30 AM - 9:30 AM)

- Test on fresh environment
- Fix any deployment issues
- Verify all endpoints work
- Check Swagger documentation

### 5.3 Repository Cleanup & Submission (9:30 AM - 10:30 AM)

- Clean up code and comments
- Push to GitHub with proper commits
- Create release/tag
- Submit link via assignment form

## Emergency Shortcuts (If Behind Schedule)

### Use SQLite Instead of PostgreSQL
- Simpler deployment
- No separate database containers needed
- Can be embedded in service containers

### Minimal Kafka Setup
- Use single Kafka instance
- Skip Zookeeper clustering
- Use simple topic configuration

### Skip Optional Features
- No authentication/authorization
- Basic JSON responses (skip PDF invoices)
- Minimal error handling
- Skip advanced logging

## Key Commands Reference

### Docker
```bash
docker build -t service-name .
docker run -p 8000:8000 service-name
```

### Kubernetes
```bash
kubectl apply -f manifest.yml
kubectl get pods
kubectl logs pod-name
kubectl port-forward service/service-name 8000:8000
```

### Testing
```bash
curl -X POST http://localhost:8000/products -H "Content-Type: application/json" -d '{"name":"laptop","price":1000,"quantity":10}'
```

## Success Criteria Checklist

- [ ] All three services running in Kubernetes
- [ ] Swagger docs accessible for each service
- [ ] Kafka message flow working
- [ ] End-to-end order flow functional
- [ ] README with clear setup instructions
- [ ] Repository pushed to GitHub
- [ ] Assignment submitted before 11:00 AM

## Contingency Plan

If major issues arise:
1. Fall back to Docker Compose deployment
2. Use REST calls instead of Kafka events
3. Focus on core functionality only
4. Document known limitations in README

Remember: A working simple system is better than a complex broken one!