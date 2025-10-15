# Project Gateway — Supplier Onboarding (Kafka + MongoDB Atlas)

This repository contains a minimal event-driven demo with four stages:

1. Submission (app-service)
2. Vetting (vetting-service)
3. Audit (audit-service)
4. Activation (activation-service)

Each stage consumes a topic, updates a single MongoDB document (the digital thread), and produces the next topic.

## Prerequisites

- **Docker Desktop** - [Install Docker Desktop](https://www.docker.com/products/docker-desktop/) to use `docker-compose` commands
- **Node.js** - Version 16 or higher
- **MongoDB Atlas** - Create a free cluster at [cloud.mongodb.com](https://cloud.mongodb.com)

## Quick Start

1. **Set up MongoDB Atlas connection**:

   - Copy `.env.example` to `.env`
   - Replace the `MONGO_URI` placeholder with your actual MongoDB Atlas connection string:
     ```bash
     MONGO_URI=mongodb+srv://<username>:<password>@<cluster-url>/<cluster_name>?retryWrites=true&w=majority
     ```
2. **Install dependencies**:

   ```bash
   npm install
   ```
3. **Start all services with Docker Compose**:

   ```bash
   docker-compose up -d
   ```

   This will start:

   - Redpanda (Kafka-compatible broker)
   - All four application services (app, vetting, audit, activation)
   - Redpanda Console UI (view messages at http://localhost:8080)
4. **Submit a sample application**:

   **Using cURL**:
   ```bash
   curl -X POST http://localhost:3000/applications \
     -H 'Content-Type: application/json' \
     -d '{"companyName":"Acme Robotics","certifications":["ISO9001"],"components":["servo","encoder"]}'
   ```

   **Using Postman**:
   - Method: `POST`
   - URL: `http://localhost:3000/applications`
   - Headers:
     - Key: `Content-Type`
     - Value: `application/json`
   - Body (raw JSON):
     ```json
     {
       "companyName": "Acme Robotics",
       "certifications": ["ISO9001"],
       "components": ["servo", "encoder"]
     }
     ```

5. **Monitor the pipeline**:

   - View logs: `docker-compose logs -f app`
   - Check Kafka messages: Open http://localhost:8080 (Redpanda Console)
   - Verify MongoDB: Check your Atlas cluster for the `applications` collection

## Viewing Status Transitions

To see intermediate statuses (PENDING_REVIEW → AUDIT_SCHEDULED → AUDIT_PASSED → ACTIVE):

- **Option 1**: Open Redpanda Console at http://localhost:8080 and browse the topics to see event flow
- **Option 2**: Check MongoDB Atlas - documents are updated in real-time as they move through stages
- **Option 3**: View service logs: `docker-compose logs -f`

## Files

See the `services/`, `models/`, and `common/` folders for code.

## Stopping Services

```bash
docker-compose down
```
