# Shipment Tracking System

A comprehensive shipment tracking system built with FastAPI, MongoDB, and Apache Kafka. This system manages the complete lifecycle of shipments from creation to delivery, with real-time event processing and status updates.

## 🚀 Features

- **Complete Shipment Lifecycle Management**: Track shipments through all stages from creation to delivery
- **Real-time Event Processing**: Uses Apache Kafka for event-driven architecture
- **RESTful API**: Clean and intuitive API endpoints for all operations
- **MongoDB Integration**: Robust data persistence with MongoDB
- **Status Tracking**: Comprehensive status management with validation
- **Event Chaining**: Automatic progression through shipment stages via Kafka events

## 📋 Shipment Status Flow

1. **IN_TRANSIT_TO_PORT** - Initial status when shipment is created
2. **AWAITING_CUSTOMS** - Shipment has arrived at destination port
3. **CLEARED_CUSTOMS** - Customs clearance completed
4. **DELIVERED** - Final delivery completed
5. **CANCELLED** - Shipment cancelled (can occur at any stage)

## 🛠️ Tech Stack

- **Backend**: FastAPI (Python 3.9+)
- **Database**: MongoDB
- **Message Queue**: Apache Kafka
- **Containerization**: Docker & Docker Compose
- **Dependencies**: Pydantic, PyMongo, Confluent Kafka, Requests
- **API Documentation**: Swagger UI & ReDoc
- **Data Validation**: Pydantic models

## 📦 Prerequisites

- Python 3.9 or higher
- Docker and Docker Compose
- MongoDB (local or Docker)
- Apache Kafka (via Docker Compose)

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone <repository-url>
cd "Shipment Tracking"
```

### 2. Set Up Virtual Environment

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Infrastructure Services

```bash
# Start Kafka and Zookeeper
docker-compose up -d

# Wait for services to be ready (about 30-60 seconds)
```

### 5. Start MongoDB

```bash
# Using Docker (recommended)
docker run -d -p 27017:27017 --name mongodb mongo:latest

# Or start your local MongoDB instance
# Make sure MongoDB is running on port 27017
```

### 6. Start the Application

```bash
# Start the FastAPI server
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### 7. Start Kafka Consumers (Optional)

```bash
# In a separate terminal, start the Kafka event consumers
# This enables automatic shipment progression through stages
python kafka_utils.py
```

### 8. Verify Installation

```bash
# Test the API is running
curl http://localhost:8000/docs

# Or open in browser: http://localhost:8000/docs
```

## 📚 API Documentation

Once the application is running, you can access:

- **Swagger UI (Interactive API Docs)**: http://localhost:8000/docs
- **ReDoc Documentation**: http://localhost:8000/redoc
- **Postman Collection**: Import the API endpoints for testing (recommended for development)

## 🔌 API Endpoints

### Create Shipment
```http
POST /shipments
Content-Type: application/json

{
  "origin": "New York, USA",
  "destination": "London, UK"
}
```

**Response:**
```json
{
  "shipment_id": "123e4567-e89b-12d3-a456-426614174000",
  "tracking_number": "TRK12345678",
  "status": "IN_TRANSIT_TO_PORT"
}
```

### Get Shipment
```http
GET /shipments/{shipment_id}
```

**Response:**
```json
{
  "shipment_id": "123e4567-e89b-12d3-a456-426614174000",
  "tracking_number": "TRK12345678",
  "status": "IN_TRANSIT_TO_PORT",
  "origin": "New York, USA",
  "destination": "London, UK",
  "timestamps": {
    "created_at": "2024-01-15T10:30:00Z",
    "updated_at": "2024-01-15T10:30:00Z"
  }
}
```

### Update Shipment Status

#### Arrive at Port
```http
POST /shipments/{shipment_id}/arrive_port
```

**Response:**
```json
{
  "message": "Shipment 123e4567-e89b-12d3-a456-426614174000 arrived at destination port and is awaiting customs.",
  "shipment": { ... }
}
```

#### Clear Customs
```http
POST /shipments/{shipment_id}/clear_customs
```

**Response:**
```json
{
  "message": "Shipment 123e4567-e89b-12d3-a456-426614174000 cleared customs successfully.",
  "shipment": { ... }
}
```

#### Deliver Shipment
```http
POST /shipments/{shipment_id}/deliver
```

**Response:**
```json
{
  "message": "Shipment 123e4567-e89b-12d3-a456-426614174000 delivered successfully.",
  "shipment": { ... }
}
```

#### Cancel Shipment
```http
POST /shipments/{shipment_id}/cancel
```

**Response:**
```json
{
  "message": "Shipment 123e4567-e89b-12d3-a456-426614174000 has been cancelled",
  "shipment": { ... }
}
```

## 🏗️ Project Structure

```
Shipment Tracking/
├── main.py                 # FastAPI application and endpoints
├── models.py              # Pydantic models and data validation
├── config.py              # MongoDB configuration
├── kafka_utils.py         # Kafka producer and consumer logic
├── docker-compose.yml     # Kafka and Zookeeper services
├── requirements.txt       # Python dependencies
├── .gitignore            # Git ignore rules
├── venv/                 # Python virtual environment (excluded from git)
└── README.md             # This file
```

## 🔄 Event-Driven Architecture

The system uses Apache Kafka for event-driven processing:

- **shipments_created**: Triggered when a new shipment is created
- **shipments_arrived**: Triggered when shipment arrives at port
- **shipments_cleared**: Triggered when customs clearance is completed
- **shipments_delivered**: Triggered when shipment is delivered
- **shipments_cancelled**: Triggered when shipment is cancelled

## 🗄️ Database Collections

- **shipments**: Active shipments in progress
- **delivered_shipments**: Successfully delivered shipments
- **cancelled_shipments**: Cancelled shipments

## 🧪 Testing the API

### Using Postman (Recommended)

1. **Import the API**: Use the base URL `http://localhost:8000`
2. **Create a Collection** with the following requests:

#### Create Shipment
- **Method**: POST
- **URL**: `http://localhost:8000/shipments`
- **Headers**: `Content-Type: application/json`
- **Body** (raw JSON):
```json
{
  "origin": "New York, USA",
  "destination": "London, UK"
}
```

#### Get Shipment
- **Method**: GET
- **URL**: `http://localhost:8000/shipments/{shipment_id}`
- **Replace** `{shipment_id}` with actual ID from create response

#### Progress Through Stages
- **Arrive at Port**: POST `http://localhost:8000/shipments/{shipment_id}/arrive_port`
- **Clear Customs**: POST `http://localhost:8000/shipments/{shipment_id}/clear_customs`
- **Deliver**: POST `http://localhost:8000/shipments/{shipment_id}/deliver`
- **Cancel**: POST `http://localhost:8000/shipments/{shipment_id}/cancel`

### Using cURL (Alternative)

#### Create a Test Shipment

```bash
curl -X POST "http://localhost:8000/shipments" \
     -H "Content-Type: application/json" \
     -d '{
       "origin": "New York, USA",
       "destination": "London, UK"
     }'
```

**Expected Response:**
```json
{
  "shipment_id": "123e4567-e89b-12d3-a456-426614174000",
  "tracking_number": "TRK12345678",
  "status": "IN_TRANSIT_TO_PORT"
}
```

#### Check Shipment Status

```bash
curl -X GET "http://localhost:8000/shipments/{shipment_id}"
```

#### Progress Through Stages

```bash
# 1. Arrive at port (changes status to AWAITING_CUSTOMS)
curl -X POST "http://localhost:8000/shipments/{shipment_id}/arrive_port"

# 2. Clear customs (changes status to CLEARED_CUSTOMS)
curl -X POST "http://localhost:8000/shipments/{shipment_id}/clear_customs"

# 3. Deliver (changes status to DELIVERED)
curl -X POST "http://localhost:8000/shipments/{shipment_id}/deliver"
```

#### Cancel a Shipment

```bash
# Cancel at any stage
curl -X POST "http://localhost:8000/shipments/{shipment_id}/cancel"
```

### Complete Workflow Example (cURL)

```bash
# 1. Create shipment
SHIPMENT_RESPONSE=$(curl -s -X POST "http://localhost:8000/shipments" \
  -H "Content-Type: application/json" \
  -d '{"origin": "New York, USA", "destination": "London, UK"}')

# 2. Extract shipment_id
SHIPMENT_ID=$(echo $SHIPMENT_RESPONSE | jq -r '.shipment_id')

# 3. Check initial status
curl -X GET "http://localhost:8000/shipments/$SHIPMENT_ID"

# 4. Progress through stages
curl -X POST "http://localhost:8000/shipments/$SHIPMENT_ID/arrive_port"
curl -X POST "http://localhost:8000/shipments/$SHIPMENT_ID/clear_customs"
curl -X POST "http://localhost:8000/shipments/$SHIPMENT_ID/deliver"
```

## 🔧 Configuration

### Environment Variables

You can customize the following settings by creating a `.env` file:

```env
MONGODB_URL=mongodb://localhost:27017/
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
API_BASE_URL=http://localhost:8000
```

### MongoDB Configuration

The application connects to MongoDB at `mongodb://localhost:27017/` by default. Update `config.py` to change the connection string.

### Kafka Configuration

Kafka is configured to run on `localhost:9092`. Update `kafka_utils.py` to change the bootstrap servers.

## 🐳 Docker Deployment

### Using Docker Compose

```yaml
# Add to docker-compose.yml
services:
  app:
    build: .
    ports:
      - "8000:8000"
    depends_on:
      - mongodb
      - kafka
    environment:
      - MONGODB_URL=mongodb://mongodb:27017/
      - KAFKA_BOOTSTRAP_SERVERS=kafka:9092

  mongodb:
    image: mongo:latest
    ports:
      - "27017:27017"
    volumes:
      - mongodb_data:/data/db

volumes:
  mongodb_data:
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Troubleshooting

### Common Issues

1. **MongoDB Connection Error**: 
   - Ensure MongoDB is running: `docker ps | grep mongo`
   - Check connection: `mongosh mongodb://localhost:27017/`
   - Verify port 27017 is not blocked

2. **Kafka Connection Error**: 
   - Check if Kafka and Zookeeper are running: `docker-compose ps`
   - Wait for services to fully start (30-60 seconds)
   - Check logs: `docker-compose logs kafka`

3. **Port Already in Use**: 
   - Change the port: `uvicorn main:app --reload --port 8001`
   - Stop conflicting services: `netstat -ano | findstr :8000`

4. **Python Import Errors**:
   - Ensure virtual environment is activated
   - Reinstall dependencies: `pip install -r requirements.txt`

5. **Kafka Consumer Not Working**:
   - Ensure Kafka is running before starting consumers
   - Check topic creation: `docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092`

### Logs

Check application logs for detailed error information:
- **FastAPI logs**: Displayed in the terminal running `uvicorn`
- **Kafka logs**: `docker-compose logs kafka`
- **MongoDB logs**: `docker logs mongodb`

### Health Checks

```bash
# Check if all services are running
curl http://localhost:8000/docs  # FastAPI
docker ps | grep mongo           # MongoDB
docker-compose ps                # Kafka & Zookeeper
```

## 📞 Support

For support and questions, please open an issue in the repository or contact the development team.

---

**Happy Shipping! 🚢📦**
