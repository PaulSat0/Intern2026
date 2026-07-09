# Real-Time Telemetry Streaming Platform

A full-stack real-time telemetry dashboard built with **FastAPI**, **asyncpg**, **PostgreSQL**, **React 19**, and **Recharts**.

## Architecture

```
Intern/
├── backend/
│   ├── main.py            # FastAPI backend — physics engine, WebSocket, PostgreSQL
│   └── requirements.txt   # Python dependencies
└── frontend/
    ├── src/
    │   ├── App.tsx        # React 19 dashboard — useTelemetry hook, Recharts charts
    │   └── index.css      # Dark-mode design system
    ├── index.html
    └── vite.config.ts
```

## Features

- **5 Hz WebSocket stream** — drift-compensated simulation loop broadcasting at exactly 200ms intervals
- **PID Controller** — `kp=1.8, ki=0.05, kd=0.6` with anti-windup integral clamp driving a physics model (temperature → pressure → vibration)
- **PostgreSQL persistence** — asyncpg connection pool with `executemany` bulk inserts every 50 records
- **Historical seeding** — frontend fetches `/api/history` on load to pre-populate charts before WebSocket opens
- **Dark-mode dashboard** — glassmorphism UI with KPI cards, actuator gauge, PID error bar, and two live Recharts line graphs
- **Control API** — set target setpoint and toggle AUTOMATED / MANUAL mode via WebSocket commands

## Stack

| Layer | Technology |
|---|---|
| Backend | FastAPI, uvicorn, asyncpg |
| Database | PostgreSQL 15 (Docker) |
| Frontend | React 19, Vite, TypeScript |
| Charts | Recharts |
| Styling | Vanilla CSS (dark-mode design system) |

## Setup

### Prerequisites
- Python 3.12+
- Node.js 20+
- Docker Desktop

### 1. Start PostgreSQL
```bash
docker run -d \
  --name telemetry_postgres \
  -e POSTGRES_USER=telemetry_admin \
  -e POSTGRES_PASSWORD=super_secure_password_123 \
  -e POSTGRES_DB=telemetry_pipeline \
  -p 5433:5432 \
  postgres:15
```

### 2. Backend
```bash
cd backend
pip install -r requirements.txt
python main.py
# → http://localhost:8000
```

### 3. Frontend
```bash
cd frontend
npm install
npm run dev
# → http://localhost:5173
```

## API

| Endpoint | Description |
|---|---|
| `GET /health` | Server + DB pool status |
| `GET /api/history` | Last 50 telemetry records (chronological) |
| `WS /ws/telemetry` | Live 5Hz telemetry stream |

### WebSocket Commands
```json
{ "command": "SET_SETPOINT", "value": 75.0 }
{ "command": "SET_MODE", "mode": "MANUAL" }
{ "command": "SET_ACTUATOR", "value": 60.0 }
```
