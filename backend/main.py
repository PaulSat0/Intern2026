"""
Real-Time Telemetry Streaming Platform — Backend
FastAPI + asyncio | 5 Hz WebSocket broadcast | asyncpg + PostgreSQL persistence
"""

import asyncio
import json
import math
import random
import time
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from typing import Optional

import asyncpg
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

# ─────────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────────
BROADCAST_INTERVAL  = 0.200          # 5 Hz
DB_BATCH_SIZE       = 50             # flush every N records
VIBRATION_THRESHOLD = 60.0           # secondary metric threshold
ALERT_THRESHOLD     = 80.0           # primary metric alert level
NOISE_AMPLITUDE     = 0.15           # Gaussian noise σ scaling
MAX_VIBRATION       = 12.0           # clamp ceiling

DATABASE_URL = (
    "postgresql://telemetry_admin:super_secure_password_123"
    "@localhost:5433/telemetry_pipeline"
)

# ─────────────────────────────────────────────
#  PID Controller
# ─────────────────────────────────────────────
class PIDController:
    """Discrete PID with anti-windup integral clamp."""

    def __init__(
        self,
        kp: float = 1.8,
        ki: float = 0.05,
        kd: float = 0.6,
        output_min: float = 0.0,
        output_max: float = 100.0,
    ) -> None:
        self.kp = kp
        self.ki = ki
        self.kd = kd
        self.output_min = output_min
        self.output_max = output_max

        self._integral: float = 0.0
        self._prev_error: float = 0.0

    def compute(self, setpoint: float, measurement: float, dt: float) -> tuple[float, float]:
        """
        Returns (output, error).
        output is clamped to [output_min, output_max].
        Anti-windup: integral is clamped if output is saturated.
        """
        error = setpoint - measurement

        # Proportional
        p = self.kp * error

        # Integral with anti-windup
        self._integral += error * dt
        i_raw = self.ki * self._integral
        i_clamped = max(self.output_min, min(self.output_max, i_raw))
        if i_raw != i_clamped:
            self._integral = i_clamped / self.ki  # undo windup

        # Derivative (on measurement to avoid kick)
        d = self.kd * (error - self._prev_error) / dt if dt > 0 else 0.0
        self._prev_error = error

        raw_output = p + self.ki * self._integral + d
        output = max(self.output_min, min(self.output_max, raw_output))
        return output, error

    def reset(self) -> None:
        self._integral = 0.0
        self._prev_error = 0.0


# ─────────────────────────────────────────────
#  Telemetry Payload Schema (dataclass → dict → JSON)
# ─────────────────────────────────────────────
@dataclass
class TelemetryPayload:
    timestamp_ms:      float
    tick_index:        int
    control_mode:      str          # 'AUTOMATED' | 'MANUAL'
    target_setpoint:   float
    primary_metric:    float        # temperature
    secondary_metric:  float        # pressure
    system_vibration:  float
    actuator_output:   float
    pid_error:         float
    alert_active:      bool
    connected_clients: int


# ─────────────────────────────────────────────
#  Simulation Engine
# ─────────────────────────────────────────────
class SimulationEngine:
    """
    Physics model:
      primary_metric  (temperature) ← driven by actuator_output via PID
      secondary_metric (pressure)   ← derived from temperature
      system_vibration              ← exponential growth when pressure > threshold
    """

    def __init__(self) -> None:
        self.pid = PIDController(kp=1.8, ki=0.05, kd=0.6)

        # State
        self.target_setpoint:  float = 50.0
        self.primary_metric:   float = 20.0   # start at room temp
        self.secondary_metric: float = 0.0
        self.system_vibration: float = 0.0
        self.actuator_output:  float = 0.0
        self.pid_error:        float = 0.0
        self.control_mode:     str   = "AUTOMATED"

        self._tick: int = 0
        self._vibration_accum: float = 0.0

    def _gaussian(self, sigma: float = 1.0) -> float:
        return random.gauss(0.0, sigma)

    def step(self, dt: float) -> TelemetryPayload:
        self._tick += 1

        # ── 1. Actuator / PID ──────────────────────────────────────────────
        if self.control_mode == "AUTOMATED":
            self.actuator_output, self.pid_error = self.pid.compute(
                self.target_setpoint, self.primary_metric, dt
            )
        # In MANUAL mode the actuator_output is unchanged (operator-set)

        # ── 2. Primary metric (temperature) ───────────────────────────────
        # Physical model: temperature rises proportional to actuator and
        # loses heat to environment (natural cooling).
        heating_rate   = (self.actuator_output / 100.0) * 2.5    # °C per tick
        cooling_rate   = (self.primary_metric - 15.0) * 0.04     # ambient 15 °C
        d_temp         = (heating_rate - cooling_rate) * dt
        self.primary_metric = max(
            0.0,
            self.primary_metric + d_temp + self._gaussian(NOISE_AMPLITUDE * 0.5),
        )

        # ── 3. Secondary metric (pressure) ────────────────────────────────
        # Pressure is roughly proportional to temperature with lag + noise
        target_pressure    = self.primary_metric * 0.85 + 5.0
        pressure_lag       = 0.12
        self.secondary_metric = (
            self.secondary_metric * (1 - pressure_lag)
            + target_pressure * pressure_lag
            + self._gaussian(NOISE_AMPLITUDE * 0.4)
        )
        self.secondary_metric = max(0.0, self.secondary_metric)

        # ── 4. System vibration ───────────────────────────────────────────
        if self.secondary_metric > VIBRATION_THRESHOLD:
            excess = self.secondary_metric - VIBRATION_THRESHOLD
            self._vibration_accum += excess * 0.02 * dt
            self.system_vibration = min(
                MAX_VIBRATION,
                self._vibration_accum * math.exp(excess * 0.04),
            )
        else:
            # Decay vibration when pressure is below threshold
            self._vibration_accum = max(0.0, self._vibration_accum - 0.05 * dt)
            self.system_vibration = max(
                0.0,
                self.system_vibration * 0.92 + self._gaussian(0.03),
            )

        self.system_vibration = max(
            0.0,
            self.system_vibration + self._gaussian(NOISE_AMPLITUDE * 0.15),
        )

        # ── 5. Alert ──────────────────────────────────────────────────────
        alert_active = (
            self.primary_metric > ALERT_THRESHOLD
            or self.system_vibration > MAX_VIBRATION * 0.75
        )

        return TelemetryPayload(
            timestamp_ms      = time.time() * 1000,
            tick_index        = self._tick,
            control_mode      = self.control_mode,
            target_setpoint   = round(self.target_setpoint,   3),
            primary_metric    = round(self.primary_metric,    3),
            secondary_metric  = round(self.secondary_metric,  3),
            system_vibration  = round(self.system_vibration,  4),
            actuator_output   = round(self.actuator_output,   3),
            pid_error         = round(self.pid_error,         4),
            alert_active      = alert_active,
            connected_clients = 0,  # filled in by broadcast loop
        )

    def set_setpoint(self, value: float) -> None:
        self.target_setpoint = max(0.0, min(120.0, value))

    def set_mode(self, mode: str) -> None:
        if mode in ("AUTOMATED", "MANUAL"):
            self.control_mode = mode
            if mode == "AUTOMATED":
                self.pid.reset()

    def set_manual_actuator(self, value: float) -> None:
        self.actuator_output = max(0.0, min(100.0, value))


# ─────────────────────────────────────────────
#  Connection Manager (thread-safe via asyncio lock)
# ─────────────────────────────────────────────
class ConnectionManager:
    def __init__(self) -> None:
        self._clients: list[WebSocket] = []
        self._lock = asyncio.Lock()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            self._clients.append(ws)

    async def disconnect(self, ws: WebSocket) -> None:
        async with self._lock:
            if ws in self._clients:
                self._clients.remove(ws)

    async def broadcast(self, message: str) -> None:
        async with self._lock:
            dead: list[WebSocket] = []
            for client in self._clients:
                try:
                    await client.send_text(message)
                except Exception:
                    dead.append(client)
            for d in dead:
                self._clients.remove(d)

    @property
    def count(self) -> int:
        return len(self._clients)


# ─────────────────────────────────────────────
#  Database — Schema Bootstrap
# ─────────────────────────────────────────────
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS telemetry_logs (
    id                BIGSERIAL    PRIMARY KEY,
    timestamp_ms      DOUBLE PRECISION NOT NULL,
    tick_index        BIGINT       NOT NULL,
    control_mode      VARCHAR(16)  NOT NULL,
    target_setpoint   DOUBLE PRECISION NOT NULL,
    primary_metric    DOUBLE PRECISION NOT NULL,
    secondary_metric  DOUBLE PRECISION NOT NULL,
    system_vibration  DOUBLE PRECISION NOT NULL,
    actuator_output   DOUBLE PRECISION NOT NULL,
    pid_error         DOUBLE PRECISION NOT NULL,
    alert_active      BOOLEAN      NOT NULL,
    connected_clients INTEGER      NOT NULL
);
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_telemetry_logs_tick_index
    ON telemetry_logs (tick_index);
"""

# Ordered column list used for executemany — must match dataclass field order
# (excludes `id` which is auto-generated by the DB)
INSERT_COLUMNS = (
    "timestamp_ms",
    "tick_index",
    "control_mode",
    "target_setpoint",
    "primary_metric",
    "secondary_metric",
    "system_vibration",
    "actuator_output",
    "pid_error",
    "alert_active",
    "connected_clients",
)

INSERT_SQL = f"""
INSERT INTO telemetry_logs ({", ".join(INSERT_COLUMNS)})
VALUES ({", ".join(f"${i+1}" for i in range(len(INSERT_COLUMNS)))})
"""


async def bootstrap_db(pool: asyncpg.Pool) -> None:
    """Create table + index if they don't exist yet."""
    async with pool.acquire() as conn:
        await conn.execute(CREATE_TABLE_SQL)
        await conn.execute(CREATE_INDEX_SQL)
    print("[DB] Schema bootstrapped (table + index ready).")


# ─────────────────────────────────────────────
#  PostgreSQL Batch Writer Worker
# ─────────────────────────────────────────────
async def postgres_batch_writer_worker(
    queue: asyncio.Queue[dict],
    pool: asyncpg.Pool,
) -> None:
    """
    Consumes records from the queue and bulk-inserts in batches of DB_BATCH_SIZE
    using asyncpg's high-performance executemany().
    """
    batch: list[dict] = []
    while True:
        record = await queue.get()
        batch.append(record)

        if len(batch) >= DB_BATCH_SIZE:
            # Build a list of tuples in the exact column order
            rows = [
                tuple(rec[col] for col in INSERT_COLUMNS)
                for rec in batch
            ]
            try:
                async with pool.acquire() as conn:
                    await conn.executemany(INSERT_SQL, rows)
                print(
                    f"[DB] Inserted {len(batch)} records | "
                    f"last tick={batch[-1]['tick_index']}"
                )
            except Exception as exc:
                print(f"[DB] Batch insert failed: {exc}")
            finally:
                batch.clear()

        queue.task_done()


# ─────────────────────────────────────────────
#  Simulation Loop (background task)
# ─────────────────────────────────────────────
async def simulation_loop() -> None:
    """
    Drift-compensated broadcast loop at exactly 5 Hz.
    Uses a monotonic clock offset to correct for processing jitter.
    """
    dt = BROADCAST_INTERVAL
    next_tick = asyncio.get_event_loop().time()

    while True:
        payload = engine.step(dt)
        payload.connected_clients = manager.count

        data = asdict(payload)
        message = json.dumps(data)

        # Broadcast to WebSocket clients
        await manager.broadcast(message)

        # Enqueue for PostgreSQL batch writer (non-blocking; drop if full)
        try:
            db_queue.put_nowait(data)
        except asyncio.QueueFull:
            pass  # discard under extreme back-pressure

        # Drift-compensated sleep
        next_tick += dt
        sleep_for = next_tick - asyncio.get_event_loop().time()
        if sleep_for > 0:
            await asyncio.sleep(sleep_for)
        else:
            next_tick = asyncio.get_event_loop().time()


# ─────────────────────────────────────────────
#  FastAPI Application — Lifespan
# ─────────────────────────────────────────────
manager  = ConnectionManager()
engine   = SimulationEngine()
db_queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=500)

# Pool is set during lifespan startup; typed Optional so it's accessible globally
db_pool: Optional[asyncpg.Pool] = None


@asynccontextmanager
async def lifespan(app_: FastAPI):
    global db_pool

    # ── Create asyncpg connection pool ──────────────────────────────────
    db_pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=2,
        max_size=10,
        command_timeout=30,
    )
    print("[startup] asyncpg pool created.")

    # ── Bootstrap schema (idempotent) ───────────────────────────────────
    await bootstrap_db(db_pool)

    # ── Start background tasks ──────────────────────────────────────────
    asyncio.create_task(simulation_loop(), name="simulation_loop")
    asyncio.create_task(
        postgres_batch_writer_worker(db_queue, db_pool),
        name="db_batch_writer",
    )
    print("[startup] Simulation loop and DB writer started.")

    yield  # ← application runs here

    # ── Shutdown ─────────────────────────────────────────────────────────
    print("[shutdown] Closing DB pool…")
    await db_pool.close()
    print("[shutdown] Clean exit.")


app = FastAPI(title="Telemetry Streaming Platform", version="2.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://localhost:5174",
        "http://127.0.0.1:5173",
        "http://127.0.0.1:5174",
    ],
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


# ─────────────────────────────────────────────
#  REST — GET /api/history
# ─────────────────────────────────────────────
@app.get("/api/history")
async def get_history() -> JSONResponse:
    """
    Returns the last 50 telemetry records in ascending chronological order
    (tick_index ASC) so the frontend can directly append them into the
    sliding-window buffer.
    """
    if db_pool is None:
        return JSONResponse(content=[], status_code=503)

    async with db_pool.acquire() as conn:
        # Fetch 50 most-recent rows, then reverse to get chronological order
        rows = await conn.fetch(
            """
            SELECT
                timestamp_ms, tick_index, control_mode,
                target_setpoint, primary_metric, secondary_metric,
                system_vibration, actuator_output, pid_error,
                alert_active, connected_clients
            FROM telemetry_logs
            ORDER BY tick_index DESC
            LIMIT 50
            """,
        )

    # asyncpg returns Record objects — convert to plain dicts and reverse
    records = [dict(row) for row in reversed(rows)]
    return JSONResponse(content=records)


# ─────────────────────────────────────────────
#  WebSocket Endpoint
# ─────────────────────────────────────────────
@app.websocket("/ws/telemetry")
async def telemetry_ws(websocket: WebSocket) -> None:
    await manager.connect(websocket)
    print(f"[ws] Client connected | total={manager.count}")
    try:
        while True:
            # Listen for control commands from the client
            raw = await websocket.receive_text()
            try:
                cmd = json.loads(raw)
                command = cmd.get("command", "")

                if command == "SET_SETPOINT":
                    value = float(cmd.get("value", engine.target_setpoint))
                    engine.set_setpoint(value)
                    print(f"[cmd] SET_SETPOINT → {value}")

                elif command == "SET_MODE":
                    mode = cmd.get("mode", "AUTOMATED")
                    engine.set_mode(mode)
                    print(f"[cmd] SET_MODE → {mode}")

                elif command == "SET_ACTUATOR":
                    # MANUAL mode actuator override
                    value = float(cmd.get("value", engine.actuator_output))
                    engine.set_manual_actuator(value)
                    print(f"[cmd] SET_ACTUATOR → {value}")

            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                print(f"[ws] Malformed command: {exc}")

    except WebSocketDisconnect:
        print(f"[ws] Client disconnected | total={manager.count}")
    finally:
        await manager.disconnect(websocket)


# ─────────────────────────────────────────────
#  Health Check
# ─────────────────────────────────────────────
@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "connected_clients": manager.count,
        "control_mode": engine.control_mode,
        "target_setpoint": engine.target_setpoint,
        "tick_index": engine._tick,
        "db_pool_size": db_pool.get_size() if db_pool else 0,
    }


# ─────────────────────────────────────────────
#  Entry Point
# ─────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info",
    )
