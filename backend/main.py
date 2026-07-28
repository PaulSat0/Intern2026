"""
Real-Time Telemetry Streaming Platform — Backend
FastAPI + asyncio | 5 Hz WebSocket broadcast
asyncpg + PostgreSQL persistence | Isolation Forest anomaly detection
"""

import asyncio
import json
import math
import os
import random
import time
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from typing import Optional

import asyncpg
import numpy as np
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

# ─────────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────────
BROADCAST_INTERVAL  = 0.200          # 5 Hz
DB_BATCH_SIZE       = 50             # flush every N records
VIBRATION_THRESHOLD = 60.0           # secondary metric threshold
ALERT_THRESHOLD     = 80.0           # primary metric alert level
NOISE_AMPLITUDE     = 0.15           # Gaussian noise σ scaling
MAX_VIBRATION       = 12.0           # clamp ceiling

# Isolation Forest — contamination tuned for ~3% expected anomaly rate
IF_CONTAMINATION    = 0.03
IF_N_ESTIMATORS     = 100
# Minimum rows needed before we train; fall back to rule-based scoring below
IF_MIN_TRAIN_ROWS   = 50
# Feature columns used for inference
IF_FEATURES         = ["primary_metric", "secondary_metric", "system_vibration"]

# DATABASE_URL can be overridden via environment variable.
# Defaults to localhost:5433 for local development without Docker.
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://telemetry_admin:super_secure_password_123"
    "@localhost:5433/telemetry_pipeline",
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
#  Telemetry Payload Schema  (dataclass → dict → JSON)
#  Includes two new ML fields: anomaly_score + is_anomaly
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
    anomaly_score:     float        # Isolation Forest score (higher = more anomalous)
    is_anomaly:        bool         # True when model flags this frame


# ─────────────────────────────────────────────
#  Anomaly Detector  (wraps Isolation Forest)
# ─────────────────────────────────────────────
class AnomalyDetector:
    """
    Lightweight wrapper around scikit-learn IsolationForest.

    - train()   : fit scaler + model on historical feature matrix
    - score()   : return (anomaly_score, is_anomaly) for a single frame
    - is_ready  : False until training data is sufficient
    """

    def __init__(self) -> None:
        self._model:   Optional[IsolationForest] = None
        self._scaler:  Optional[StandardScaler]  = None
        self.is_ready: bool = False

    def train(self, rows: list[dict]) -> None:
        """
        Train on a list of record dicts fetched from the DB.
        Each dict must contain the IF_FEATURES keys.
        """
        if len(rows) < IF_MIN_TRAIN_ROWS:
            print(
                f"[ML] Only {len(rows)} rows — need ≥{IF_MIN_TRAIN_ROWS} to train. "
                "Using rule-based fallback."
            )
            return

        X = np.array(
            [[r[f] for f in IF_FEATURES] for r in rows],
            dtype=np.float64,
        )

        self._scaler = StandardScaler()
        X_scaled = self._scaler.fit_transform(X)

        self._model = IsolationForest(
            n_estimators=IF_N_ESTIMATORS,
            contamination=IF_CONTAMINATION,
            random_state=42,
            n_jobs=-1,
        )
        self._model.fit(X_scaled)
        self.is_ready = True
        print(
            f"[ML] Isolation Forest trained on {len(rows)} samples | "
            f"contamination={IF_CONTAMINATION} | estimators={IF_N_ESTIMATORS}"
        )

    def score(
        self,
        primary_metric: float,
        secondary_metric: float,
        system_vibration: float,
    ) -> tuple[float, bool]:
        """
        Returns (anomaly_score, is_anomaly).

        anomaly_score is normalised to [0, 1] where 1 = most anomalous.
        If the model is not trained yet, falls back to a simple rule-based score.
        """
        if not self.is_ready or self._model is None or self._scaler is None:
            return self._rule_based_score(primary_metric, secondary_metric, system_vibration)

        x = np.array([[primary_metric, secondary_metric, system_vibration]], dtype=np.float64)
        x_scaled = self._scaler.transform(x)

        # decision_function returns negative values for anomalies;
        # more negative = more anomalous. We flip and normalise to [0,1].
        raw = float(self._model.decision_function(x_scaled)[0])
        label = int(self._model.predict(x_scaled)[0])   # -1 = anomaly, 1 = normal

        # Normalise: map raw score so that the contamination threshold ≈ 0.5
        # Typical range is roughly [-0.5, 0.5]; clamp then shift.
        score = float(np.clip((-raw + 0.5), 0.0, 1.0))
        is_anomaly = (label == -1)
        return round(score, 4), is_anomaly

    @staticmethod
    def _rule_based_score(
        primary_metric: float,
        secondary_metric: float,
        system_vibration: float,
    ) -> tuple[float, bool]:
        """
        Heuristic fallback used before the model is trained.
        Combines threshold violations into a composite [0, 1] score.
        """
        temp_score  = max(0.0, (primary_metric  - ALERT_THRESHOLD)     / ALERT_THRESHOLD)
        press_score = max(0.0, (secondary_metric - VIBRATION_THRESHOLD) / VIBRATION_THRESHOLD)
        vib_score   = max(0.0, (system_vibration - MAX_VIBRATION * 0.75) / (MAX_VIBRATION * 0.25))
        composite   = min(1.0, (temp_score + press_score + vib_score) / 3.0)
        is_anomaly  = composite > 0.3
        return round(composite, 4), is_anomaly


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

    def step(self, dt: float, detector: "AnomalyDetector") -> TelemetryPayload:
        self._tick += 1

        # ── 1. Actuator / PID ──────────────────────────────────────────────
        if self.control_mode == "AUTOMATED":
            self.actuator_output, self.pid_error = self.pid.compute(
                self.target_setpoint, self.primary_metric, dt
            )
        # In MANUAL mode the actuator_output is unchanged (operator-set)

        # ── 2. Primary metric (temperature) ───────────────────────────────
        heating_rate   = (self.actuator_output / 100.0) * 2.5
        cooling_rate   = (self.primary_metric - 15.0) * 0.04
        d_temp         = (heating_rate - cooling_rate) * dt
        self.primary_metric = max(
            0.0,
            self.primary_metric + d_temp + self._gaussian(NOISE_AMPLITUDE * 0.5),
        )

        # ── 3. Secondary metric (pressure) ────────────────────────────────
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

        # ── 6. ML anomaly detection ───────────────────────────────────────
        anomaly_score, is_anomaly = detector.score(
            self.primary_metric,
            self.secondary_metric,
            self.system_vibration,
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
            anomaly_score     = anomaly_score,
            is_anomaly        = is_anomaly,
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
    id                BIGSERIAL        PRIMARY KEY,
    timestamp_ms      DOUBLE PRECISION NOT NULL,
    tick_index        BIGINT           NOT NULL,
    control_mode      VARCHAR(16)      NOT NULL,
    target_setpoint   DOUBLE PRECISION NOT NULL,
    primary_metric    DOUBLE PRECISION NOT NULL,
    secondary_metric  DOUBLE PRECISION NOT NULL,
    system_vibration  DOUBLE PRECISION NOT NULL,
    actuator_output   DOUBLE PRECISION NOT NULL,
    pid_error         DOUBLE PRECISION NOT NULL,
    alert_active      BOOLEAN          NOT NULL,
    connected_clients INTEGER          NOT NULL
);
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_telemetry_logs_tick_index
    ON telemetry_logs (tick_index);
"""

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
    # NOTE: anomaly_score and is_anomaly are NOT persisted to DB —
    # they are live inference results only. Keeping the schema stable.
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


async def fetch_training_data(pool: asyncpg.Pool) -> list[dict]:
    """
    Fetch up to 5000 most-recent rows to train the Isolation Forest.
    More data → better baseline. Cap to avoid memory pressure.
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT primary_metric, secondary_metric, system_vibration
            FROM telemetry_logs
            ORDER BY tick_index DESC
            LIMIT 5000
            """,
        )
    return [dict(r) for r in rows]


# ─────────────────────────────────────────────
#  PostgreSQL Batch Writer Worker
# ─────────────────────────────────────────────
async def postgres_batch_writer_worker(
    queue: asyncio.Queue[dict],
    pool: asyncpg.Pool,
) -> None:
    """
    Bulk-inserts telemetry frames into PostgreSQL via asyncpg executemany().
    anomaly_score / is_anomaly are not persisted (live-inference only).
    """
    batch: list[dict] = []
    while True:
        record = await queue.get()
        batch.append(record)

        if len(batch) >= DB_BATCH_SIZE:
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
    Each tick runs the physics engine → ML scoring → WebSocket broadcast.
    """
    dt = BROADCAST_INTERVAL
    next_tick = asyncio.get_event_loop().time()

    while True:
        # ── Physics step + ML scoring ──────────────────────────────────
        payload = engine.step(dt, detector)
        payload.connected_clients = manager.count

        data = asdict(payload)
        message = json.dumps(data)

        # ── Broadcast to WebSocket clients ─────────────────────────────
        await manager.broadcast(message)

        # ── Enqueue for DB (strip ML fields before persistence) ────────
        db_record = {k: v for k, v in data.items() if k in set(INSERT_COLUMNS)}
        try:
            db_queue.put_nowait(db_record)
        except asyncio.QueueFull:
            pass

        # ── Drift-compensated sleep ────────────────────────────────────
        next_tick += dt
        sleep_for = next_tick - asyncio.get_event_loop().time()
        if sleep_for > 0:
            await asyncio.sleep(sleep_for)
        else:
            next_tick = asyncio.get_event_loop().time()


# ─────────────────────────────────────────────
#  FastAPI Application — Globals + Lifespan
# ─────────────────────────────────────────────
manager   = ConnectionManager()
engine    = SimulationEngine()
detector  = AnomalyDetector()
db_queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=500)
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

    # ── Train Isolation Forest on historical data ────────────────────────
    print("[ML] Fetching historical data for Isolation Forest training…")
    training_rows = await fetch_training_data(db_pool)
    # Run CPU-bound training in a thread pool to avoid blocking the event loop
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, detector.train, training_rows)

    # ── Start background tasks ──────────────────────────────────────────
    asyncio.create_task(simulation_loop(),                             name="simulation_loop")
    asyncio.create_task(postgres_batch_writer_worker(db_queue, db_pool), name="db_batch_writer")
    print("[startup] Simulation loop and DB writer started.")

    yield  # ← application runs here

    # ── Shutdown ─────────────────────────────────────────────────────────
    print("[shutdown] Closing DB pool…")
    await db_pool.close()
    print("[shutdown] Clean exit.")


app = FastAPI(title="Telemetry Streaming Platform", version="3.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost",          # Nginx in Docker (port 80)
        "http://localhost:80",
        "http://localhost:5173",     # Vite dev server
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
    Returns the last 50 telemetry records in chronological order.
    Historical rows don't have ML scores so we backfill with 0 / False.
    """
    if db_pool is None:
        return JSONResponse(content=[], status_code=503)

    async with db_pool.acquire() as conn:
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

    records = []
    for row in reversed(rows):
        r = dict(row)
        # Backfill ML fields for historical records
        r["anomaly_score"] = 0.0
        r["is_anomaly"]    = False
        records.append(r)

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
        "status":          "ok",
        "connected_clients": manager.count,
        "control_mode":    engine.control_mode,
        "target_setpoint": engine.target_setpoint,
        "tick_index":      engine._tick,
        "db_pool_size":    db_pool.get_size() if db_pool else 0,
        "ml_model_ready":  detector.is_ready,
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
