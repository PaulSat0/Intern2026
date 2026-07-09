/**
 * Real-Time Telemetry Streaming Platform — App.tsx
 * React 19 + TypeScript + Recharts
 * useTelemetry hook:
 *   1. Fetches /api/history to pre-seed the 50-frame sliding-window buffer
 *   2. Opens WebSocket AFTER history loads so live frames append seamlessly
 */

import { useCallback, useEffect, useRef, useState, type FC, type ReactNode } from 'react';
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { NameType, ValueType } from 'recharts/types/component/DefaultTooltipContent';
import type { TooltipContentProps } from 'recharts/types/component/Tooltip';
import './index.css';

// ─────────────────────────────────────────────
//  1. Type Contract — mirrors backend JSON exactly
// ─────────────────────────────────────────────
interface TelemetryData {
  timestamp_ms:      number;
  tick_index:        number;
  control_mode:      'AUTOMATED' | 'MANUAL';
  target_setpoint:   number;
  primary_metric:    number;
  secondary_metric:  number;
  system_vibration:  number;
  actuator_output:   number;
  pid_error:         number;
  alert_active:      boolean;
  connected_clients: number;
}

type ConnectionStatus = 'CONNECTING' | 'LIVE' | 'DISCONNECTED';

// ─────────────────────────────────────────────
//  2. useTelemetry — history-seeded sliding window hook
//
//  Initialization order:
//    a) fetch() GET /api/history  → seed bufferRef + state (instant chart fill)
//    b) open WebSocket            → live frames append to the tail
//
//  CRITICAL: ref maintains 50-frame history; only ONE setState per tick.
// ─────────────────────────────────────────────
const HISTORY_SIZE  = 50;
const WS_URL        = 'ws://localhost:8000/ws/telemetry';
const HISTORY_URL   = 'http://localhost:8000/api/history';

function useTelemetry() {
  // Mutable sliding window — never triggers re-render on its own
  const historyRef = useRef<TelemetryData[]>([]);
  const wsRef      = useRef<WebSocket | null>(null);

  // Minimal reactive state (one setState per incoming frame)
  const [latest,  setLatest]  = useState<TelemetryData | null>(null);
  const [history, setHistory] = useState<TelemetryData[]>([]);
  const [status,  setStatus]  = useState<ConnectionStatus>('CONNECTING');

  // ── WebSocket connector (called AFTER history is loaded) ───────────
  const openWebSocket = useCallback(() => {
    setStatus('CONNECTING');
    const ws = new WebSocket(WS_URL);
    wsRef.current = ws;

    ws.onopen = () => setStatus('LIVE');

    ws.onmessage = (event: MessageEvent) => {
      const data: TelemetryData = JSON.parse(event.data as string);

      // Mutate the ref array — zero allocation on eviction
      const buf = historyRef.current;
      if (buf.length >= HISTORY_SIZE) {
        buf.shift();         // O(n) but n=50, negligible vs. DOM cost
      }
      buf.push(data);

      // Single state commit per tick — React batches these automatically
      setLatest(data);
      setHistory([...buf]); // shallow-copy to satisfy referential equality
    };

    ws.onclose = () => { setStatus('DISCONNECTED'); wsRef.current = null; };
    ws.onerror = () => { setStatus('DISCONNECTED'); ws.close(); };
  }, []);

  const sendCommand = useCallback((payload: Record<string, unknown>) => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify(payload));
    }
  }, []);

  // ── Async initialization: fetch history → then open WebSocket ──────
  useEffect(() => {
    let cancelled = false;

    async function init() {
      // Step 1 — Pre-fetch historical records
      try {
        const res = await fetch(HISTORY_URL);
        if (res.ok) {
          const records: TelemetryData[] = await res.json();
          if (!cancelled && records.length > 0) {
            // Seed the mutable buffer with the last HISTORY_SIZE records
            const seeded = records.slice(-HISTORY_SIZE);
            historyRef.current = [...seeded];

            // Commit initial state — charts are fully populated immediately
            setHistory([...seeded]);
            setLatest(seeded[seeded.length - 1]);
            console.log(`[history] Seeded ${seeded.length} frames from DB.`);
          }
        } else {
          console.warn(`[history] GET /api/history returned ${res.status}; starting fresh.`);
        }
      } catch (err) {
        // DB not ready yet — proceed with empty buffer
        console.warn('[history] Fetch failed, starting with empty buffer:', err);
      }

      // Step 2 — Open WebSocket now that the buffer is seeded
      if (!cancelled) {
        openWebSocket();
      }
    }

    init();

    return () => {
      cancelled = true;
      wsRef.current?.close();
    };
  }, [openWebSocket]);

  // ── Auto-reconnect on disconnect (re-opens WS only, not re-fetch) ──
  useEffect(() => {
    if (status !== 'DISCONNECTED') return;
    const id = setTimeout(openWebSocket, 2000);
    return () => clearTimeout(id);
  }, [status, openWebSocket]);

  return { latest, history, status, sendCommand };
}

// ─────────────────────────────────────────────
//  3. Recharts Custom Tooltip
//     CRITICAL: passed as function reference, NOT
//     <ChartTooltipContent /> — avoids React 19
//     "Invalid Hook Call" crash.
// ─────────────────────────────────────────────
function ChartTooltipContent({ active, payload, label }: TooltipContentProps<ValueType, NameType>) {
  if (!active || !payload?.length) return null;
  return (
    <div className="custom-tooltip">
      <div className="tooltip-label">Tick #{String(label)}</div>
      {payload.map((entry, i) => (
        <div key={i} className="tooltip-row">
          <span className="tooltip-swatch" style={{ background: String(entry.color ?? '') }} />
          <span className="tooltip-key">{String(entry.name ?? '')}</span>
          <span className="tooltip-val" style={{ color: String(entry.color ?? '') }}>
            {Number(entry.value ?? 0).toFixed(2)}
          </span>
        </div>
      ))}
    </div>
  );
}

// ─────────────────────────────────────────────
//  4. Sub-components
// ─────────────────────────────────────────────

// Connection Status Badge
interface StatusBadgeProps { status: ConnectionStatus; clients: number }
const StatusBadge: FC<StatusBadgeProps> = ({ status, clients }) => {
  const isLive = status === 'LIVE';
  return (
    <div className={`status-badge ${isLive ? 'connected' : 'disconnected'}`}>
      <span className={`status-dot ${isLive ? 'live' : ''}`} />
      {status === 'CONNECTING' && 'Connecting…'}
      {status === 'LIVE' && `Live · ${clients} client${clients !== 1 ? 's' : ''}`}
      {status === 'DISCONNECTED' && 'Reconnecting…'}
    </div>
  );
};

// KPI Stat Card
interface KpiCardProps {
  label:     string;
  value:     number;
  unit:      string;
  colorClass: string;
  cardClass:  string;
  alertOn?:  boolean;
  precision?: number;
}
const KpiCard: FC<KpiCardProps> = ({ label, value, unit, colorClass, cardClass, alertOn, precision = 1 }) => (
  <div className={`kpi-card ${cardClass} ${alertOn ? 'alert-on' : ''}`}>
    <div className="kpi-label">{label}</div>
    <div className={`kpi-value ${colorClass}`}>
      {value.toFixed(precision)}
      <span className="kpi-unit">{unit}</span>
    </div>
  </div>
);

// Actuator Gauge
interface GaugeProps { value: number; pidError: number }
const ActuatorGauge: FC<GaugeProps> = ({ value, pidError }) => {
  const pct     = Math.max(0, Math.min(100, value));
  const isWarn  = pct > 80;
  // Normalise PID error to -50..+50 for half-bar
  const errNorm = Math.max(-50, Math.min(50, pidError));

  return (
    <div className="gauge-wrapper">
      <div className="gauge-header">
        <div>
          <div className="gauge-label">Actuator Output</div>
          <div className={`gauge-value ${isWarn ? 'color-rose' : 'color-blue'}`}>
            {pct.toFixed(1)}<span className="kpi-unit">%</span>
          </div>
        </div>
        <div style={{ textAlign: 'right' }}>
          <div className="gauge-label">PID Error</div>
          <div className={`gauge-value ${pidError > 0 ? 'color-emerald' : 'color-rose'}`}
               style={{ fontSize: '1rem' }}>
            {pidError > 0 ? '+' : ''}{pidError.toFixed(2)}
          </div>
        </div>
      </div>

      {/* Actuator bar */}
      <div className="gauge-track">
        <div
          className={`gauge-fill ${isWarn ? 'warning' : ''}`}
          style={{ width: `${pct}%` }}
        />
      </div>
      <div className="gauge-ticks">
        {['0', '25', '50', '75', '100'].map(t => (
          <span key={t} className="gauge-tick-label">{t}</span>
        ))}
      </div>

      <div className="divider" />

      {/* PID Error bar */}
      <div className="pid-bar">
        <div className="gauge-label">PID Error (centered)</div>
        <div className="pid-track">
          <div className="pid-center-line" />
          <div
            className={`pid-fill ${errNorm >= 0 ? 'positive' : 'negative'}`}
            style={{ width: `${Math.abs(errNorm)}%` }}
          />
        </div>
      </div>
    </div>
  );
};

// Control Panel
interface ControlPanelProps {
  mode:       'AUTOMATED' | 'MANUAL';
  setpoint:   number;
  onSetpoint: (v: number) => void;
  onMode:     (m: 'AUTOMATED' | 'MANUAL') => void;
}
const ControlPanel: FC<ControlPanelProps> = ({ mode, setpoint, onSetpoint, onMode }) => {
  const [inputVal, setInputVal] = useState(setpoint.toFixed(1));

  // Sync input when setpoint changes from outside
  useEffect(() => { setInputVal(setpoint.toFixed(1)); }, [setpoint]);

  const handleSubmit = () => {
    const parsed = parseFloat(inputVal);
    if (!isNaN(parsed)) onSetpoint(parsed);
  };

  const handleKey = (e: React.KeyboardEvent) => {
    if (e.key === 'Enter') handleSubmit();
  };

  return (
    <div className="control-panel">
      {/* Mode toggle */}
      <div className="control-row">
        <div className="control-label">
          Control Mode
          <span className={`mode-badge ${mode === 'AUTOMATED' ? 'automated' : 'manual'}`}>
            <span style={{ width: 5, height: 5, borderRadius: '50%', background: 'currentColor' }} />
            {mode}
          </span>
        </div>
        <div className="mode-row">
          <button
            id="btn-mode-auto"
            className={`btn-mode auto ${mode === 'AUTOMATED' ? 'active' : ''}`}
            onClick={() => onMode('AUTOMATED')}
          >
            ⚙ Automated
          </button>
          <button
            id="btn-mode-manual"
            className={`btn-mode manual ${mode === 'MANUAL' ? 'active' : ''}`}
            onClick={() => onMode('MANUAL')}
          >
            ✋ Manual
          </button>
        </div>
      </div>

      <div className="divider" />

      {/* Setpoint input */}
      <div className="control-row">
        <div className="control-label">
          Target Setpoint
          <span style={{ fontFamily: 'var(--font-mono)', color: 'var(--accent-amber)', fontSize: '0.7rem' }}>
            {setpoint.toFixed(1)} °C
          </span>
        </div>
        <div className="control-input-wrap">
          <input
            id="input-setpoint"
            type="number"
            className="control-input"
            value={inputVal}
            min={0}
            max={120}
            step={0.5}
            onChange={e => setInputVal(e.target.value)}
            onKeyDown={handleKey}
            placeholder="0–120"
          />
          <button id="btn-set-setpoint" className="btn btn-primary" onClick={handleSubmit}>
            Set
          </button>
        </div>

        {/* Quick presets */}
        <div style={{ display: 'flex', gap: '6px', flexWrap: 'wrap', marginTop: '4px' }}>
          {[25, 50, 75, 100].map(preset => (
            <button
              key={preset}
              id={`btn-preset-${preset}`}
              className="btn btn-secondary"
              style={{ flex: 1, fontSize: '0.65rem', padding: '4px 8px' }}
              onClick={() => { setInputVal(String(preset)); onSetpoint(preset); }}
            >
              {preset}°
            </button>
          ))}
        </div>
      </div>
    </div>
  );
};

// Recharts shared axis / grid style
const AXIS_STYLE = { fill: 'var(--text-muted)', fontSize: 10, fontFamily: 'var(--font-mono)' };
const GRID_STYLE = { stroke: 'rgba(255,255,255,0.05)' };

// Chart 1 — Primary metric vs Setpoint
interface Chart1Props { data: TelemetryData[] }
const TemperatureChart: FC<Chart1Props> = ({ data }) => (
  <div className="chart-card">
    <div className="chart-header">
      <div className="chart-title">🌡 Primary (Temperature) vs Setpoint</div>
      <div className="chart-legend">
        <div className="legend-item">
          <div className="legend-dot" style={{ background: 'var(--chart-primary)' }} />
          Primary
        </div>
        <div className="legend-item">
          <div className="legend-dot" style={{ background: 'var(--chart-setpoint)' }} />
          Setpoint
        </div>
      </div>
    </div>
    <ResponsiveContainer width="100%" height={200}>
      <LineChart data={data} margin={{ top: 4, right: 8, left: -16, bottom: 0 }}>
        <CartesianGrid strokeDasharray="3 3" {...GRID_STYLE} />
        <XAxis dataKey="tick_index" tick={AXIS_STYLE} tickLine={false} axisLine={false} interval="preserveStartEnd" />
        <YAxis tick={AXIS_STYLE} tickLine={false} axisLine={false} domain={['auto', 'auto']} />
        {/* CRITICAL React 19 fix: pass function reference, not JSX instance */}
        <Tooltip content={ChartTooltipContent} />
        <Line
          type="monotone"
          dataKey="primary_metric"
          name="Primary"
          stroke="var(--chart-primary)"
          strokeWidth={2}
          dot={false}
          isAnimationActive={false}
          activeDot={{ r: 4, strokeWidth: 0, fill: 'var(--chart-primary)' }}
        />
        <Line
          type="monotone"
          dataKey="target_setpoint"
          name="Setpoint"
          stroke="var(--chart-setpoint)"
          strokeWidth={1.5}
          strokeDasharray="5 3"
          dot={false}
          isAnimationActive={false}
          activeDot={{ r: 4, strokeWidth: 0, fill: 'var(--chart-setpoint)' }}
        />
      </LineChart>
    </ResponsiveContainer>
  </div>
);

// Chart 2 — Vibration vs Secondary (Pressure)
interface Chart2Props { data: TelemetryData[] }
const VibrationChart: FC<Chart2Props> = ({ data }) => (
  <div className="chart-card">
    <div className="chart-header">
      <div className="chart-title">📊 Vibration vs Secondary (Pressure)</div>
      <div className="chart-legend">
        <div className="legend-item">
          <div className="legend-dot" style={{ background: 'var(--chart-vibration)' }} />
          Vibration
        </div>
        <div className="legend-item">
          <div className="legend-dot" style={{ background: 'var(--chart-pressure)' }} />
          Pressure
        </div>
      </div>
    </div>
    <ResponsiveContainer width="100%" height={200}>
      <LineChart data={data} margin={{ top: 4, right: 8, left: -16, bottom: 0 }}>
        <CartesianGrid strokeDasharray="3 3" {...GRID_STYLE} />
        <XAxis dataKey="tick_index" tick={AXIS_STYLE} tickLine={false} axisLine={false} interval="preserveStartEnd" />
        <YAxis tick={AXIS_STYLE} tickLine={false} axisLine={false} domain={['auto', 'auto']} />
        {/* CRITICAL React 19 fix: pass function reference, not JSX instance */}
        <Tooltip content={ChartTooltipContent} />
        <Line
          type="monotone"
          dataKey="system_vibration"
          name="Vibration"
          stroke="var(--chart-vibration)"
          strokeWidth={2}
          dot={false}
          isAnimationActive={false}
          activeDot={{ r: 4, strokeWidth: 0, fill: 'var(--chart-vibration)' }}
        />
        <Line
          type="monotone"
          dataKey="secondary_metric"
          name="Pressure"
          stroke="var(--chart-pressure)"
          strokeWidth={1.5}
          dot={false}
          isAnimationActive={false}
          activeDot={{ r: 4, strokeWidth: 0, fill: 'var(--chart-pressure)' }}
        />
      </LineChart>
    </ResponsiveContainer>
  </div>
);

// Generic section header card wrapper
const Section: FC<{ title: string; dot: string; children: ReactNode }> = ({ title, dot, children }) => (
  <div className="card fade-in">
    <div className="card-title">
      <span className="card-title-dot" style={{ background: dot }} />
      {title}
    </div>
    {children}
  </div>
);

// ─────────────────────────────────────────────
//  5. Root App Component
// ─────────────────────────────────────────────
export default function App() {
  const { latest, history, status, sendCommand } = useTelemetry();

  const handleSetpoint = (value: number) => {
    sendCommand({ command: 'SET_SETPOINT', value });
  };

  const handleMode = (mode: 'AUTOMATED' | 'MANUAL') => {
    sendCommand({ command: 'SET_MODE', mode });
  };

  // Snapshot of latest values with safe defaults
  const d = latest ?? {
    timestamp_ms:      0,
    tick_index:        0,
    control_mode:      'AUTOMATED' as const,
    target_setpoint:   50,
    primary_metric:    0,
    secondary_metric:  0,
    system_vibration:  0,
    actuator_output:   0,
    pid_error:         0,
    alert_active:      false,
    connected_clients: 0,
  };

  return (
    <div className="app-wrapper">
      {/* ── Header ── */}
      <header className="app-header">
        <div className="header-brand">
          <div className="brand-icon">⚡</div>
          <div>
            <div className="brand-title">TelemetryOS</div>
            <div className="brand-subtitle">Real-Time Streaming Platform</div>
          </div>
        </div>

        <div className="header-meta">
          <div className="tick-badge">Tick #{d.tick_index.toLocaleString()}</div>
          <div className="tick-badge" style={{ color: 'var(--accent-cyan)' }}>
            {new Date(d.timestamp_ms).toLocaleTimeString()}
          </div>
          <StatusBadge status={status} clients={d.connected_clients} />
        </div>
      </header>

      {/* ── Alert Banner ── */}
      {d.alert_active && (
        <div className="alert-banner" role="alert" aria-live="assertive">
          <span className="alert-icon">⚠</span>
          <span className="alert-text">
            System Alert — Primary Metric Critical or Vibration Threshold Exceeded
          </span>
          <span className="alert-badge">ALERT ACTIVE</span>
        </div>
      )}

      {/* ── Main Content ── */}
      <main className="main-content">
        {/* ── Left Column ── */}
        <div className="left-column">

          {/* KPI Cards */}
          <Section title="System Metrics" dot="var(--accent-blue)">
            <div className="kpi-grid">
              <KpiCard
                label="Primary (Temp)"
                value={d.primary_metric}
                unit="°C"
                colorClass="color-blue"
                cardClass="blue"
                alertOn={d.alert_active}
                precision={2}
              />
              <KpiCard
                label="Setpoint"
                value={d.target_setpoint}
                unit="°C"
                colorClass="color-orange"
                cardClass="orange"
                precision={1}
              />
              <KpiCard
                label="Pressure"
                value={d.secondary_metric}
                unit="kPa"
                colorClass="color-teal"
                cardClass="teal"
                alertOn={d.secondary_metric > 60}
                precision={2}
              />
              <KpiCard
                label="Vibration"
                value={d.system_vibration}
                unit="mm/s"
                colorClass={d.system_vibration > 9 ? 'color-rose' : 'color-purple'}
                cardClass="purple"
                alertOn={d.system_vibration > 9}
                precision={3}
              />
            </div>
          </Section>

          {/* Actuator Gauge */}
          <Section title="Actuator & PID" dot="var(--accent-cyan)">
            <ActuatorGauge value={d.actuator_output} pidError={d.pid_error} />
          </Section>

          {/* Control Panel */}
          <Section title="Control Panel" dot="var(--accent-violet)">
            <ControlPanel
              mode={d.control_mode}
              setpoint={d.target_setpoint}
              onSetpoint={handleSetpoint}
              onMode={handleMode}
            />
          </Section>
        </div>

        {/* ── Right Column ── */}
        <div className="right-column">
          <TemperatureChart data={history} />
          <VibrationChart   data={history} />
        </div>
      </main>
    </div>
  );
}
