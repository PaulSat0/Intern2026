/**
 * Real-Time Telemetry Streaming Platform — App.tsx
 * React 19 + TypeScript + Recharts
 * useTelemetry hook:
 *   1. Fetches /api/history to pre-seed the 50-frame sliding-window buffer
 *   2. Opens WebSocket AFTER history loads so live frames append seamlessly
 * Phase 4: Isolation Forest anomaly detection + System Alarms panel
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
//  1. Type Contract — mirrors backend JSON exactly (includes ML fields)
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
  anomaly_score:     number;   // ← NEW: Isolation Forest score [0,1]
  is_anomaly:        boolean;  // ← NEW: true when model flags this frame
}

// Alarm log entry stamped when is_anomaly fires
interface AlarmEntry {
  id:           number;
  timestamp_ms: number;
  tick_index:   number;
  anomaly_score: number;
  primary_metric: number;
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
const MAX_ALARMS    = 20;       // max alarm log entries to keep in memory
// Relative URLs — Nginx (Docker) or Vite dev-proxy both handle the routing.
// WebSocket must use the same host/port the browser loaded the page from.
const HISTORY_URL   = '/api/history';
const WS_URL        = `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/telemetry`;

function useTelemetry() {
  // Mutable sliding window — never triggers re-render on its own
  const historyRef  = useRef<TelemetryData[]>([]);
  const wsRef       = useRef<WebSocket | null>(null);
  const alarmIdRef  = useRef(0);

  // Minimal reactive state (one setState per incoming frame)
  const [latest,  setLatest]  = useState<TelemetryData | null>(null);
  const [history, setHistory] = useState<TelemetryData[]>([]);
  const [status,  setStatus]  = useState<ConnectionStatus>('CONNECTING');
  const [alarms,  setAlarms]  = useState<AlarmEntry[]>([]);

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

      // Append to alarm log if the ML model flags an anomaly
      if (data.is_anomaly) {
        setAlarms(prev => {
          const entry: AlarmEntry = {
            id:            ++alarmIdRef.current,
            timestamp_ms:  data.timestamp_ms,
            tick_index:    data.tick_index,
            anomaly_score: data.anomaly_score,
            primary_metric: data.primary_metric,
          };
          // Keep the newest MAX_ALARMS entries; newest at top
          return [entry, ...prev].slice(0, MAX_ALARMS);
        });
      }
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
            const seeded = records.slice(-HISTORY_SIZE);
            historyRef.current = [...seeded];
            setHistory([...seeded]);
            setLatest(seeded[seeded.length - 1]);
            console.log(`[history] Seeded ${seeded.length} frames from DB.`);
          }
        } else {
          console.warn(`[history] GET /api/history returned ${res.status}; starting fresh.`);
        }
      } catch (err) {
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

  return { latest, history, status, sendCommand, alarms };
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

// ─────────────────────────────────────────────
//  Anomaly Score Gauge — horizontal bar [0, 1]
// ─────────────────────────────────────────────
interface AnomalyGaugeProps { score: number; isAnomaly: boolean }
const AnomalyGauge: FC<AnomalyGaugeProps> = ({ score, isAnomaly }) => {
  const pct = Math.round(score * 100);
  const color = isAnomaly
    ? 'var(--accent-rose)'
    : score > 0.4
    ? 'var(--accent-amber)'
    : 'var(--accent-emerald)';

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline' }}>
        <span className="gauge-label">Anomaly Score</span>
        <span
          className="gauge-value"
          style={{ fontSize: '1.1rem', color }}
        >
          {score.toFixed(3)}
          {isAnomaly && (
            <span style={{
              marginLeft: 8,
              fontSize: '0.6rem',
              fontWeight: 700,
              letterSpacing: '0.08em',
              color: 'var(--accent-rose)',
              animation: 'blink 0.8s step-end infinite',
            }}>
              ANOMALY
            </span>
          )}
        </span>
      </div>
      <div className="gauge-track">
        <div
          className="gauge-fill"
          style={{
            width: `${pct}%`,
            background: `linear-gradient(90deg, var(--accent-emerald), ${color})`,
            transition: 'width 0.18s cubic-bezier(0.22,1,0.36,1)',
          }}
        />
      </div>
      <div className="gauge-ticks">
        {['0', '0.25', '0.50', '0.75', '1.0'].map(t => (
          <span key={t} className="gauge-tick-label">{t}</span>
        ))}
      </div>
    </div>
  );
};

// ─────────────────────────────────────────────
//  System Alarms Panel
// ─────────────────────────────────────────────
interface AlarmsPanelProps { alarms: AlarmEntry[]; isAnomaly: boolean }
const AlarmsPanel: FC<AlarmsPanelProps> = ({ alarms, isAnomaly }) => (
  <div className="card fade-in" style={{ borderColor: isAnomaly ? 'rgba(244,63,94,0.4)' : undefined }}>
    <div className="card-title">
      <span className="card-title-dot" style={{ background: 'var(--accent-rose)' }} />
      System Alarms
      {isAnomaly && (
        <span style={{
          marginLeft: 'auto',
          fontSize: '0.6rem',
          fontWeight: 700,
          color: 'var(--accent-rose)',
          letterSpacing: '0.08em',
          animation: 'blink 0.8s step-end infinite',
        }}>
          ⚠ FAULT DETECTED
        </span>
      )}
    </div>

    {alarms.length === 0 ? (
      <div style={{
        textAlign: 'center',
        padding: '1.5rem 0',
        color: 'var(--text-muted)',
        fontSize: '0.75rem',
      }}>
        <div style={{ fontSize: '1.5rem', marginBottom: 6 }}>✅</div>
        No anomalies detected
      </div>
    ) : (
      <div style={{ display: 'flex', flexDirection: 'column', gap: '6px', maxHeight: '220px', overflowY: 'auto' }}>
        {alarms.map(alarm => (
          <div
            key={alarm.id}
            className="alarm-entry"
            style={{
              display: 'flex',
              alignItems: 'center',
              gap: '10px',
              padding: '6px 10px',
              borderRadius: 'var(--radius-sm)',
              background: 'rgba(244,63,94,0.07)',
              border: '1px solid rgba(244,63,94,0.2)',
              fontSize: '0.68rem',
            }}
          >
            <span style={{ color: 'var(--accent-rose)', fontSize: '0.85rem', flexShrink: 0 }}>⚡</span>
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{
                fontFamily: 'var(--font-mono)',
                color: 'var(--text-primary)',
                fontWeight: 600,
                whiteSpace: 'nowrap',
                overflow: 'hidden',
                textOverflow: 'ellipsis',
              }}>
                Tick #{alarm.tick_index.toLocaleString()} — Temp {alarm.primary_metric.toFixed(1)}°C
              </div>
              <div style={{ color: 'var(--text-muted)', marginTop: 1 }}>
                {new Date(alarm.timestamp_ms).toLocaleTimeString()}
              </div>
            </div>
            <span style={{
              fontFamily: 'var(--font-mono)',
              color: 'var(--accent-rose)',
              fontWeight: 700,
              flexShrink: 0,
            }}>
              {alarm.anomaly_score.toFixed(3)}
            </span>
          </div>
        ))}
      </div>
    )}
  </div>
);

// Recharts shared axis / grid style
const AXIS_STYLE = { fill: 'var(--text-muted)', fontSize: 10, fontFamily: 'var(--font-mono)' };
const GRID_STYLE = { stroke: 'rgba(255,255,255,0.05)' };

// ─────────────────────────────────────────────
//  Anomaly dot renderer for Recharts
//  Renders a prominent red circle on anomalous points, nothing otherwise.
// ─────────────────────────────────────────────
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function AnomalyDot(props: any) {
  const { cx, cy, payload } = props as { cx: number; cy: number; payload: TelemetryData };
  if (!payload?.is_anomaly) return null;
  return (
    <circle
      cx={cx}
      cy={cy}
      r={5}
      fill="#f43f5e"
      stroke="#fff"
      strokeWidth={1.5}
      opacity={0.92}
    />
  );
}

// Chart 1 — Primary metric vs Setpoint (with anomaly dots)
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
        <div className="legend-item">
          <div className="legend-dot" style={{ background: '#f43f5e', width: 10, height: 10, borderRadius: '50%', border: '1.5px solid #fff' }} />
          Anomaly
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
          dot={AnomalyDot}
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

// Chart 2 — Vibration vs Secondary (Pressure) (with anomaly dots)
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
        <div className="legend-item">
          <div className="legend-dot" style={{ background: '#f43f5e', width: 10, height: 10, borderRadius: '50%', border: '1.5px solid #fff' }} />
          Anomaly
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
          dot={AnomalyDot}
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
  const { latest, history, status, sendCommand, alarms } = useTelemetry();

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
    anomaly_score:     0,
    is_anomaly:        false,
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

      {/* ── Alert Banner (rule-based) ── */}
      {d.alert_active && (
        <div className="alert-banner" role="alert" aria-live="assertive">
          <span className="alert-icon">⚠</span>
          <span className="alert-text">
            System Alert — Primary Metric Critical or Vibration Threshold Exceeded
          </span>
          <span className="alert-badge">ALERT ACTIVE</span>
        </div>
      )}

      {/* ── Anomaly Banner (ML) ── */}
      {d.is_anomaly && (
        <div
          className="alert-banner"
          role="alert"
          aria-live="assertive"
          style={{
            background: 'linear-gradient(90deg, rgba(139,92,246,0.18), rgba(244,63,94,0.12))',
            borderBottomColor: 'rgba(139,92,246,0.4)',
          }}
        >
          <span className="alert-icon">🤖</span>
          <span className="alert-text" style={{ color: '#c4b5fd' }}>
            ML Anomaly Detected — Isolation Forest Score: {d.anomaly_score.toFixed(3)}
          </span>
          <span className="alert-badge" style={{ color: 'var(--accent-violet)', borderColor: 'rgba(139,92,246,0.4)', background: 'rgba(139,92,246,0.15)' }}>
            ANOMALY
          </span>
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

          {/* ML Anomaly Score */}
          <Section title="ML Anomaly Detection" dot="var(--accent-violet)">
            <AnomalyGauge score={d.anomaly_score} isAnomaly={d.is_anomaly} />
            <div style={{ marginTop: '0.75rem', fontSize: '0.6rem', color: 'var(--text-muted)', lineHeight: 1.6 }}>
              Isolation Forest trained on historical baseline.<br />
              Score &gt;0.5 → anomalous. Red dots = flagged frames.
            </div>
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
          {/* System Alarms Panel */}
          <AlarmsPanel alarms={alarms} isAnomaly={d.is_anomaly} />
        </div>
      </main>
    </div>
  );
}
