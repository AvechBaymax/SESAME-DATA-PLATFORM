// Alert logic of the data dashboard. Pure functions, no DOM: tests/web/alerts.test.mjs runs them in Node.
//
// Two sources end up in one list:
//   1. Gold alerts (serving.alerts): built by Spark in silver_to_gold.py from the daily water balance
//      (drought at flowering, water stress, waterlogging, heavy rain, heat, low coverage, battery,
//      operations). The dashboard shows them as they are and only decides which ones are still open.
//   2. Live alerts: checked here in the browser on every refresh, from the newest sensor readings
//      (serving.sensor_recent) and from the age of the serving data itself. Gold only runs once a day;
//      these catch a dead device or a stopped pipeline within minutes.
// Thresholds that copy a platform rule name it; the others are marked as assumptions.

import { capitalize, deviceList, deviceName, plotName } from "./labels.js";

export const SEVERITIES = ["info", "warning", "critical"]; // ascending

export const SEVERITY_LABEL = { critical: "Nghiêm trọng", warning: "Cảnh báo", info: "Thông tin" };

export const LIVE_THRESHOLDS = {
  offlineWarnMinutes: 60,        // assumption: 4 missed 15-min samples
  offlineCriticalMinutes: 24 * 60,
  batteryWarnPct: 20,            // lakehouse/alerts.py BATTERY_LOW_PCT
  batteryCriticalPct: 10,        // assumption
  weakSignalDbm: -110,           // assumption: LoRa link near its limit
  waterlogO2Pct: 10,             // lakehouse/gold.py WATERLOG_O2_PCT (Gold rule "waterlogging")
  coverageWarnPct: 50,           // lakehouse/alerts.py rule "low_sensor_coverage"
  staleWarnHours: 36,            // sesame_ingest_daily runs every day at 23:00
  staleCriticalHours: 72,
  defaultSampleSeconds: 900,     // serving.device_health uses the same default
};

// One entry per rule: what the dashboard shows in the rule table and on each alert.
export const RULES = {
  // live (browser)
  device_offline: { source: "live", label: "Mất tín hiệu thiết bị",
    logic: "Không có bản ghi mới quá 60 phút (cảnh báo) hoặc 24 giờ (nghiêm trọng)" },
  battery_low: { source: "live", label: "Pin yếu",
    logic: "Pin ở bản ghi mới nhất < 20 % (cảnh báo) hoặc < 10 % (nghiêm trọng)" },
  weak_signal: { source: "live", label: "Sóng yếu", logic: "Cường độ sóng ở bản ghi mới nhất < −110 dBm" },
  waterlog_now: { source: "live", label: "Oxy đất thấp (ngập)",
    logic: "Oxy trong đất ở bản ghi mới nhất < 10 % (cùng ngưỡng với cảnh báo ngập úng hằng ngày)" },
  coverage_low: { source: "live", label: "Gửi thiếu dữ liệu",
    logic: "Số bản ghi trong 24 giờ trước bản ghi cuối < 50 % số bản ghi mong đợi" },
  data_stale: { source: "pipeline", label: "Dữ liệu serving cũ",
    logic: "Dữ liệu cập nhật cách đây > 36 giờ (cảnh báo) hoặc > 72 giờ (nghiêm trọng): lần chạy hằng ngày có thể đã dừng" },
  // Gold (Spark), see src/lakehouse/alerts.py
  drought_flowering: { source: "gold", label: "Thiếu nước lúc ra hoa", logic: "Đang ra hoa và nước vùng rễ đã cạn quá ngưỡng thiếu nước" },
  water_stress: { source: "gold", label: "Thiếu nước", logic: "Ngoài giai đoạn ra hoa, nước vùng rễ đã cạn quá ngưỡng thiếu nước" },
  waterlogging: { source: "gold", label: "Ngập úng", logic: "Oxy đất thấp nhất trong ngày < 10 %" },
  heavy_rain_flowering: { source: "gold", label: "Mưa lớn lúc ra hoa", logic: "Đang ra hoa và mưa ≥ 30 mm/ngày" },
  heat_stress: { source: "gold", label: "Nắng nóng", logic: "Nhiệt độ tối đa ≥ 35 °C" },
  low_sensor_coverage: { source: "gold", label: "Thiếu dữ liệu cảm biến", logic: "Độ phủ bản ghi trong ngày < 50 %" },
  rain_harvest_window: { source: "gold", label: "Mưa lúc thu hoạch", logic: "Mưa ≥ 10 mm/ngày trong khung thu hoạch" },
  operation_due: { source: "gold", label: "Đến hạn canh tác", logic: "Theo lịch canh tác của vụ" },
  operation_overdue: { source: "gold", label: "Quá hạn canh tác", logic: "Quá 3 ngày chưa ghi nhận thực hiện" },
};

export const SOURCE_LABEL = { live: "Thời gian thực", pipeline: "Đồng bộ dữ liệu", gold: "Phân tích hằng ngày" };

// Two groups in the alert centre: what happens to the crop, and what happens to the devices and data.
const DEVICE_RULES = new Set(["device_offline", "battery_low", "weak_signal", "coverage_low", "low_sensor_coverage", "data_stale"]);
export const CATEGORY_LABEL = { crop: "Cây trồng", device: "Thiết bị & dữ liệu" };

export function ruleCategory(rule) {
  return DEVICE_RULES.has(rule) ? "device" : "crop";
}

const MINUTE = 60 * 1000;

export function ruleLabel(rule) {
  return RULES[rule]?.label ?? rule;
}

function severityRank(severity) {
  return SEVERITIES.indexOf(severity);
}

function round(value, digits = 0) {
  const f = 10 ** digits;
  return Math.round(value * f) / f;
}

export function formatDuration(minutes) {
  if (minutes < 60) return `${Math.round(minutes)} phút`;
  if (minutes < 48 * 60) return `${round(minutes / 60, minutes < 600 ? 1 : 0)} giờ`;
  return `${Math.round(minutes / 1440)} ngày`;
}

// Newest reading and 24-hour coverage of every device, from sensor_recent rows.
// Same numbers as the serving.device_health view, but against the `now` the caller passes.
export function deviceHealth(readings, now = new Date()) {
  const byDevice = new Map();
  for (const r of readings) {
    if (!r.device_id || !r.ts) continue;
    const t = Date.parse(r.ts);
    if (Number.isNaN(t)) continue;
    let d = byDevice.get(r.device_id);
    if (!d) byDevice.set(r.device_id, (d = { times: [], last: null, lastTime: -Infinity }));
    d.times.push(t);
    if (t > d.lastTime) { d.lastTime = t; d.last = r; }
  }
  const out = [];
  for (const [deviceId, d] of byDevice) {
    const interval = d.last.sample_interval_s || LIVE_THRESHOLDS.defaultSampleSeconds;
    const since = d.lastTime - 24 * 60 * MINUTE;
    const inDay = d.times.filter((t) => t > since).length;
    out.push({
      device_id: deviceId,
      plot_id: d.last.plot_id,
      farm_id: d.last.farm_id,
      last_seen_ts: new Date(d.lastTime).toISOString(),
      minutes_since_last: Math.max(0, (now.getTime() - d.lastTime) / MINUTE),
      coverage_pct_24h: Math.min(100, round((100 * inDay) / (86400 / Math.max(interval, 1)), 1)),
      battery_pct: d.last.battery_pct,
      rssi_dbm: d.last.rssi_dbm,
      soil_oxygen_pct: d.last.soil_oxygen_pct,
      vwc_pct: d.last.vwc_pct,
    });
  }
  return out.sort((a, b) => a.device_id.localeCompare(b.device_id));
}

// Message of each live rule. `who` is one device id or "2 thiết bị (A, B)" once grouped.
const LIVE_MESSAGES = {
  device_offline: (who, v, a) => `${capitalize(who)} không gửi dữ liệu ${formatDuration(v)} (bản ghi cuối ${a.since.slice(0, 16).replace("T", " ")} UTC).`,
  battery_low: (who, v) => `Pin ${who} còn ${round(v)} %. Thay pin trước khi nút tắt.`,
  weak_signal: (who, v) => `Sóng ${who} yếu (${v} dBm). Kiểm tra ăng-ten hoặc vị trí gateway.`,
  waterlog_now: (who, v, a) => `Oxy trong đất tại ${plotName(a.plot_id)} xuống ${round(v, 1)} % (${who}). Nguy cơ ngập úng: khơi rãnh thoát nước.`,
  coverage_low: (who, v) => `${capitalize(who)} chỉ gửi ${round(v, 1)} % số bản ghi mong đợi trong 24 giờ qua.`,
};
// For a group of devices, the alert reports the worst value: the longest silence, the lowest battery...
const WORST = { device_offline: Math.max, battery_low: Math.min, weak_signal: Math.min, waterlog_now: Math.min, coverage_low: Math.min };

function liveAlert(rule, severity, device, value, threshold, unit) {
  const alert = {
    id: `live:${rule}:${device.device_id}`,
    rule,
    severity,
    source: RULES[rule].source,
    farm_id: device.farm_id,
    plot_id: device.plot_id,
    device_id: device.device_id,
    devices: [device.device_id],
    since: device.last_seen_ts,
    value,
    threshold,
    unit,
  };
  alert.message = LIVE_MESSAGES[rule](deviceName(device.device_id), value, alert);
  return alert;
}

// Live device alerts, one per device and rule. A device that is offline gets only the offline
// alert: its battery, signal and coverage are old news and would bury the one thing to fix.
export function liveDeviceAlerts(devices, th = LIVE_THRESHOLDS) {
  const alerts = [];
  for (const d of devices) {
    const m = d.minutes_since_last;
    if (m > th.offlineWarnMinutes) {
      const critical = m > th.offlineCriticalMinutes;
      alerts.push(liveAlert("device_offline", critical ? "critical" : "warning", d, round(m),
        critical ? th.offlineCriticalMinutes : th.offlineWarnMinutes, "phút"));
      continue;
    }
    if (d.battery_pct != null && d.battery_pct < th.batteryWarnPct) {
      const critical = d.battery_pct < th.batteryCriticalPct;
      alerts.push(liveAlert("battery_low", critical ? "critical" : "warning", d, d.battery_pct,
        critical ? th.batteryCriticalPct : th.batteryWarnPct, "%"));
    }
    if (d.rssi_dbm != null && d.rssi_dbm < th.weakSignalDbm) {
      alerts.push(liveAlert("weak_signal", "warning", d, d.rssi_dbm, th.weakSignalDbm, "dBm"));
    }
    if (d.soil_oxygen_pct != null && d.soil_oxygen_pct < th.waterlogO2Pct) {
      alerts.push(liveAlert("waterlog_now", "critical", d, d.soil_oxygen_pct, th.waterlogO2Pct, "% O2"));
    }
    if (d.coverage_pct_24h != null && d.coverage_pct_24h < th.coverageWarnPct) {
      alerts.push(liveAlert("coverage_low", "warning", d, d.coverage_pct_24h, th.coverageWarnPct, "%"));
    }
  }
  return alerts;
}

// One alert per farm, rule and severity: two dead nodes on one plot is one thing to go and fix.
export function groupByFarm(alerts) {
  const groups = new Map();
  for (const a of alerts) {
    const key = `${a.rule}|${a.farm_id}|${a.severity}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(a);
  }
  return [...groups.values()].map((group) => {
    if (group.length === 1) return group[0];
    const first = group[0];
    const value = WORST[first.rule](...group.map((a) => a.value));
    const worst = group.find((a) => a.value === value);
    const devices = group.map((a) => a.device_id);
    const merged = {
      ...worst,
      id: `live:${first.rule}:${first.farm_id}:${first.severity}`,
      device_id: null,
      devices,
      value,
      since: group.map((a) => a.since).sort()[0],
    };
    merged.message = LIVE_MESSAGES[first.rule](deviceList(devices), value, merged);
    return merged;
  });
}

// Is the serving data still being refreshed? Looks at the newest farm_status.updated_at.
export function freshnessAlert(farms, now = new Date(), th = LIVE_THRESHOLDS) {
  const times = farms.map((f) => Date.parse(f.updated_at)).filter((t) => !Number.isNaN(t));
  if (!times.length) return null;
  const newest = Math.max(...times);
  const hours = (now.getTime() - newest) / (60 * MINUTE);
  if (hours <= th.staleWarnHours) return null;
  const severity = hours > th.staleCriticalHours ? "critical" : "warning";
  return {
    id: "pipeline:data_stale",
    rule: "data_stale",
    severity,
    source: "pipeline",
    farm_id: null,
    plot_id: null,
    device_id: null,
    since: new Date(newest).toISOString(),
    value: round(hours),
    threshold: severity === "critical" ? th.staleCriticalHours : th.staleWarnHours,
    unit: "giờ",
    message: `Dữ liệu cập nhật lần cuối cách đây ${formatDuration(hours * 60)}. Kiểm tra lần chạy hằng ngày trên Airflow.`,
  };
}

// A Gold alert is open on the season's reference day (farm_status.as_of_date, or the day the viewer
// picked) when its episode has started and not ended by then (or is still ongoing): the same test
// gold_to_serving.py uses for farm_status.open_alerts. Planned operations are reminders, not open alerts.
export function isGoldAlertOpen(alert, asOfBySeason) {
  if (alert.rule === "operation_due") return false;
  const asOf = asOfBySeason[alert.season_id];
  return Boolean(asOf && alert.start_date <= asOf && (alert.ongoing || alert.end_date >= asOf));
}

// asOfBySeason: {season_id: day}; defaults to each farm's farm_status.as_of_date.
export function goldAlerts(rows, farms, asOfBySeason = null) {
  asOfBySeason ??= Object.fromEntries(farms.map((f) => [f.season_id, f.as_of_date]));
  return rows.map((a) => ({
    ...a,
    id: `gold:${a.alert_id}`,
    source: "gold",
    since: a.start_date,
    open: isGoldAlertOpen(a, asOfBySeason),
  }));
}

// Highest severity first, then newest first.
export function sortAlerts(alerts) {
  return [...alerts].sort((a, b) =>
    severityRank(b.severity) - severityRank(a.severity) || String(b.since).localeCompare(String(a.since)));
}

export function countBySeverity(alerts) {
  const counts = { critical: 0, warning: 0, info: 0 };
  for (const a of alerts) counts[a.severity] = (counts[a.severity] || 0) + 1;
  return counts;
}

// Everything the alert panel needs, in one call.
//   now           the moment device alerts are judged at; only readings up to it count
//   asOfBySeason  the day Gold alerts are judged at (default: farm_status.as_of_date)
//   freshness     check the age of the serving data (only meaningful when now is the real time)
export function buildAlerts({ readings, farms, gold, now = new Date(), asOfBySeason = null, freshness = true,
  thresholds = LIVE_THRESHOLDS }) {
  const until = now.getTime();
  const devices = deviceHealth(readings.filter((r) => Date.parse(r.ts) <= until), now);
  const live = groupByFarm(liveDeviceAlerts(devices, thresholds));
  const stale = freshness ? freshnessAlert(farms, now, thresholds) : null;
  if (stale) live.unshift(stale);
  const allGold = goldAlerts(gold, farms, asOfBySeason);
  const active = sortAlerts([...live, ...allGold.filter((a) => a.open)]).map((a) => ({ ...a, category: ruleCategory(a.rule) }));
  const history = sortAlerts(allGold.filter((a) => !a.open)).map((a) => ({ ...a, category: ruleCategory(a.rule) }));
  return { devices, active, history, counts: countBySeverity(active) };
}

// Alerts in `current` that were not in `previous` (by id): what a refresh should announce.
export function newAlerts(previous, current) {
  const seen = new Set(previous.map((a) => a.id));
  return current.filter((a) => !seen.has(a.id));
}
