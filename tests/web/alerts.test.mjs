// Alert logic of the data dashboard. Run: node --test tests/web/
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  buildAlerts, deviceHealth, formatDuration, freshnessAlert, groupByFarm, isGoldAlertOpen, liveDeviceAlerts, newAlerts,
  sortAlerts,
} from "../../web/dashboard/alerts.js";

const NOW = new Date("2026-03-10T12:00:00Z");

// One device reporting every 15 minutes for `hours`, ending `minutesAgo` before NOW.
function readings(deviceId, { hours = 24, minutesAgo = 5, interval = 900, ...fields } = {}) {
  const end = NOW.getTime() - minutesAgo * 60000;
  const out = [];
  for (let t = end - hours * 3600000 + interval * 1000; t <= end; t += interval * 1000) {
    out.push({ device_id: deviceId, plot_id: "P1", farm_id: "F1", ts: new Date(t).toISOString(),
      sample_interval_s: interval, battery_pct: 80, rssi_dbm: -70, soil_oxygen_pct: 18, vwc_pct: 20, ...fields });
  }
  return out;
}

const farm = { farm_id: "F1", season_id: "S1", as_of_date: "2026-03-05", updated_at: "2026-03-10T08:00:00Z" };

test("deviceHealth takes the newest reading and counts 24 h coverage", () => {
  const [d] = deviceHealth(readings("D1"), NOW);
  assert.equal(d.device_id, "D1");
  assert.equal(Math.round(d.minutes_since_last), 5);
  assert.equal(d.coverage_pct_24h, 100);
  const [half] = deviceHealth(readings("D2", { interval: 1800 }).map((r) => ({ ...r, sample_interval_s: 900 })), NOW);
  assert.equal(half.coverage_pct_24h, 50);
});

test("a healthy device raises nothing", () => {
  assert.deepEqual(liveDeviceAlerts(deviceHealth(readings("D1"), NOW)), []);
});

test("offline: warning after 60 minutes, critical after 24 hours, and it hides the other device alerts", () => {
  const warn = liveDeviceAlerts(deviceHealth(readings("D1", { minutesAgo: 90, battery_pct: 5 }), NOW));
  assert.deepEqual(warn.map((a) => [a.rule, a.severity]), [["device_offline", "warning"]]);
  const crit = liveDeviceAlerts(deviceHealth(readings("D1", { minutesAgo: 3000 }), NOW));
  assert.deepEqual(crit.map((a) => [a.rule, a.severity]), [["device_offline", "critical"]]);
  assert.match(crit[0].message, /2 ngày/);
});

test("battery, signal and soil oxygen thresholds", () => {
  const rules = (fields) => liveDeviceAlerts(deviceHealth(readings("D1", fields), NOW)).map((a) => `${a.rule}:${a.severity}`);
  assert.deepEqual(rules({ battery_pct: 19 }), ["battery_low:warning"]);
  assert.deepEqual(rules({ battery_pct: 9 }), ["battery_low:critical"]);
  assert.deepEqual(rules({ battery_pct: 20 }), []);
  assert.deepEqual(rules({ rssi_dbm: -115 }), ["weak_signal:warning"]);
  assert.deepEqual(rules({ soil_oxygen_pct: 8 }), ["waterlog_now:critical"]);
});

test("low coverage when fewer than half the expected records arrived", () => {
  const sparse = readings("D1", { interval: 3600 }).map((r) => ({ ...r, sample_interval_s: 900 }));
  assert.deepEqual(liveDeviceAlerts(deviceHealth(sparse, NOW)).map((a) => a.rule), ["coverage_low"]);
});

test("freshness: nothing within 36 h, warning after, critical after 72 h", () => {
  assert.equal(freshnessAlert([farm], NOW), null);
  assert.equal(freshnessAlert([{ ...farm, updated_at: "2026-03-08T12:00:00Z" }], NOW).severity, "warning");
  assert.equal(freshnessAlert([{ ...farm, updated_at: "2026-03-01T00:00:00Z" }], NOW).severity, "critical");
  assert.equal(freshnessAlert([], NOW), null);
});

test("a Gold alert is open when its episode reaches as_of_date or is ongoing", () => {
  const asOf = { S1: "2026-03-05" };
  const base = { season_id: "S1", rule: "water_stress", ongoing: false };
  assert.equal(isGoldAlertOpen({ ...base, start_date: "2026-03-01", end_date: "2026-03-05" }, asOf), true);
  assert.equal(isGoldAlertOpen({ ...base, start_date: "2026-02-01", end_date: "2026-02-04" }, asOf), false);
  assert.equal(isGoldAlertOpen({ ...base, start_date: "2026-02-01", end_date: "2026-02-04", ongoing: true }, asOf), true);
  assert.equal(isGoldAlertOpen({ ...base, rule: "operation_due", start_date: "2026-03-05", end_date: "2026-03-05" }, asOf), false);
});

test("buildAlerts merges sources, sorts critical first and splits history", () => {
  const gold = [
    { alert_id: "a", season_id: "S1", farm_id: "F1", rule: "water_stress", severity: "warning", start_date: "2026-03-03", end_date: "2026-03-05", ongoing: false },
    { alert_id: "b", season_id: "S1", farm_id: "F1", rule: "drought_flowering", severity: "critical", start_date: "2026-02-01", end_date: "2026-02-03", ongoing: false },
  ];
  const out = buildAlerts({ readings: readings("D1", { battery_pct: 5 }), farms: [farm], gold, now: NOW });
  assert.deepEqual(out.active.map((a) => a.id), ["live:battery_low:D1", "gold:a"]);
  assert.deepEqual(out.history.map((a) => a.id), ["gold:b"]);
  assert.deepEqual(out.counts, { critical: 1, warning: 1, info: 0 });
});

test("groupByFarm merges the same rule on one farm and reports the worst value", () => {
  const devices = deviceHealth([
    ...readings("D1", { minutesAgo: 2000 }), ...readings("D2", { minutesAgo: 3000 }),
    ...readings("D3", { minutesAgo: 2500 }).map((r) => ({ ...r, farm_id: "F2" })),
  ], NOW);
  const grouped = groupByFarm(liveDeviceAlerts(devices));
  assert.equal(grouped.length, 2);
  const f1 = grouped.find((a) => a.farm_id === "F1");
  assert.deepEqual(f1.devices, ["D1", "D2"]);
  assert.equal(f1.value, 3000);
  assert.equal(f1.id, "live:device_offline:F1:critical");
  assert.match(f1.message, /^2 thiết bị \(D1, D2\) không gửi dữ liệu 2 ngày/);
  assert.equal(grouped.find((a) => a.farm_id === "F2").device_id, "D3");
});

test("sortAlerts and newAlerts", () => {
  const a = { id: "1", severity: "info", since: "2026-03-09" };
  const b = { id: "2", severity: "critical", since: "2026-03-01" };
  const c = { id: "3", severity: "critical", since: "2026-03-05" };
  assert.deepEqual(sortAlerts([a, b, c]).map((x) => x.id), ["3", "2", "1"]);
  assert.deepEqual(newAlerts([a, b], [a, b, c]).map((x) => x.id), ["3"]);
});

test("formatDuration", () => {
  assert.equal(formatDuration(45), "45 phút");
  assert.equal(formatDuration(90), "1.5 giờ");
  assert.equal(formatDuration(3 * 1440), "3 ngày");
});
