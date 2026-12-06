// Crop logic of the data dashboard. Run: node --test tests/web/*.test.mjs
import assert from "node:assert/strict";
import { test } from "node:test";

import { buildAlerts, isGoldAlertOpen, ruleCategory } from "../../web/dashboard/alerts.js";
import { addDays, advice, bySeason, cropSituation, daysToStress, farmStateAt, rowAt } from "../../web/dashboard/crop.js";

// A season of `n` days from 2026-01-01; `over` patches given days by index.
function season(n = 10, over = {}) {
  return Array.from({ length: n }, (_, i) => ({
    season_id: "S1", date: addDays("2026-01-01", i), das: i, stage: "development",
    depletion_mm: 20, raw_mm: 45, taw_mm: 75, depletion_pct_taw: 26.7, etc_mm: 5, ks: 1,
    precip_mm: 0, irrigation_mm: 0, tmax_c: 32, vwc_mean_pct: 15,
    water_stress_flag: false, waterlog_flag: false, heat_stress_flag: false, ...over[i],
  }));
}
const farm = { farm_id: "F1", season_id: "S1", as_of_date: "2026-01-10" };

test("addDays and bySeason", () => {
  assert.equal(addDays("2026-02-27", 3), "2026-03-02");
  const grouped = bySeason([{ season_id: "B", date: "2026-01-02" }, { season_id: "A", date: "2026-01-02" }, { season_id: "A", date: "2026-01-01" }]);
  assert.deepEqual(grouped.get("A").map((r) => r.date), ["2026-01-01", "2026-01-02"]);
});

test("rowAt tells before, during and after the season", () => {
  const days = season(5);
  assert.equal(rowAt(days, "2025-12-31").phase, "before");
  assert.equal(rowAt(days, "2026-01-03").row.das, 2);
  const after = rowAt(days, "2026-02-01");
  assert.equal(after.phase, "after");
  assert.equal(after.row.date, "2026-01-05");
  assert.equal(rowAt([], "2026-01-01").phase, "none");
});

test("daysToStress at today's water use, no rain", () => {
  assert.equal(daysToStress({ depletion_mm: 30, raw_mm: 45, etc_mm: 5 }), 3);
  assert.equal(daysToStress({ depletion_mm: 44, raw_mm: 45, etc_mm: 5 }), 1);
  assert.equal(daysToStress({ depletion_mm: 50, raw_mm: 45, etc_mm: 5 }), 0);
  assert.equal(daysToStress({ depletion_mm: 30, raw_mm: 45, etc_mm: 0 }), null);
});

test("farmStateAt follows gold_to_serving: critical alert, waterlog, water stress, normal", () => {
  const days = season(10, { 3: { water_stress_flag: true, ks: 0.8 }, 4: { waterlog_flag: true } });
  assert.equal(farmStateAt(farm, days, "2026-01-02").status_color, "normal");
  assert.equal(farmStateAt(farm, days, "2026-01-04").status_color, "water_stress");
  assert.equal(farmStateAt(farm, days, "2026-01-05").status_color, "waterlogged");
  const open = [{ season_id: "S1", rule: "drought_flowering", severity: "critical" }];
  const s = farmStateAt(farm, days, "2026-01-02", open);
  assert.equal(s.status_color, "alert");
  assert.equal(s.open_alerts, 1);
  const before = farmStateAt(farm, days, "2025-12-01");
  assert.equal(before.status_color, null);
  assert.equal(before.phase, "before");
});

test("advice: drought at flowering is critical and says how much to irrigate", () => {
  const row = season(1, { 0: { stage: "mid_season", ks: 0.6, depletion_mm: 64 } })[0];
  const items = advice(row, "during");
  assert.equal(items[0].level, "critical");
  assert.match(items[0].text, /Thiếu nước lúc ra hoa.*64 mm/);
});

test("advice: stress outside flowering is a warning; waterlogging is critical", () => {
  assert.equal(advice({ ...season(1)[0], ks: 0.7, depletion_mm: 55 }, "during")[0].level, "warning");
  assert.match(advice({ ...season(1)[0], waterlog_flag: true }, "during")[0].text, /Ngập úng/);
});

test("advice: stress coming soon, heavy rain and heat at flowering", () => {
  const soon = advice({ ...season(1)[0], stage: "mid_season", depletion_mm: 38 }, "during");
  assert.equal(soon[0].level, "warning");
  assert.match(soon[0].text, /2 ngày nữa/);
  const rain = advice({ ...season(1)[0], stage: "mid_season", precip_mm: 45 }, "during");
  assert.ok(rain.some((a) => /Mưa lớn lúc ra hoa/.test(a.text)));
  const heat = advice({ ...season(1)[0], tmax_c: 36.2 }, "during");
  assert.ok(heat.some((a) => /Nắng nóng/.test(a.text)));
});

test("advice: crossed RAW during the day (Ks still 1) is a warning, never 'enough water'", () => {
  const items = advice({ ...season(1)[0], depletion_mm: 47, depletion_pct_taw: 62.7 }, "during");
  assert.equal(items[0].level, "warning");
  assert.match(items[0].text, /Vừa vượt ngưỡng.*63 % TAW > 60 %.*47 mm/);
  assert.ok(!items.some((a) => a.level === "ok"));
});

test("advice: a ripening crop is never told to irrigate", () => {
  const items = advice({ ...season(1)[0], stage: "late_season", depletion_mm: 46, depletion_pct_taw: 61, etc_mm: 1.1 }, "during");
  assert.ok(!items.some((a) => /Tưới khoảng|Lên lịch tưới/.test(a.text)));
  assert.equal(items[0].level, "ok");
  assert.match(items[0].text, /Không cần tưới.*cây đang chín/);
  assert.ok(items.some((a) => /Giai đoạn chín/.test(a.text)));
});

test("advice: enough water says so; before and after the season", () => {
  const ok = advice(season(1)[0], "during");
  assert.equal(ok[0].level, "ok");
  assert.match(ok[0].text, /Đủ nước.*ngưỡng 60 %/);
  assert.match(advice(null, "before", { firstDate: "2026-01-01" })[0].text, /Chưa gieo.*01\/01\/2026/);
  assert.match(advice(season(1)[0], "after")[0].text, /đã kết thúc/);
});

test("cropSituation sums the last 7 days and lists the operations due in the next 7", () => {
  const days = season(10, { 2: { precip_mm: 12 }, 6: { irrigation_mm: 20, tmax_c: 35.5 } });
  const gold = [
    { rule: "operation_due", season_id: "S1", start_date: "2026-01-12", message: "Đến hạn bón thúc" },
    { rule: "operation_due", season_id: "S1", start_date: "2026-01-30", message: "Đến hạn thu hoạch" },
    { rule: "operation_due", season_id: "S2", start_date: "2026-01-11", message: "khác vụ" },
  ];
  const c = cropSituation(days, "2026-01-08", gold);
  assert.equal(c.rain7, 12);            // 02/01 .. 08/01
  assert.equal(c.irrigation7, 20);
  assert.equal(c.tmax7, 35.5);
  assert.equal(c.rawPct, 60);
  assert.deepEqual(c.upcoming.map((a) => a.start_date), ["2026-01-12"]);
  assert.equal(cropSituation(days, "2026-01-01").rain7, 0);
});

test("a Gold alert is judged on the chosen day", () => {
  const a = { season_id: "S1", rule: "drought_flowering", start_date: "2026-01-05", end_date: "2026-01-18", ongoing: false };
  assert.equal(isGoldAlertOpen(a, { S1: "2026-01-10" }), true);
  assert.equal(isGoldAlertOpen(a, { S1: "2026-01-04" }), false);
  assert.equal(isGoldAlertOpen({ ...a, ongoing: true }, { S1: "2026-01-04" }), false);   // not started yet
  assert.equal(isGoldAlertOpen({ ...a, ongoing: true }, { S1: "2026-03-01" }), true);
});

test("buildAlerts on a past day: crop alerts open, no freshness alert, only readings up to then", () => {
  const gold = [{ alert_id: "g1", season_id: "S1", farm_id: "F1", rule: "drought_flowering", severity: "critical",
    start_date: "2026-01-05", end_date: "2026-01-18", ongoing: false }];
  const readings = [{ device_id: "D1", farm_id: "F1", plot_id: "P1", ts: "2026-03-05T00:00:00Z", battery_pct: 90, sample_interval_s: 900 }];
  const out = buildAlerts({ readings, farms: [{ ...farm, updated_at: "2026-01-01T00:00:00Z" }], gold,
    now: new Date("2026-01-10T16:59:59Z"), asOfBySeason: { S1: "2026-01-10" }, freshness: false });
  assert.deepEqual(out.active.map((a) => [a.rule, a.category]), [["drought_flowering", "crop"]]);
  assert.deepEqual(out.devices, []);   // the only reading is after the chosen day
  assert.equal(ruleCategory("device_offline"), "device");
  assert.equal(ruleCategory("waterlog_now"), "crop");
});
