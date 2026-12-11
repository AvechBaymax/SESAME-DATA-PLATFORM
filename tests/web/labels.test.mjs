// Readable names on the data dashboard. Run: node --test tests/web/*.test.mjs
import assert from "node:assert/strict";
import { test } from "node:test";

import { buildAlerts } from "../../web/dashboard/alerts.js";
import { capitalize, deviceList, deviceName, dqRuleLabel, farmName, humanizeIds, plotName } from "../../web/dashboard/labels.js";

test("farm, plot and device ids become names", () => {
  assert.equal(farmName("BINHTHUAN_01"), "Nông trại 01");
  assert.equal(farmName(null), "Toàn hệ thống");
  assert.equal(plotName("BINHTHUAN_01_P01"), "thửa 1");
  assert.equal(deviceName("SN_BINHTHUAN_01_P01_02"), "cảm biến 2");
  assert.equal(deviceName("SN_BINHTHUAN_03_P02_01"), "thửa 2 · cảm biến 1");
  assert.equal(deviceName("custom-node"), "custom-node");   // unknown shapes stay as they are
  assert.equal(capitalize("cảm biến 2"), "Cảm biến 2");
  assert.equal(deviceList(["SN_BINHTHUAN_01_P01_01", "SN_BINHTHUAN_01_P01_02"]), "cảm biến 1, 2");
  assert.equal(deviceList(["SN_X_01_P02_01", "D9"]), "thửa 2 · cảm biến 1, D9");
});

test("ids inside a pipeline message are replaced", () => {
  assert.equal(humanizeIds("SN_BINHTHUAN_02_P01_01 tại BINHTHUAN_02_P01 pin 18 %"), "cảm biến 1 tại thửa 1 pin 18 %");
});

test("every data-quality rule of the stream has a readable label", () => {
  const rules = ["valid_json", "required_fields", "vwc_pct 0-60", "rh_pct 0-100", "air_temp_c 5-50",
    "water_potential_kpa <= 0", "water_potential_kpa < 0", "battery_pct 0-100", "device_id in dim_device"];
  for (const rule of rules) assert.notEqual(dqRuleLabel(rule), rule, rule);
  assert.equal(dqRuleLabel("new_rule"), "new_rule");
});

test("live alert messages name sensors, not device ids", () => {
  const now = new Date("2026-01-10T12:00:00Z");
  const reading = (id) => ({ device_id: id, farm_id: "BINHTHUAN_01", plot_id: "BINHTHUAN_01_P01",
    ts: "2026-01-10T11:50:00Z", battery_pct: 8, rssi_dbm: -90, sample_interval_s: 900 });
  const { active } = buildAlerts({ readings: [reading("SN_BINHTHUAN_01_P01_01"), reading("SN_BINHTHUAN_01_P01_02")],
    farms: [], gold: [], now, freshness: false });
  const battery = active.find((a) => a.rule === "battery_low");
  assert.equal(battery.message, "Pin cảm biến 1, 2 còn 8 %. Thay pin trước khi nút tắt.");
  assert.doesNotMatch(battery.message, /SN_/);
});
