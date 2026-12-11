// Readable names for the ids and rule names the platform stores, so the page never shows a
// variable name. Pure functions, no DOM (tests/web/labels.test.mjs).
//
// Ids nest farm -> plot -> device (README "Mock data for the PoC"):
//   BINHTHUAN_01  ->  BINHTHUAN_01_P01  ->  SN_BINHTHUAN_01_P01_02

const PLOT_ID = /^[A-Z]+_(\d+)_P(\d+)$/;
const DEVICE_ID = /^SN_[A-Z]+_(\d+)_P(\d+)_(\d+)$/;

// "BINHTHUAN_01" -> "Nông trại 01"; anything else is shown as it is.
export function farmName(farmId) {
  if (!farmId) return "Toàn hệ thống";
  const suffix = String(farmId).split("_").pop();
  return /^\d+$/.test(suffix) ? `Nông trại ${suffix}` : String(farmId);
}

// "BINHTHUAN_01_P01" -> "thửa 1".
export function plotName(plotId) {
  const m = PLOT_ID.exec(String(plotId || ""));
  return m ? `thửa ${Number(m[2])}` : String(plotId || "");
}

// "SN_BINHTHUAN_01_P01_02" -> "cảm biến 2" (on plot 1, the only plot of a demo farm),
// "thửa 2 · cảm biến 1" on any other plot.
export function deviceName(deviceId) {
  const m = DEVICE_ID.exec(String(deviceId || ""));
  if (!m) return String(deviceId || "");
  const [, , plot, node] = m;
  return Number(plot) === 1 ? `cảm biến ${Number(node)}` : `thửa ${Number(plot)} · cảm biến ${Number(node)}`;
}

// Several devices in one phrase: "cảm biến 1, 2" when they are all on plot 1 (the usual case),
// else their names one by one.
export function deviceList(deviceIds) {
  const ids = [...deviceIds];
  const nodes = ids.map((id) => DEVICE_ID.exec(String(id || "")));
  if (nodes.every((m) => m && Number(m[2]) === 1)) return `cảm biến ${nodes.map((m) => Number(m[3])).join(", ")}`;
  return ids.map((id) => deviceName(id)).join(", ");
}

// Sentence-case version of a name, for a label that starts a line.
export function capitalize(text) {
  return text ? text[0].toUpperCase() + text.slice(1) : text;
}

// Device and plot ids inside a sentence (messages written by the pipeline) -> readable names.
export function humanizeIds(text) {
  if (!text) return text;
  return String(text)
    .replace(/\bSN_[A-Z]+_\d+_P\d+_\d+\b/g, (id) => deviceName(id))
    .replace(/\b[A-Z]+_\d+_P\d+\b/g, (id) => plotName(id));
}

// Data-quality rules of the sensor stream (src/lakehouse/sensor.py RULES): why a reading was
// rejected. The keys are the rule names stored in data_quality_daily.dq_rule.
export const DQ_RULE_LABEL = {
  valid_json: "Bản tin hỏng, không đọc được",
  required_fields: "Thiếu trường bắt buộc",
  "vwc_pct 0-60": "Độ ẩm đất ngoài 0–60 %",
  "rh_pct 0-100": "Độ ẩm không khí ngoài 0–100 %",
  "air_temp_c 5-50": "Nhiệt độ không khí ngoài 5–50 °C",
  "water_potential_kpa <= 0": "Thế nước đất dương (vô lý)",
  "water_potential_kpa < 0": "Thế nước đất dương (vô lý)",   // name before the rule accepted 0
  "battery_pct 0-100": "Pin ngoài 0–100 %",
  "device_id in dim_device": "Thiết bị chưa đăng ký",
};

export function dqRuleLabel(rule) {
  return DQ_RULE_LABEL[rule] || String(rule || "Khác");
}
