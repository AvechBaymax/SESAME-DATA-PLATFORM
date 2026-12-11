// Chart.js wrappers. One axis per chart, thin marks, a crosshair tooltip on lines,
// per-bar tooltips on bars, fixed categorical order (blue, orange, aqua, yellow).

import { capitalize, deviceName, dqRuleLabel } from "./labels.js";

export const SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"];
const INK = "#0f1b33";
const INK_2 = "#5c6b82";
const GRID = "#edf2f8";
const REFERENCE = "#8a94a6";

const charts = new Map();

function fmt(value, digits = 1) {
  return value == null || Number.isNaN(value) ? "—" : value.toLocaleString("vi-VN", { maximumFractionDigits: digits });
}

// Vertical hairline at the hovered x on line charts.
const crosshair = {
  id: "crosshair",
  afterDatasetsDraw(chart) {
    const active = chart.tooltip?.getActiveElements?.() ?? [];
    if (!active.length || chart.config.type !== "line") return;
    const x = active[0].element.x;
    const { top, bottom } = chart.chartArea;
    const ctx = chart.ctx;
    ctx.save();
    ctx.strokeStyle = "rgba(15, 27, 51, .35)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(x, top);
    ctx.lineTo(x, bottom);
    ctx.stroke();
    ctx.restore();
  },
};

// Dashed vertical line at the day being viewed (options.plugins.dayMarker.date, an ISO date label).
const dayMarker = {
  id: "dayMarker",
  afterDatasetsDraw(chart) {
    const day = chart.options.plugins?.dayMarker?.date;
    const labels = chart.data.labels || [];
    const index = day ? labels.indexOf(day) : -1;
    if (index < 0) return;
    const x = chart.scales.x.getPixelForValue(index);
    const { top, bottom } = chart.chartArea;
    const ctx = chart.ctx;
    ctx.save();
    ctx.strokeStyle = INK;
    ctx.lineWidth = 1.5;
    ctx.setLineDash([4, 3]);
    ctx.beginPath();
    ctx.moveTo(x, top);
    ctx.lineTo(x, bottom);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = INK;
    ctx.font = "600 11px Inter, sans-serif";
    const text = `${day.slice(8, 10)}/${day.slice(5, 7)}`;
    const w = ctx.measureText(text).width;
    ctx.textBaseline = "top";
    ctx.fillText(text, Math.min(x + 4, chart.chartArea.right - w), top + 2);
    ctx.restore();
  },
};

function baseOptions({ yTitle, xTicks, tooltipTitle, tooltipLabel, legend = true, mode = "index", markerDate = null }) {
  return {
    responsive: true,
    maintainAspectRatio: false,
    animation: false,
    interaction: { mode, intersect: mode !== "index", axis: "x" },
    layout: { padding: { top: 4, right: 8 } },
    plugins: {
      legend: {
        display: legend,
        position: "top",
        align: "start",
        labels: { color: INK, boxWidth: 10, boxHeight: 10, useBorderRadius: true, borderRadius: 2, font: { size: 12, family: "Inter" } },
      },
      tooltip: {
        backgroundColor: "#ffffff",
        titleColor: INK,
        bodyColor: INK,
        borderColor: "#e1e8f2",
        borderWidth: 1,
        padding: 10,
        boxPadding: 4,
        usePointStyle: true,
        titleFont: { family: "Inter", weight: "600" },
        bodyFont: { family: "Inter" },
        callbacks: { title: tooltipTitle, label: tooltipLabel },
      },
      dayMarker: { date: markerDate },
    },
    scales: {
      x: {
        grid: { display: false },
        border: { color: "#e1e8f2" },
        ticks: { color: INK_2, font: { size: 11, family: "Inter" }, maxRotation: 0, autoSkipPadding: 18, ...xTicks },
      },
      y: {
        beginAtZero: true,
        grid: { color: GRID },
        border: { display: false },
        title: { display: Boolean(yTitle), text: yTitle, color: INK_2, font: { size: 11, family: "Inter" } },
        ticks: { color: INK_2, font: { size: 11, family: "Inter" }, maxTicksLimit: 6 },
      },
    },
  };
}

function draw(id, config) {
  const canvas = document.getElementById(id);
  if (!canvas || !window.Chart) return null;
  charts.get(id)?.destroy();
  const chart = new window.Chart(canvas, { ...config, plugins: [crosshair, dayMarker] });
  charts.set(id, chart);
  return chart;
}

function empty(id, text) {
  charts.get(id)?.destroy();
  charts.delete(id);
  const canvas = document.getElementById(id);
  if (!canvas) return;
  const box = canvas.parentElement;
  box.querySelector(".d-empty")?.remove();
  canvas.hidden = Boolean(text);
  if (text) {
    const p = document.createElement("p");
    p.className = "d-empty";
    p.textContent = text;
    box.appendChild(p);
  }
}

const dayLabel = (iso) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;

function line(data, color, { dash, fill } = {}) {
  return {
    data,
    borderColor: color,
    backgroundColor: color,
    borderWidth: 2,
    borderDash: dash,
    pointRadius: 0,
    pointHoverRadius: 4,
    pointHoverBorderWidth: 2,
    pointHoverBorderColor: "#ffffff",
    tension: 0.25,
    spanGaps: true,
    fill: fill ?? false,
  };
}

// Root-zone depletion vs the readily available water (RAW): above the line the crop is stressed.
export function depletionChart(rows, markerDate = null) {
  if (!rows.length) return empty("c-depletion", "Chưa có dữ liệu season_daily cho thửa này.");
  empty("c-depletion", null);
  const raw = rows.map((r) => (r.raw_mm != null && r.taw_mm ? (100 * r.raw_mm) / r.taw_mm : null));
  return draw("c-depletion", {
    type: "line",
    data: {
      labels: rows.map((r) => r.date),
      datasets: [
        { label: "Thiếu hụt (% TAW)", ...line(rows.map((r) => r.depletion_pct_taw), SERIES[0]) },
        { label: "Ngưỡng thiếu nước (% TAW)", ...line(raw, REFERENCE, { dash: [5, 4] }) },
      ],
    },
    options: baseOptions({
      yTitle: "% TAW",
      xTicks: { callback(v) { return dayLabel(this.getLabelForValue(v)); } },
      tooltipTitle: (items) => {
        const r = rows[items[0].dataIndex];
        return `${dayLabel(r.date)}/${r.date.slice(0, 4)} · DAS ${r.das ?? "—"}`;
      },
      tooltipLabel: (item) => ` ${fmt(item.parsed.y, 0)} % — ${item.dataset.label.replace(" (% TAW)", "")}`,
      markerDate,
    }),
  });
}

// Daily water input: rain and irrigation stacked, one mm axis.
export function waterChart(rows, markerDate = null) {
  if (!rows.length) return empty("c-water", "Chưa có dữ liệu season_daily cho thửa này.");
  empty("c-water", null);
  const bar = (label, data, color) => ({
    label, data, backgroundColor: color, borderColor: "#ffffff", borderWidth: { top: 0, left: 1, right: 1, bottom: 0 },
    borderRadius: { topLeft: 4, topRight: 4 }, borderSkipped: "bottom", stack: "water", categoryPercentage: 1, barPercentage: 0.9,
  });
  const options = baseOptions({
    yTitle: "mm/ngày",
    mode: "index",
    xTicks: { callback(v) { return dayLabel(this.getLabelForValue(v)); } },
    tooltipTitle: (items) => dayLabel(rows[items[0].dataIndex].date),
    tooltipLabel: (item) => ` ${fmt(item.parsed.y)} mm — ${item.dataset.label}`,
    markerDate,
  });
  options.scales.x.stacked = true;
  options.scales.y.stacked = true;
  return draw("c-water", {
    type: "bar",
    data: {
      labels: rows.map((r) => r.date),
      datasets: [
        bar("Mưa", rows.map((r) => r.precip_mm ?? 0), SERIES[0]),
        bar("Tưới", rows.map((r) => r.irrigation_mm ?? 0), SERIES[1]),
      ],
    },
    options,
  });
}

// Soil moisture per device over the last 7 days of readings. x is epoch ms on a linear scale
// (no date adapter needed).
export function vwcChart(readings, deviceIds) {
  if (!readings.length) return empty("c-vwc", "Chưa có bản ghi cảm biến cho thửa này.");
  empty("c-vwc", null);
  const last = Math.max(...readings.map((r) => Date.parse(r.ts)));
  const from = last - 7 * 86400000;
  // Break the line where a device was silent for more than 3 sample intervals instead of bridging the gap.
  const points = (id) => {
    const out = [];
    let prev = null;
    for (const r of readings) {
      const t = Date.parse(r.ts);
      if (r.device_id !== id || t < from) continue;
      const gap = 3 * 1000 * (r.sample_interval_s || 900);
      if (prev != null && t - prev > gap) out.push({ x: prev + 1, y: null });
      out.push({ x: t, y: r.vwc_pct });
      prev = t;
    }
    return out;
  };
  const datasets = deviceIds.slice(0, SERIES.length).map((id, i) => ({
    label: capitalize(deviceName(id)),
    ...line(points(id), SERIES[i]),
    tension: 0,
    spanGaps: false,
  }));
  const time = (ms) => {
    const d = new Date(ms);
    return `${String(d.getDate()).padStart(2, "0")}/${String(d.getMonth() + 1).padStart(2, "0")} ${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
  };
  const options = baseOptions({
    yTitle: "Độ ẩm đất (%)",
    mode: "nearest",
    tooltipTitle: (items) => time(items[0].parsed.x),
    tooltipLabel: (item) => ` ${fmt(item.parsed.y)} % — ${item.dataset.label}`,
    legend: datasets.length > 1,
  });
  options.interaction = { mode: "nearest", axis: "x", intersect: false };
  options.scales.x = {
    ...options.scales.x,
    type: "linear",
    min: from,
    max: last,
    ticks: { ...options.scales.x.ticks, stepSize: 86400000, callback: (v) => time(v).slice(0, 5) },
  };
  options.scales.y.beginAtZero = false;
  return draw("c-vwc", { type: "line", data: { datasets }, options });
}

// Rejected sensor records per data-quality rule, summed over the period.
export function qualityChart(rows) {
  const totals = new Map();
  for (const r of rows) totals.set(r.dq_rule, (totals.get(r.dq_rule) || 0) + (r.rejected || 0));
  const entries = [...totals].filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]);
  if (!entries.length) return empty("c-quality", "Không có bản ghi nào bị loại.");
  empty("c-quality", null);
  const options = baseOptions({
    legend: false,
    mode: "nearest",
    tooltipTitle: (items) => items[0].label,
    tooltipLabel: (item) => ` ${fmt(item.parsed.x, 0)} bản ghi bị loại`,
  });
  options.indexAxis = "y";
  options.interaction = { mode: "nearest", axis: "y", intersect: true };
  options.scales = {
    x: { ...options.scales.y, title: { display: true, text: "bản ghi", color: INK_2, font: { size: 11 } } },
    y: { ...options.scales.x, ticks: { ...options.scales.x.ticks, autoSkip: false } },
  };
  return draw("c-quality", {
    type: "bar",
    data: {
      labels: entries.map(([rule]) => dqRuleLabel(rule)),
      datasets: [{ label: "Bản ghi bị loại", data: entries.map(([, n]) => n), backgroundColor: SERIES[0],
        borderRadius: { topRight: 4, bottomRight: 4 }, borderSkipped: "left", barPercentage: 0.7 }],
    },
    options,
  });
}
