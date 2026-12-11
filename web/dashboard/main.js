// Data dashboard: reads the serving schema on Supabase and draws it.
//   api.js     fetches the tables (REST, anon key from /api/config)
//   alerts.js  decides which alerts are open (pure logic, unit-tested)
//   crop.js    state of each plot on a day and advice for the grower (pure logic, unit-tested)
//   charts.js  Chart.js wrappers
// This file only wires state to the DOM.
import { loadAll, loadConfig } from "./api.js";
import {
  buildAlerts, CATEGORY_LABEL, formatDuration, LIVE_THRESHOLDS, newAlerts, RULES, ruleLabel, SEVERITY_LABEL, SOURCE_LABEL,
} from "./alerts.js";
import { bySeason, cropSituation, farmStateAt } from "./crop.js";
import { capitalize, deviceName, farmName, humanizeIds, plotName } from "./labels.js";
import { depletionChart, qualityChart, vwcChart, waterChart } from "./charts.js";

const REFRESH_MS = 5 * 60 * 1000;

const STATUS = {
  alert: { label: "Cảnh báo nghiêm trọng", cls: "status-risk", color: "#d9483b" },
  waterlogged: { label: "Ngập úng", cls: "status-risk", color: "#d9483b" },
  water_stress: { label: "Thiếu nước", cls: "status-watch", color: "#d49a2a" },
  normal: { label: "Bình thường", cls: "status-stable", color: "#2f8a3a" },
  none: { label: "Chưa có dữ liệu", cls: "status-nodata", color: "#9a9a92" },
};
const STATUS_ORDER = ["alert", "waterlogged", "water_stress", "normal", "none"];

const STAGE = {
  initial: "Khởi đầu", development: "Phát triển", mid_season: "Ra hoa (giữa vụ)", late_season: "Chín (cuối vụ)",
};
const SOIL = { sand: "cát", loamy_sand: "cát pha thịt", sandy_loam: "thịt pha cát", loam: "thịt", silt_loam: "thịt pha limon",
  clay_loam: "thịt pha sét", sandy_clay_loam: "thịt pha sét cát", clay: "sét" };
const DRAINAGE = { good: "tốt", moderate: "trung bình", poor: "kém", excessive: "quá nhanh" };
const IRRIGATION = { sprinkler: "phun mưa", drip: "nhỏ giọt", furrow: "tưới rãnh", flood: "tưới tràn", rainfed: "nhờ nước mưa" };
const STAGE_COLOR = { initial: "#b5d6f3", development: "#7fb6e6", mid_season: "#1488d8", late_season: "#0a2c8f" };

const ICON = {
  critical: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8 2h8l6 6v8l-6 6H8l-6-6V8z"/><path d="M12 7v6M12 16.5v.5"/></svg>',
  warning: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3 2 21h20L12 3Z"/><path d="M12 10v5M12 18v.5"/></svg>',
  info: '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="10"/><path d="M12 11v6M12 7.5V8"/></svg>',
  ok: '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="10"/><path d="m7.5 12.5 3 3 6-6.5"/></svg>',
};
const LEVEL_LABEL = { critical: "Nghiêm trọng", warning: "Cảnh báo", info: "Lưu ý", ok: "Ổn" };

const state = {
  data: null,
  errors: {},
  alerts: null,
  farms: [],         // farm_status rows as of the reference day (crop.js farmStateAt)
  days: new Map(),   // season_id -> season_daily rows
  ref: null,         // reference: {asOfBySeason, now, freshness}
  mode: "now",       // now | latest | date
  day: null,         // ISO date when mode = date
  farm: "",          // filter ("" = all)
  selected: null,    // farm_id shown in the detail panel
  alertTab: "active",
  announced: null,   // ids of open alerts at the previous refresh
  notify: false,
  map: null,
  markers: new Map(),
  fitted: false,
  loading: false,
};

const $ = (sel) => document.querySelector(sel);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function num(value, digits = 0) {
  return value == null || Number.isNaN(Number(value)) ? "—" : Number(value).toLocaleString("vi-VN", { maximumFractionDigits: digits });
}

function date(iso) {
  if (!iso) return "—";
  const s = String(iso);
  return `${s.slice(8, 10)}/${s.slice(5, 7)}/${s.slice(0, 4)}`;
}

function dateTime(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  return `${d.toLocaleDateString("vi-VN")} ${d.toLocaleTimeString("vi-VN", { hour: "2-digit", minute: "2-digit" })}`;
}

function statusOf(farm) {
  return STATUS[farm?.status_color] ? farm.status_color : "none";
}

function pill(key) {
  const s = STATUS[key] || STATUS.none;
  return `<span class="status-pill ${s.cls}">${esc(s.label)}</span>`;
}

let toastTimer;
function toast(message) {
  const el = $("#toast");
  el.textContent = message;
  el.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove("show"), 6000);
}

// ---- alerts ---------------------------------------------------------------------------------

function inFilter(item) {
  return !state.farm || item.farm_id === state.farm || item.farm_id == null;
}

function sevBadge(severity) {
  return `<span class="d-sev sev-${severity}">${ICON[severity]}${esc(SEVERITY_LABEL[severity])}</span>`;
}

function alertItem(a) {
  const where = [a.farm_id ? farmName(a.farm_id) : "Toàn hệ thống", a.plot_id && plotName(a.plot_id),
    (a.devices || []).length > 1 ? `${a.devices.length} cảm biến` : a.device_id && deviceName(a.device_id)]
    .filter(Boolean).map(esc).join(" · ");
  const period = a.source === "gold"
    ? `${date(a.start_date)} → ${date(a.end_date)} · ${num(a.days)} ngày${a.ongoing ? " · đang tiếp diễn" : ""}`
    : `${a.source === "pipeline" ? "cập nhật cuối" : "bản ghi cuối"} ${dateTime(a.since)}`;
  const show = (v) => (a.unit === "phút" ? formatDuration(v) : a.unit === "giờ" ? formatDuration(v * 60) : `${num(v, 1)} ${a.unit}`);
  const measure = a.value != null && a.unit
    ? `<span class="d-measure">${esc(show(a.value))} <small>/ ngưỡng ${esc(show(a.threshold))}</small></span>` : "";
  return `<li class="d-alert sev-${a.severity}">
    ${sevBadge(a.severity)}
    <div class="d-alert-body">
      <div class="d-alert-top"><strong>${esc(ruleLabel(a.rule))}</strong><span class="d-src">${esc(SOURCE_LABEL[a.source] || a.source)}</span>${measure}</div>
      <p>${esc(humanizeIds(a.message))}</p>
      <span class="d-meta">${where} · ${period}${a.source === "gold" && a.start_date
        ? ` · <button type="button" class="d-link" data-day="${esc(a.start_date)}">Xem ngày này</button>` : ""}</span>
    </div>
  </li>`;
}

function renderRules() {
  const th = LIVE_THRESHOLDS;
  const rows = Object.entries(RULES).map(([id, r]) => `<tr>
      <td><strong>${esc(r.label)}</strong></td>
      <td>${esc(SOURCE_LABEL[r.source])}</td>
      <td class="d-wrap">${esc(r.logic)}</td></tr>`).join("");
  return `<p class="d-note">Cảnh báo <strong>phân tích hằng ngày</strong> được tính mỗi ngày từ cân bằng nước của từng thửa và
    được coi là <em>đang mở</em> khi đợt cảnh báo chạm ngày đang xem hoặc còn tiếp diễn.
    Cảnh báo <strong>thời gian thực</strong> được kiểm tra mỗi lần làm mới (${REFRESH_MS / 60000} phút/lần) từ bản ghi
    mới nhất của từng cảm biến; cảm biến đã mất tín hiệu chỉ báo một cảnh báo mất tín hiệu
    (mất tín hiệu sau ${th.offlineWarnMinutes} phút, pin dưới ${th.batteryWarnPct} %, dữ liệu cũ sau ${th.staleWarnHours} giờ…).</p>
    <div class="table-scroll"><table class="farm-table d-table"><thead><tr><th>Quy tắc</th><th>Nguồn</th><th>Điều kiện</th></tr></thead>
    <tbody>${rows}</tbody></table></div>`;
}

function renderAlerts() {
  const { active, history } = state.alerts;
  const shownActive = active.filter(inFilter);
  const shownHistory = history.filter(inFilter);
  const counts = { critical: 0, warning: 0, info: 0 };
  shownActive.forEach((a) => { counts[a.severity] += 1; });
  $("#d-sev-counts").innerHTML = ["critical", "warning", "info"].map((s) =>
    `<span class="d-count sev-${s}">${ICON[s]}<strong>${counts[s]}</strong> ${esc(SEVERITY_LABEL[s].toLowerCase())}</span>`).join("");

  document.querySelectorAll("[data-alert-tab]").forEach((b) => {
    const on = b.dataset.alertTab === state.alertTab;
    b.classList.toggle("active", on);
    b.setAttribute("aria-selected", String(on));
    const n = b.dataset.alertTab === "active" ? shownActive.length : b.dataset.alertTab === "history" ? shownHistory.length : null;
    b.textContent = `${b.dataset.alertTab === "active" ? "Đang mở" : b.dataset.alertTab === "history" ? "Lịch sử mùa vụ" : "Quy tắc"}${n == null ? "" : ` (${n})`}`;
  });

  const list = $("#d-alert-list");
  if (state.alertTab === "rules") {
    list.innerHTML = renderRules();
  } else {
    const items = state.alertTab === "active" ? shownActive : shownHistory;
    list.innerHTML = ["crop", "device"].map((cat) => {
      const group = items.filter((a) => a.category === cat);
      const none = cat === "crop" && state.alertTab === "active"
        ? `Không có cảnh báo cây trồng nào đang mở ${state.mode === "date" ? `ngày ${date(state.day)}` : "ở ngày số liệu cuối của vụ"}.
           Các đợt trước nằm ở tab Lịch sử mùa vụ; bấm “Xem ngày này” để xem lại.`
        : "Không có.";
      return `<h3 class="d-group">${esc(CATEGORY_LABEL[cat])} <span>${group.length}</span></h3>
        ${group.length ? `<ul>${group.map(alertItem).join("")}</ul>` : `<p class="d-ok">${ICON.ok}${none}</p>`}`;
    }).join("");
  }
}

function announce(active) {
  if (state.announced) {
    const fresh = newAlerts(state.announced, active).filter((a) => a.severity !== "info");
    if (fresh.length) {
      const first = fresh[0];
      toast(`${fresh.length} cảnh báo mới · ${SEVERITY_LABEL[first.severity]}: ${ruleLabel(first.rule)} (${farmName(first.farm_id)})`);
      if (state.notify && "Notification" in window && Notification.permission === "granted") {
        new Notification(`OpenSesame: ${fresh.length} cảnh báo mới`, { body: first.message, tag: first.id, icon: "/assets/logo-bk.png" });
      }
    }
  }
  state.announced = active;
}

// ---- overview ---------------------------------------------------------------------------------

function renderKpis() {
  const { farms } = state;
  const devices = state.alerts.devices;
  const online = devices.filter((d) => d.minutes_since_last <= LIVE_THRESHOLDS.offlineWarnMinutes).length;
  const normal = farms.filter((f) => f.status_color === "normal").length;
  const depletion = farms.map((f) => f.depletion_pct_taw).filter((v) => v != null);
  const avgDepletion = depletion.length ? depletion.reduce((a, b) => a + b, 0) / depletion.length : null;
  const lastReading = devices.reduce((m, d) => (d.last_seen_ts > m ? d.last_seen_ts : m), "");
  const { critical, warning } = state.alerts.counts;
  const tiles = [
    { label: "Thửa theo dõi", value: farms.length, small: `${normal} bình thường` },
    { label: "Cảnh báo đang mở", value: critical + warning, small: `${critical} nghiêm trọng`, cls: critical ? "red" : "" },
    { label: "Thiết bị hoạt động", value: online, small: `/ ${devices.length}`, cls: devices.length && !online ? "red" : "" },
    { label: "Thiếu hụt nước TB", value: num(avgDepletion), small: "% TAW" },
    { label: "Bản ghi cảm biến mới nhất", value: lastReading ? date(lastReading) : "—", small: lastReading ? dateTime(lastReading).split(" ")[1] : "", cls: "compact" },
  ];
  $("#d-kpis").innerHTML = tiles.map((t) => `<div class="card kpi"><div class="kpi-label">${esc(t.label)}</div>
    <div class="kpi-value ${t.cls || ""}">${esc(t.value)}<small>${esc(t.small)}</small></div></div>`).join("");
}

function sortedFarms() {
  return [...state.farms].sort((a, b) =>
    STATUS_ORDER.indexOf(statusOf(a)) - STATUS_ORDER.indexOf(statusOf(b)) || a.farm_id.localeCompare(b.farm_id));
}

function renderFarmList() {
  const farms = sortedFarms();
  const asOf = farms.map((f) => f.as_of_date).filter(Boolean).sort().pop();
  $("#d-asof").textContent = state.mode === "date" ? `Ngày ${date(state.day)}` : asOf ? `Số liệu ngày ${date(asOf)}` : "";
  $("#d-farm-list").innerHTML = farms.map((f) => {
    const dep = f.depletion_pct_taw;
    return `<li><button type="button" class="d-farm ${f.farm_id === state.selected ? "selected" : ""}" data-farm="${esc(f.farm_id)}" aria-pressed="${f.farm_id === state.selected}">
      <span class="d-farm-top"><strong>${esc(farmName(f.farm_id))}</strong>${pill(statusOf(f))}</span>
      <span class="d-farm-meta">${esc(STAGE[f.stage] || f.stage || "—")} · ngày ${num(f.das)} sau gieo · ${num(f.open_alerts)} cảnh báo mở</span>
      <span class="d-dep"><span class="progress"><span style="width:${Math.min(100, dep || 0)}%"></span></span>
      <small>Thiếu hụt ${num(dep)} % TAW · độ ẩm đất ${num(f.vwc_mean_pct, 1)} %</small></span>
    </button></li>`;
  }).join("") || '<li class="d-empty">Chưa có dữ liệu farm_status.</li>';

  const select = $("#d-farm");
  const current = select.value;
  select.innerHTML = '<option value="">Tất cả</option>' +
    state.data.farms.map((f) => `<option value="${esc(f.farm_id)}">${esc(farmName(f.farm_id))}</option>`).join("");
  select.value = current;
}

function renderMap() {
  const box = $("#d-map");
  const farms = state.farms.filter((f) => f.latitude != null && f.longitude != null);
  $("#d-map-legend").innerHTML = STATUS_ORDER.filter((k) => k !== "waterlogged")
    .map((k) => `<span><i style="background:${STATUS[k].color}"></i>${esc(k === "alert" ? "Nghiêm trọng / ngập" : STATUS[k].label)}</span>`).join("");
  if (!window.L) { box.innerHTML = '<p class="d-empty">Không tải được thư viện bản đồ.</p>'; return; }
  if (!state.map) {
    state.map = L.map(box, { scrollWheelZoom: false, attributionControl: true });
    L.tileLayer("https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
      { attribution: "Tiles © Esri — HERE, Garmin, OpenStreetMap contributors", maxZoom: 19 }).addTo(state.map);
  }
  state.markers.forEach((m) => m.remove());
  state.markers.clear();
  for (const f of farms) {
    const s = STATUS[statusOf(f)];
    const marker = L.circleMarker([f.latitude, f.longitude], {
      radius: f.farm_id === state.selected ? 11 : 8, color: "#ffffff", weight: 2, fillColor: s.color, fillOpacity: 1,
    }).addTo(state.map);
    marker.bindTooltip(farmName(f.farm_id), { permanent: true, direction: "top", offset: [0, -8], className: "d-map-label" });
    marker.bindPopup(`<strong>${esc(farmName(f.farm_id))}</strong><br>${esc(s.label)} · ${esc(STAGE[f.stage] || "—")}<br>Thiếu hụt ${num(f.depletion_pct_taw)} % TAW`);
    marker.on("click", () => selectFarm(f.farm_id));
    state.markers.set(f.farm_id, marker);
  }
  if (farms.length && !state.fitted) {
    state.map.invalidateSize(); // the container may have been sized after the map was created
    state.map.fitBounds(L.latLngBounds(farms.map((f) => [f.latitude, f.longitude])).pad(0.2), { maxZoom: 13 });
    state.fitted = true;
  }
}

// ---- farm detail ------------------------------------------------------------------------------

function renderSeason(farm, season) {
  if (!season) {
    $("#d-season").innerHTML = '<p class="d-empty">Chưa có season_info cho thửa này.</p>';
    return;
  }
  const stages = typeof season.stages === "string" ? JSON.parse(season.stages) : (season.stages || []);
  const total = season.season_length_days || stages.at(-1)?.das_end || 1;
  const das = Math.min(farm?.das ?? season.today_das ?? 0, total);
  const bar = stages.map((s) => `<span style="width:${(100 * (s.das_end - s.das_start)) / total}%;background:${STAGE_COLOR[s.stage] || "#b5d6f3"}" title="${esc(STAGE[s.stage] || s.stage)}: ngày ${s.das_start}–${s.das_end} sau gieo"></span>`).join("");
  const facts = [
    ["Giống", season.variety],
    ["Ngày gieo", date(season.planting_date)],
    ["Thu hoạch", season.actual_harvest_date ? `${date(season.actual_harvest_date)} (thực tế)` : `${date(season.expected_harvest_date)} (dự kiến)`],
    ["Ngày sau gieo", `${num(farm?.das ?? season.today_das)} / ${num(total)}`],
    ["Giai đoạn", STAGE[farm?.stage || season.today_stage] || farm?.stage || "—"],
    ["Đất", [SOIL[farm?.soil_texture] || farm?.soil_texture, farm?.drainage && `thoát nước ${DRAINAGE[farm.drainage] || farm.drainage}`].filter(Boolean).join(", ") || "—"],
    ["Tưới", IRRIGATION[season.irrigation_method] || season.irrigation_method || "—"],
    ["Hệ số Ks", num(farm?.ks, 2)],
  ];
  $("#d-season").innerHTML = `<dl class="d-facts">${facts.map(([k, v]) => `<div><dt>${esc(k)}</dt><dd>${esc(v ?? "—")}</dd></div>`).join("")}</dl>
    <div class="d-stage">
      <div class="d-stage-bar" role="img" aria-label="Tiến độ vụ: ngày ${das} trên ${total}">${bar}<i style="left:${(100 * das) / total}%"></i></div>
      <div class="d-stage-labels">${stages.map((s) => `<span style="width:${(100 * (s.das_end - s.das_start)) / total}%">${esc(STAGE[s.stage] || s.stage)}</span>`).join("")}</div>
    </div>`;
}

function renderDevices(devices) {
  const head = "<thead><tr><th>Cảm biến</th><th>Trạng thái</th><th class=\"num\">Pin</th><th class=\"num\">Sóng</th><th class=\"num\">Phủ 24h</th><th class=\"num\">Độ ẩm đất</th><th class=\"num\">Oxy đất</th></tr></thead>";
  const rows = devices.map((d) => {
    const offline = d.minutes_since_last > LIVE_THRESHOLDS.offlineWarnMinutes;
    const s = offline ? `<span class="status-pill status-risk">Mất tín hiệu ${esc(formatDuration(d.minutes_since_last))}</span>`
      : '<span class="status-pill status-stable">Đang gửi</span>';
    return `<tr><td><strong>${esc(capitalize(deviceName(d.device_id)))}</strong><small class="d-sub">cuối: ${esc(dateTime(d.last_seen_ts))}</small></td><td>${s}</td>
      <td class="num">${num(d.battery_pct)} %</td><td class="num">${num(d.rssi_dbm)} dBm</td><td class="num">${num(d.coverage_pct_24h)} %</td>
      <td class="num">${num(d.vwc_pct, 1)} %</td><td class="num">${num(d.soil_oxygen_pct, 1)} %</td></tr>`;
  }).join("");
  $("#d-devices").innerHTML = head + `<tbody>${rows || '<tr><td colspan="7" class="d-empty">Chưa có thiết bị nào gửi dữ liệu.</td></tr>'}</tbody>`;
}

function renderDetail() {
  const { seasons, readings } = state.data;
  const farm = state.farms.find((f) => f.farm_id === state.selected);
  if (!farm) {
    $("#d-detail-title").textContent = "Chưa có thửa nào";
    return;
  }
  $("#d-detail-title").textContent = `${farmName(farm.farm_id)} · ${plotName(farm.plot_id)}`;
  $("#d-detail-status").innerHTML = pill(statusOf(farm));
  renderSeason(farm, seasons.find((s) => s.season_id === farm.season_id));
  const days = state.days.get(farm.season_id) || [];
  const marker = state.mode === "now" ? null : farm.as_of_date;
  depletionChart(days, marker);
  waterChart(days, marker);
  const until = state.ref.now.getTime();
  const own = readings.filter((r) => r.farm_id === farm.farm_id && Date.parse(r.ts) <= until);
  const devices = state.alerts.devices.filter((d) => d.farm_id === farm.farm_id);
  vwcChart(own, devices.map((d) => d.device_id));
  renderDevices(devices);
}

function renderSummary() {
  const rows = state.data.summary.filter(inFilter);
  const head = `<thead><tr><th>Nông trại</th><th>Gieo</th><th>Thu hoạch</th><th class="num">Số ngày</th><th class="num">Mưa</th>
    <th class="num">Tưới</th><th class="num" title="ETc, mm">Cây cần</th><th class="num" title="ETa/ETc">Đáp ứng nước</th><th class="num">Ngày thiếu nước</th>
    <th class="num">… lúc ra hoa</th><th class="num">Ngày ngập</th><th class="num" title="GDD, °C·ngày">Tích ôn</th></tr></thead>`;
  const body = rows.map((s) => `<tr data-farm="${esc(s.farm_id)}"><td><strong>${esc(farmName(s.farm_id))}</strong></td>
    <td>${date(s.planting_date)}</td><td>${date(s.harvest_date)}</td><td class="num">${num(s.days)}</td>
    <td class="num">${num(s.precip_total_mm)} mm</td><td class="num">${num(s.irrigation_total_mm)} mm</td>
    <td class="num">${num(s.etc_total_mm)} mm</td><td class="num">${num(s.eta_etc_ratio, 2)}</td>
    <td class="num">${num(s.water_stress_days)}</td><td class="num">${num(s.stress_days_flowering)}</td>
    <td class="num">${num(s.waterlog_days)}</td><td class="num">${num(s.gdd_total)}</td></tr>`).join("");
  $("#d-summary").innerHTML = head + `<tbody>${body || '<tr><td colspan="12" class="d-empty">Chưa có season_summary.</td></tr>'}</tbody>`;
}

// ---- crop situation ---------------------------------------------------------------------------

function cropCard(farm) {
  const days = state.days.get(farm.season_id) || [];
  const c = cropSituation(days, state.ref.asOfBySeason[farm.season_id], state.data.gold);
  const r = c.row;
  const dep = r?.depletion_pct_taw;
  const water = r && c.phase === "during" ? `
    <div class="d-water">
      <div class="d-water-top"><span>Nước vùng rễ đã cạn</span><strong>${num(dep)} % TAW</strong></div>
      <div class="d-water-bar lvl-${c.level}" role="img" aria-label="Thiếu hụt ${num(dep)} % TAW, ngưỡng thiếu nước ${num(c.rawPct)} %">
        <span style="width:${Math.min(100, dep || 0)}%"></span><i style="left:${c.rawPct}%"></i>
      </div>
      <div class="d-water-scale"><span>0 %</span><span style="left:${c.rawPct}%">ngưỡng thiếu nước ${num(c.rawPct)} %</span><span>100 %</span></div>
    </div>` : "";
  const facts = r && c.phase === "during" ? `<dl class="d-crop-facts">
      <div><dt>Mưa 7 ngày</dt><dd>${num(c.rain7)} mm</dd></div>
      <div><dt>Tưới 7 ngày</dt><dd>${num(c.irrigation7)} mm</dd></div>
      <div><dt>Cây dùng</dt><dd>${num(r.etc_mm, 1)} mm/ngày</dd></div>
      <div><dt>Hệ số Ks</dt><dd>${num(r.ks, 2)}</dd></div>
    </dl>` : "";
  const items = c.advice.map((a) => `<li class="lvl-${a.level}">${ICON[a.level] || ICON.info}<span><strong>${esc(LEVEL_LABEL[a.level])}:</strong> ${esc(a.text)}</span></li>`).join("");
  const ops = c.upcoming.length ? `<div class="d-ops"><span class="kicker">Việc sắp tới (7 ngày)</span><ul>${c.upcoming.map((o) =>
    `<li><strong>${date(o.start_date).slice(0, 5)}</strong> ${esc(String(o.message || "").replace(/^Đến hạn /, ""))}</li>`).join("")}</ul></div>` : "";
  const stage = r ? `${esc(stageLabel(r.stage))} · ngày ${num(r.das)} sau gieo` : c.phase === "before" ? "Chưa gieo" : "—";
  // In "now" mode the reference is the season's last day with data; say so when that day is long past.
  const today = new Date().toISOString().slice(0, 10);
  const over = state.mode !== "date" && r && days.length && r.date === days.at(-1).date && r.date < today;
  const overNote = over ? `<p class="d-crop-over">Vụ đã kết thúc: số liệu dưới đây là ngày cuối của vụ (${date(r.date)}). Chọn “Mốc thời gian → Chọn ngày” để xem lại giữa vụ.</p>` : "";
  return `<article class="d-crop-card lvl-${c.level} ${farm.farm_id === state.selected ? "selected" : ""}" data-farm="${esc(farm.farm_id)}" tabindex="0">
    <header><strong>${esc(farmName(farm.farm_id))}</strong>${pill(statusOf(farm))}</header>
    <p class="d-crop-stage">${stage}${r ? ` · ${date(r.date)}` : ""}</p>
    ${overNote}${water}${facts}
    <ul class="d-advice">${items}</ul>
    ${ops}
  </article>`;
}

function stageLabel(stage) {
  return STAGE[stage] || stage || "—";
}

function renderCrop() {
  const farms = sortedFarms().filter(inFilter);
  $("#d-crop").innerHTML = farms.map(cropCard).join("") || '<p class="d-empty">Chưa có dữ liệu season_daily.</p>';
}

function renderTimeBanner() {
  const el = $("#d-timebanner");
  if (state.mode === "now") { el.innerHTML = ""; return; }
  const text = state.mode === "date"
    ? `Đang xem lại ngày <strong>${date(state.day)}</strong>: cảnh báo, trạng thái thửa, tình hình cây trồng và thiết bị đều tính tại ngày này.`
    : "Đang xem tại <strong>thời điểm dữ liệu mới nhất</strong>: thiết bị được đánh giá như lúc bản ghi cuối vừa đến, không báo dữ liệu cũ.";
  el.innerHTML = `<div class="d-banner"><span>${text}</span><button type="button" class="d-btn-ghost" id="d-back-now">Về hiện tại</button></div>`;
  $("#d-back-now").addEventListener("click", () => setMode("now"));
}

// Reference moment of the current mode: the day Gold alerts and the crop are judged at, per season,
// and the moment device alerts are judged at.
function reference() {
  const { farms, readings } = state.data;
  if (state.mode === "date" && state.day) {
    return { asOfBySeason: Object.fromEntries(farms.map((f) => [f.season_id, state.day])),
      now: new Date(`${state.day}T23:59:59+07:00`), freshness: false };
  }
  const asOfBySeason = Object.fromEntries(farms.map((f) => [f.season_id, f.as_of_date]));
  if (state.mode === "latest") {
    const last = readings.reduce((m, r) => (r.ts > m ? r.ts : m), "");
    return { asOfBySeason, now: last ? new Date(Date.parse(last) + 60000) : new Date(), freshness: false };
  }
  return { asOfBySeason, now: new Date(), freshness: true };
}

function compute() {
  const { data } = state;
  state.ref = reference();
  state.alerts = buildAlerts({ readings: data.readings, farms: data.farms, gold: data.gold, now: state.ref.now,
    asOfBySeason: state.ref.asOfBySeason, freshness: state.ref.freshness });
  state.days = bySeason(data.daily);
  const open = state.alerts.active.filter((a) => a.source === "gold");
  state.farms = data.farms.map((f) => (state.days.get(f.season_id)?.length
    ? farmStateAt(f, state.days.get(f.season_id), state.ref.asOfBySeason[f.season_id], open) : f));
}

// A day worth showing when the viewer picks "Chọn ngày" without a date: the start of the latest
// critical crop alert, else the last day with data.
function defaultDay() {
  const critical = state.data.gold.filter((a) => a.severity === "critical" && a.start_date).map((a) => a.start_date).sort();
  const last = state.data.daily.map((d) => d.date).sort().at(-1);
  return critical.at(-1) || last || new Date().toISOString().slice(0, 10);
}

function setMode(mode, day = null) {
  state.mode = mode;
  // before the first load there is nothing to pick a default day from; refresh() picks it then
  if (mode === "date") state.day = day || state.day || (state.data ? defaultDay() : null);
  $("#d-mode").value = mode;
  $("#d-date-wrap").hidden = mode !== "date";
  if (state.day) $("#d-date").value = state.day;
  if (!state.data) return;
  compute();
  renderAll();
}

// ---- wiring ---------------------------------------------------------------------------------

function selectFarm(farmId) {
  state.selected = farmId;
  renderCrop();
  renderFarmList();
  renderMap();
  renderDetail();
}

function renderErrors() {
  const entries = Object.entries(state.errors);
  $("#d-errors").innerHTML = entries.length
    ? `<div class="card d-error"><strong>Một số bảng không đọc được</strong><ul>${entries.map(([t, m]) => `<li><code>${esc(t)}</code>: ${esc(m)}</li>`).join("")}</ul></div>`
    : "";
}

function renderAll() {
  renderErrors();
  renderTimeBanner();
  renderAlerts();
  renderCrop();
  renderKpis();
  renderFarmList();
  renderMap();
  renderDetail();
  renderSummary();
  qualityChart(state.data.quality);
}

async function refresh() {
  if (state.loading) return;
  state.loading = true;
  $("#d-refresh").disabled = true;
  $("#d-updated").textContent = "Đang tải dữ liệu…";
  try {
    await loadConfig();
    const { data, errors } = await loadAll();
    state.data = data;
    state.errors = errors;
    const dates = data.daily.map((d) => d.date).sort();
    if (dates.length) { $("#d-date").min = dates[0]; $("#d-date").max = dates.at(-1); }
    if (state.mode === "date" && !state.day) { state.day = defaultDay(); $("#d-date").value = state.day; }
    compute();
    if (!state.selected || !data.farms.some((f) => f.farm_id === state.selected)) {
      state.selected = state.farm || sortedFarms()[0]?.farm_id || null;
    }
    renderAll();
    if (state.mode === "now") announce(state.alerts.active);
    $("#d-updated").textContent = `Cập nhật lúc ${new Date().toLocaleTimeString("vi-VN")} · tự làm mới mỗi ${REFRESH_MS / 60000} phút`;
  } catch (error) {
    $("#d-updated").textContent = "Không tải được dữ liệu.";
    $("#d-errors").innerHTML = `<div class="card d-error"><strong>Không kết nối được Supabase</strong><p>${esc(error.message)}</p>
      <p class="d-note">Cần đặt <code>SUPABASE_URL</code> và <code>SUPABASE_ANON_KEY</code> trong Vercel → Settings → Environment Variables, rồi redeploy. Xem <code>docs/dashboard.md</code>.</p></div>`;
  } finally {
    state.loading = false;
    $("#d-refresh").disabled = false;
  }
}

function bind() {
  $("#d-refresh").addEventListener("click", refresh);
  $("#d-farm").addEventListener("change", (e) => {
    state.farm = e.target.value;
    if (state.farm) state.selected = state.farm;
    if (state.data) { renderAlerts(); renderSummary(); selectFarm(state.selected); }
  });
  $("#d-mode").addEventListener("change", (e) => setMode(e.target.value));
  $("#d-date").addEventListener("change", (e) => { if (e.target.value) setMode("date", e.target.value); });
  $("#d-alert-list").addEventListener("click", (e) => {
    const button = e.target.closest("[data-day]");
    if (!button) return;
    setMode("date", button.dataset.day);
    state.alertTab = "active";
    renderAlerts();
    $("#d-timebanner").scrollIntoView({ behavior: "smooth", block: "start" });
  });
  const pickCard = (e) => {
    const card = e.target.closest("[data-farm]");
    if (card && (e.type === "click" || e.key === "Enter")) selectFarm(card.dataset.farm);
  };
  $("#d-crop").addEventListener("click", pickCard);
  $("#d-crop").addEventListener("keydown", pickCard);
  document.querySelectorAll("[data-alert-tab]").forEach((b) => b.addEventListener("click", () => {
    state.alertTab = b.dataset.alertTab;
    renderAlerts();
  }));
  $("#d-farm-list").addEventListener("click", (e) => {
    const button = e.target.closest("[data-farm]");
    if (button) selectFarm(button.dataset.farm);
  });
  $("#d-summary").addEventListener("click", (e) => {
    const row = e.target.closest("[data-farm]");
    if (row) { selectFarm(row.dataset.farm); $("#d-detail").scrollIntoView({ behavior: "smooth", block: "start" }); }
  });
  const notify = $("#d-notify");
  if (!("Notification" in window)) notify.hidden = true;
  notify.addEventListener("click", async () => {
    if (!state.notify && Notification.permission !== "granted") await Notification.requestPermission();
    state.notify = !state.notify && Notification.permission === "granted";
    notify.setAttribute("aria-pressed", String(state.notify));
    notify.textContent = state.notify ? "Đang bật thông báo" : "Bật thông báo";
    if (Notification.permission === "denied") toast("Trình duyệt đã chặn thông báo cho trang này.");
  });
  setInterval(() => { if (!document.hidden) refresh(); }, REFRESH_MS);
}

bind();
refresh();
