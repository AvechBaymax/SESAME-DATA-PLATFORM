// Crop logic of the data dashboard: the state of each plot on a chosen day and what the grower
// should do. Pure functions over serving.season_daily rows, no DOM (tests/web/crop.test.mjs).
//
// Every number comes from the Gold daily water balance (FAO-56, src/lakehouse/gold.py):
//   depletion_mm  root-zone depletion at the end of the day
//   raw_mm        readily available water: above it the crop is stressed (Ks < 1)
//   taw_mm        total available water of the root zone
//   etc_mm        crop water use of the day
//   ks            water stress coefficient (1 = no stress)
// The dashboard adds no agronomy of its own beyond the advice wording and the
// "days until stress" estimate, which assumes no rain and no irrigation.

export const CROP_THRESHOLDS = {
  soonDays: 3,          // warn when the plot reaches RAW within this many days
  heavyRainMm: 30,      // lakehouse/alerts.py heavy_rain_flowering
  heatC: 35,            // lakehouse/alerts.py heat_stress
  upcomingDays: 7,      // field operations shown ahead
};

export const STAGE_LABEL = {
  initial: "Khởi đầu", development: "Phát triển", mid_season: "Ra hoa (giữa vụ)", late_season: "Chín (cuối vụ)",
};

const DAY = 86400000;

// ISO date (YYYY-MM-DD) n days after `iso`.
export function addDays(iso, n) {
  return new Date(Date.parse(`${iso}T00:00:00Z`) + n * DAY).toISOString().slice(0, 10);
}

function round(value, digits = 0) {
  const f = 10 ** digits;
  return Math.round(value * f) / f;
}

function fmt(value, digits = 0) {
  return round(value, digits).toLocaleString("vi-VN");
}

// season_id -> its season_daily rows sorted by date.
export function bySeason(daily) {
  const out = new Map();
  for (const row of daily) {
    if (!out.has(row.season_id)) out.set(row.season_id, []);
    out.get(row.season_id).push(row);
  }
  for (const rows of out.values()) rows.sort((a, b) => a.date.localeCompare(b.date));
  return out;
}

// Where `date` falls in a season: before sowing, during, or after its last day.
export function rowAt(days, date) {
  if (!days?.length || !date) return { phase: "none", row: null };
  if (date < days[0].date) return { phase: "before", row: null };
  if (date > days.at(-1).date) return { phase: "after", row: days.at(-1) };
  // the latest row on or before `date` (a missing day falls back to the day before)
  let row = days[0];
  for (const d of days) {
    if (d.date > date) break;
    row = d;
  }
  return { phase: "during", row };
}

// The plot as it was on `date`: the farm_status fields the map and the plot list read,
// recomputed from season_daily. Status follows gold_to_serving.py: an open critical alert,
// then waterlogging, then water stress, else normal.
export function farmStateAt(farm, days, date, openAlerts = []) {
  const { phase, row } = rowAt(days, date);
  const own = openAlerts.filter((a) => a.season_id === farm.season_id && a.rule !== "operation_due");
  if (!row) {
    return { ...farm, as_of_date: date, phase, das: null, stage: null, depletion_pct_taw: null, ks: null,
      vwc_mean_pct: null, status_color: null, open_alerts: 0 };
  }
  const status = own.some((a) => a.severity === "critical") ? "alert"
    : row.waterlog_flag ? "waterlogged" : row.water_stress_flag ? "water_stress" : "normal";
  return {
    ...farm,
    as_of_date: row.date,
    phase,
    das: row.das,
    stage: row.stage,
    depletion_pct_taw: row.depletion_pct_taw,
    ks: row.ks,
    vwc_mean_pct: row.vwc_mean_pct,
    status_color: status,
    open_alerts: own.length,
  };
}

// Days until the root zone reaches RAW at today's crop water use, with no rain and no irrigation.
// 0 when it is already there; null when it cannot be estimated.
export function daysToStress(row) {
  if (!row || row.raw_mm == null || row.depletion_mm == null) return null;
  if (row.depletion_mm >= row.raw_mm) return 0;
  if (!(row.etc_mm > 0)) return null;
  return Math.max(1, Math.ceil((row.raw_mm - row.depletion_mm) / row.etc_mm));
}

function sum(rows, key) {
  return rows.reduce((s, r) => s + (r[key] || 0), 0);
}

// What the grower should do on `date`, most urgent first. Each item: {level, text}, level is
// critical | warning | info | ok (ok only when nothing else applies).
export function advice(row, phase, { firstDate, th = CROP_THRESHOLDS } = {}) {
  if (phase === "none") return [{ level: "info", text: "Chưa có dữ liệu cân bằng nước cho vụ này." }];
  if (phase === "before") return [{ level: "info", text: `Chưa gieo: vụ bắt đầu ngày ${firstDate.split("-").reverse().join("/")}.` }];
  if (phase === "after") {
    return [{ level: "info", text: `Vụ đã kết thúc; số liệu cuối ngày ${row.date.split("-").reverse().join("/")}.` }];
  }
  const out = [];
  const flowering = row.stage === "mid_season";
  const ripening = row.stage === "late_season";   // the guide: cut irrigation, harvest at 2/3 yellow
  const refill = row.depletion_mm != null ? fmt(row.depletion_mm) : null;
  if (row.waterlog_flag) {
    out.push({ level: "critical", text: "Ngập úng: oxy trong đất dưới 10 %. Khơi rãnh thoát nước, ngừng tưới; mè rất sợ ngập." });
  }
  if (row.ks < 1) {
    out.push(flowering
      ? { level: "critical", text: `Thiếu nước lúc ra hoa (Ks = ${fmt(row.ks, 2)}): tưới ngay khoảng ${refill} mm để bù về mức đồng ruộng. Thiếu nước lúc này làm rụng hoa, lép hạt.` }
      : { level: "warning", text: `Cây đang thiếu nước (Ks = ${fmt(row.ks, 2)}): tưới khoảng ${refill} mm.` });
  } else if (!ripening) {
    const days = daysToStress(row);
    if (days === 0) {
      // Ks is judged on the depletion at the start of the day; it crossed RAW during the day
      out.push({ level: "warning",
        text: `Vừa vượt ngưỡng thiếu nước trong ngày (${fmt(row.depletion_pct_taw)} % TAW > ${fmt((100 * row.raw_mm) / row.taw_mm)} %): cây bắt đầu thiếu nước từ ngày mai nếu không mưa, không tưới. Tưới khoảng ${refill} mm.` });
    } else if (days != null && days <= th.soonDays) {
      out.push({ level: flowering ? "warning" : "info",
        text: `Khoảng ${days} ngày nữa chạm ngưỡng thiếu nước nếu không mưa, không tưới (cây dùng ${fmt(row.etc_mm, 1)} mm/ngày). Lên lịch tưới.` });
    }
  }
  if (flowering && row.precip_mm >= th.heavyRainMm) {
    out.push({ level: "warning", text: `Mưa lớn lúc ra hoa (${fmt(row.precip_mm)} mm): kiểm tra rãnh thoát nước, nguy cơ rụng hoa.` });
  }
  if (row.heat_stress_flag || row.tmax_c >= th.heatC) {
    out.push({ level: "warning", text: `Nắng nóng (tối đa ${fmt(row.tmax_c, 1)} °C): tưới vào sáng sớm hoặc chiều mát.` });
  }
  if (ripening) {
    out.push({ level: "info", text: "Giai đoạn chín: đất khô dần là bình thường, giảm hoặc ngừng tưới; thu hoạch khi 2/3 số quả và lá đã chuyển vàng." });
  }
  if (!out.some((a) => a.level === "critical" || a.level === "warning")) {
    const rawPct = row.taw_mm ? (100 * row.raw_mm) / row.taw_mm : null;
    if (rawPct == null || row.depletion_pct_taw < rawPct) {
      out.unshift({ level: "ok", text: `Đủ nước: thiếu hụt ${fmt(row.depletion_pct_taw)} % TAW, dưới ngưỡng ${fmt(rawPct)} %. Chưa cần tưới.` });
    } else if (ripening) {
      out.unshift({ level: "ok", text: `Không cần tưới: thiếu hụt ${fmt(row.depletion_pct_taw)} % TAW đã quá ngưỡng ${fmt(rawPct)} % nhưng cây đang chín.` });
    }
  }
  const rank = { critical: 0, warning: 1, ok: 2, info: 3 };
  return out.sort((a, b) => rank[a.level] - rank[b.level]);
}

// Everything the crop card of one plot shows for `date`.
//   days: the season's season_daily rows (sorted); gold: serving.alerts rows of any season.
export function cropSituation(days, date, gold = [], th = CROP_THRESHOLDS) {
  const { phase, row } = rowAt(days, date);
  const seasonId = days?.[0]?.season_id;
  const end = row ? row.date : date;
  const week = (days || []).filter((d) => d.date > addDays(end, -7) && d.date <= end);
  const upcoming = gold
    .filter((a) => a.rule === "operation_due" && a.season_id === seasonId
      && a.start_date >= date && a.start_date <= addDays(date, th.upcomingDays))
    .sort((a, b) => a.start_date.localeCompare(b.start_date));
  const items = advice(row, phase, { firstDate: days?.[0]?.date, th });
  const level = items[0]?.level || "info";
  return {
    phase,
    row,
    level,
    advice: items,
    rawPct: row?.taw_mm ? (100 * row.raw_mm) / row.taw_mm : null,
    daysToStress: phase === "during" ? daysToStress(row) : null,
    rain7: week.length ? sum(week, "precip_mm") : null,
    irrigation7: week.length ? sum(week, "irrigation_mm") : null,
    tmax7: week.length ? Math.max(...week.map((d) => d.tmax_c ?? -Infinity)) : null,
    upcoming,
  };
}
