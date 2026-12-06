// Read-only access to the `serving` schema on Supabase, through its REST API (PostgREST).
//
// The URL and the anon key come from /api/config (api/config.py), which reads the Vercel
// environment variables SUPABASE_URL and SUPABASE_ANON_KEY, so no key is stored in the repo.
// The anon key is public by design: it can only SELECT what the `anon` role was granted.

const SCHEMA = "serving";
const PAGE_SIZE = 1000; // Supabase's default "max rows" per request

let configPromise = null;

export function loadConfig() {
  if (!configPromise) {
    configPromise = fetch("/api/config", { headers: { Accept: "application/json" } }).then(async (res) => {
      const body = await res.json().catch(() => ({}));
      if (!res.ok || !body.supabaseUrl || !body.supabaseAnonKey) {
        throw new Error(body.error || "Chưa cấu hình SUPABASE_URL / SUPABASE_ANON_KEY trên Vercel.");
      }
      return { url: body.supabaseUrl.replace(/\/+$/, ""), key: body.supabaseAnonKey };
    });
    configPromise.catch(() => { configPromise = null; });
  }
  return configPromise;
}

// Supabase's own message (PostgREST JSON {message, hint} or the gateway's {message}), plus the usual fix.
function explain(status, text) {
  let detail = text;
  try {
    const body = JSON.parse(text);
    detail = [body.message || body.msg || body.error, body.hint].filter(Boolean).join(" · ") || text;
  } catch { /* not JSON: keep the raw text */ }
  detail = detail.slice(0, 240);
  let fix = "";
  if (/invalid api key|no api key|legacy api keys are disabled|jws|jwt/i.test(detail)) {
    fix = "Key sai hoặc không hợp lệ: kiểm tra SUPABASE_ANON_KEY đúng project và chưa bị tắt.";
  } else if (/permission denied for schema/i.test(detail)) {
    fix = "Thiếu quyền dùng schema: grant usage on schema serving to anon, authenticated;";
  } else if (/permission denied/i.test(detail)) {
    fix = "Thiếu quyền đọc bảng: grant select on all tables in schema serving to anon, authenticated;";
  } else if (/schema must be one of|invalid schema/i.test(detail)) {
    fix = "Chưa expose schema: thêm 'serving' vào Exposed schemas (Settings → Data API).";
  } else if (/does not exist|could not find/i.test(detail)) {
    fix = "Bảng chưa có trên Supabase: dump lại schema serving.";
  }
  return `HTTP ${status} — ${detail}${fix ? ` → ${fix}` : ""}`;
}

// Legacy anon keys are JWTs and go in both headers. The newer publishable keys (sb_publishable_...)
// are not JWTs: Supabase reads them from the apikey header only.
function authHeaders(key) {
  return key.startsWith("eyJ") ? { apikey: key, Authorization: `Bearer ${key}` } : { apikey: key };
}

// GET /rest/v1/<table>?<params>, every page. `params` is a PostgREST query, e.g.
// { select: "device_id,ts", farm_id: "eq.X", order: "ts.asc" }.
export async function select(table, params = {}, { limit = Infinity } = {}) {
  const { url, key } = await loadConfig();
  const query = new URLSearchParams(params).toString();
  const rows = [];
  for (let from = 0; from < limit; from += PAGE_SIZE) {
    const to = Math.min(from + PAGE_SIZE, limit) - 1;
    const res = await fetch(`${url}/rest/v1/${table}${query ? `?${query}` : ""}`, {
      headers: {
        ...authHeaders(key),
        "Accept-Profile": SCHEMA,
        Range: `${from}-${to}`,
        "Range-Unit": "items",
      },
    });
    if (!res.ok) throw new Error(`${table}: ${explain(res.status, await res.text())}`);
    const page = await res.json();
    rows.push(...page);
    if (page.length < to - from + 1) break;
  }
  return rows;
}

// Everything the dashboard draws, in parallel. Each table fails on its own: a missing table
// leaves its panel empty with the reason instead of blanking the whole page.
export async function loadAll() {
  const jobs = {
    farms: select("farm_status", { order: "farm_id.asc" }),
    seasons: select("season_info", { order: "farm_id.asc" }),
    daily: select("season_daily", {
      select: "season_id,farm_id,date,das,stage,depletion_mm,depletion_pct_taw,raw_mm,taw_mm,ks,precip_mm,effective_precip_mm,irrigation_mm,et0_mm,etc_mm,eta_mm,vwc_mean_pct,tmax_c,tmin_c,water_stress_flag,waterlog_flag,heat_stress_flag",
      order: "date.asc",
    }),
    readings: select("sensor_recent", {
      select: "device_id,plot_id,farm_id,ts,sample_interval_s,vwc_pct,soil_temp_c,soil_oxygen_pct,air_temp_c,rh_pct,battery_pct,rssi_dbm",
      order: "ts.asc",
    }),
    gold: select("alerts", { order: "start_date.desc" }),
    summary: select("season_summary", { order: "farm_id.asc" }),
    quality: select("data_quality_daily", { order: "date.asc" }),
  };
  const names = Object.keys(jobs);
  const settled = await Promise.allSettled(Object.values(jobs));
  const data = {};
  const errors = {};
  settled.forEach((r, i) => {
    data[names[i]] = r.status === "fulfilled" ? r.value : [];
    if (r.status === "rejected") errors[names[i]] = r.reason?.message || String(r.reason);
  });
  return { data, errors };
}
