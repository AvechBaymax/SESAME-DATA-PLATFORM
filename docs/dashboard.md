# Dashboard dữ liệu vận hành (`/dashboard`)

Trang `/dashboard` trên Vercel đọc thẳng schema `serving` (bản sao trên Supabase) và hiển thị:
trung tâm cảnh báo, chỉ số tổng quan, bản đồ và trạng thái từng thửa, cân bằng nước của vụ,
độ ẩm đất từ cảm biến, tình trạng thiết bị, tổng kết mùa vụ và chất lượng dữ liệu.
Trang này tách riêng khỏi SPA OpenSesame (`web/index.html`); hai trang chỉ dùng chung `styles.css` và topbar.

## Luồng dữ liệu

```
Postgres local (serving)  --Airflow: supabase_sync-->  Supabase (schema serving)
                                              |
                     REST /rest/v1/<bảng>  (PostgREST, header Accept-Profile: serving)
                                              |
Trình duyệt: /dashboard  --GET /api/config-->  Vercel function api/config.py (đọc env)
             web/dashboard/api.js    tải các bảng, tự phân trang 1000 dòng/lần
             web/dashboard/alerts.js quyết định cảnh báo nào đang mở (logic thuần, có unit test)
             web/dashboard/charts.js biểu đồ Chart.js
             web/dashboard/main.js   gắn dữ liệu vào giao diện, tự làm mới 5 phút/lần
```

Trang chỉ đọc: dùng **anon key** (công khai theo thiết kế, chỉ SELECT được những gì role `anon`
được GRANT). Không bao giờ dùng `service_role` key cho trang này.

| Bảng / view | Dùng cho |
|---|---|
| `farm_status` | bản đồ, danh sách thửa, `as_of_date` để xét cảnh báo Gold đang mở, độ mới của dữ liệu |
| `season_info` | giống, ngày gieo, giai đoạn, thanh tiến độ vụ |
| `season_daily` | biểu đồ thiếu hụt nước (% TAW so với RAW), mưa + tưới |
| `sensor_recent` | độ ẩm đất 7 ngày, tình trạng thiết bị, cảnh báo trực tiếp |
| `alerts` | cảnh báo Gold (Spark) |
| `season_summary` | bảng tổng kết mùa vụ |
| `data_quality_daily` | biểu đồ bản ghi bị loại theo quy tắc DQ |

## Đồng bộ lên Supabase (tự động)

`src/common/sync_supabase.py` chép các bảng serving từ Postgres local lên Supabase. Airflow chạy nó ở hai chỗ:

| Khi nào | Task | Chép gì |
|---|---|---|
| Sau `serving_export` (DAG `sesame_ingest_daily` 23:00 UTC mỗi ngày, và `sesame_poc_bootstrap`) | `supabase_sync` | cả 11 bảng |
| Mỗi 15 phút (DAG `sesame_supabase_sync`) | `sync_sensor_recent` | chỉ `sensor_recent`, để cảnh báo trực tiếp (mất tín hiệu, pin, oxy đất) trễ tối đa 15 phút |

Mỗi lần chạy:
1. Tạo schema `serving` và các bảng còn thiếu trên Supabase. Bảng nào có cột khác định nghĩa trong
   `lakehouse/serving.py` (platform đổi schema) thì bị xóa và tạo lại.
2. Trong **một transaction**: `TRUNCATE` các bảng, `COPY` từ một snapshot của Postgres local, tạo lại view
   `device_health`, `GRANT` quyền đọc cho `anon`, `authenticated`. Dashboard chỉ thấy dữ liệu cũ hoặc dữ liệu mới,
   không bao giờ thấy bảng đang chép dở. Lỗi giữa chừng thì rollback, Supabase giữ nguyên dữ liệu cũ, task báo đỏ.
3. So số dòng từng bảng giữa hai bên; lệch thì task báo lỗi.

Task chỉ chạy khi `serving_export` thành công (không đẩy dữ liệu hỏng lên web) và tự **skip** khi chưa
đặt `SUPABASE_DB_HOST`, nên máy không dùng Supabase vẫn chạy DAG xanh. Không cần `pg_dump` và GRANT bằng tay nữa.

Chạy tay (trong container Airflow): `python -m common.sync_supabase` hoặc `python -m common.sync_supabase --tables sensor_recent`.

## Logic cảnh báo

Hai nguồn, gộp vào một danh sách, sắp nghiêm trọng trước rồi mới nhất trước.

**1. Cảnh báo Gold** (`serving.alerts`, Spark tính hằng ngày trong `silver_to_gold.py` theo
`src/lakehouse/alerts.py`). Dashboard không tính lại, chỉ xét một cảnh báo **đang mở** khi
`ongoing = true` hoặc đợt cảnh báo chứa ngày hiện tại của vụ (`start_date ≤ farm_status.as_of_date ≤ end_date`),
giống cách `gold_to_serving.py` đếm `farm_status.open_alerts`. `operation_due` là lời nhắc,
không tính là cảnh báo mở. Các cảnh báo còn lại nằm ở tab *Lịch sử mùa vụ*.

**2. Cảnh báo trực tiếp**: trình duyệt kiểm tra mỗi lần làm mới, từ bản ghi mới nhất của từng thiết bị
và tuổi của dữ liệu serving. Gold chỉ chạy mỗi ngày một lần; các quy tắc này bắt được nút cảm biến
chết hay pipeline dừng trong vài phút.

| Quy tắc | Mức | Điều kiện | Nguồn ngưỡng |
|---|---|---|---|
| `device_offline` | cảnh báo / nghiêm trọng | không có bản ghi mới > 60 phút / > 24 giờ | giả định (4 lần lấy mẫu 15 phút) |
| `battery_low` | cảnh báo / nghiêm trọng | pin < 20 % / < 10 % | 20 % = `BATTERY_LOW_PCT` của Gold; 10 % giả định |
| `weak_signal` | cảnh báo | RSSI < −110 dBm | giả định |
| `waterlog_now` | nghiêm trọng | oxy đất < 10 % | `WATERLOG_O2_PCT` của Gold |
| `coverage_low` | cảnh báo | bản ghi trong 24 giờ trước bản ghi cuối < 50 % số mong đợi | rule `low_sensor_coverage` của Gold |
| `data_stale` | cảnh báo / nghiêm trọng | `farm_status.updated_at` cũ hơn 36 / 72 giờ | DAG `sesame_ingest_daily` chạy 23:00 mỗi ngày |

- Thiết bị đã mất tín hiệu chỉ báo `device_offline`; pin, sóng, độ phủ của nó là số liệu cũ nên không báo thêm.
- Cùng một quy tắc, cùng nông trại, cùng mức thì gộp làm một cảnh báo (liệt kê các thiết bị, báo giá trị tệ nhất).
- Thời điểm so sánh là **giờ hiện tại** của trình duyệt. Nếu dữ liệu đã cũ (ví dụ bản dump dừng ở 10/03/2026),
  dashboard sẽ báo mất tín hiệu và dữ liệu cũ: đó là đúng sự thật, không phải lỗi giao diện.
- Khi làm mới mà xuất hiện cảnh báo mới (mức cảnh báo trở lên), trang hiện thông báo nhỏ; bấm
  **Bật thông báo** để nhận thêm thông báo của trình duyệt.

Ngưỡng nằm trong `LIVE_THRESHOLDS` ở `web/dashboard/alerts.js`; tab *Quy tắc* trên trang liệt kê lại toàn bộ.
Unit test: `node --test tests/web/*.test.mjs`.

## Cài đặt

1. **Supabase → Airflow**: thêm vào `.env` ở thư mục gốc (lấy từ Supabase → Connect → *Session pooler*;
   mật khẩu là mật khẩu database, không phải API key; `.env` không bao giờ được commit):
   ```
   SUPABASE_DB_HOST=aws-0-<region>.pooler.supabase.com
   SUPABASE_DB_PORT=5432
   SUPABASE_DB_USER=postgres.<project-ref>
   SUPABASE_DB_PASSWORD=<mật khẩu database>
   ```
   rồi `docker compose --env-file .env -f infrastructure/docker/docker-compose.yml up -d --force-recreate`.
   Trong Airflow UI bật (unpause) DAG `sesame_supabase_sync`, và trigger `sesame_ingest_daily` một lần để chép đủ 11 bảng
   (hoặc chạy tay `python -m common.sync_supabase` trong container scheduler).
   Settings → Data API → *Exposed schemas*: thêm `serving`. Nếu bảng bật RLS (`relrowsecurity`) thì thêm policy
   `create policy read_all on serving.<bảng> for select to anon using (true);`, nếu không API trả `[]`.
2. **Vercel** → Project → Settings → Environment Variables, thêm cho Production và Preview:
   - `SUPABASE_URL` = `https://<project-ref>.supabase.co`
   - `SUPABASE_ANON_KEY` = anon public key (Settings → API Keys)
   rồi Redeploy. Kiểm tra `https://<domain>/api/config` trả JSON có `supabaseUrl`.
3. Mở `https://<domain>/dashboard`. Lỗi đọc bảng nào sẽ hiện ngay trên đầu trang kèm nguyên nhân thường gặp
   (thiếu GRANT, chưa expose schema).

**Chạy local:** `SUPABASE_URL=... SUPABASE_ANON_KEY=... python3 web/local_server.py` rồi mở
`http://localhost:8765/dashboard`.
