# Dashboard dữ liệu vận hành (`/dashboard`)

Trang `/dashboard` trên Vercel đọc thẳng schema `serving` (bản sao trên Supabase) và hiển thị:
trung tâm cảnh báo, tình hình cây trồng (việc cần làm cho từng thửa), chỉ số tổng quan, bản đồ và trạng thái từng thửa, cân bằng nước của vụ,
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
             web/dashboard/crop.js   tình hình cây trồng và lời khuyên tại một ngày (logic thuần, có unit test)
             web/dashboard/labels.js tên dễ đọc thay cho mã: nông trại, thửa, cảm biến, lý do loại bản ghi (có unit test)
             web/dashboard/charts.js biểu đồ Chart.js
             web/dashboard/main.js   gắn dữ liệu vào giao diện, tự làm mới 5 phút/lần
```

Trang chỉ đọc: dùng **anon key** (công khai theo thiết kế, chỉ SELECT được những gì role `anon`
được GRANT). Không bao giờ dùng `service_role` key cho trang này.

| Bảng / view | Dùng cho |
|---|---|
| `farm_status` | bản đồ, danh sách thửa, `as_of_date` để xét cảnh báo Gold đang mở, độ mới của dữ liệu |
| `season_info` | giống, ngày gieo, giai đoạn, thanh tiến độ vụ |
| `season_daily` | tình hình cây trồng, trạng thái thửa ở ngày xem lại, biểu đồ thiếu hụt nước (% TAW so với RAW), mưa + tưới |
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

## Mốc thời gian

Ô **Mốc thời gian** quyết định "hôm nay" là ngày nào khi tính cảnh báo, trạng thái thửa, tình hình cây trồng và thiết bị:

| Chế độ | Ngày của vụ (xét cảnh báo Gold, thẻ cây trồng) | Thời điểm xét thiết bị | Báo dữ liệu cũ (`data_stale`) |
|---|---|---|---|
| **Hiện tại** (mặc định) | `farm_status.as_of_date` (ngày cuối có số liệu của vụ) | giờ hiện tại của trình duyệt | có |
| **Ngày dữ liệu mới nhất** | `farm_status.as_of_date` | bản ghi cảm biến cuối + 1 phút | không |
| **Chọn ngày…** | ngày được chọn, cho mọi vụ | 23:59:59 (giờ VN) của ngày đó; bỏ qua bản ghi sau đó | không |

Ở chế độ chọn ngày, trạng thái thửa trên bản đồ và danh sách được tính lại từ `season_daily` theo đúng thứ tự
của `gold_to_serving.py`: có cảnh báo nghiêm trọng đang mở → *Cảnh báo*, rồi ngập úng, rồi thiếu nước, còn lại *Bình thường*.
Biểu đồ thiếu hụt nước và mưa/tưới có vạch đứt đánh dấu ngày đang xem. Mỗi cảnh báo Gold có nút **Xem ngày này**
để nhảy tới ngày bắt đầu đợt đó; chọn chế độ ngày lần đầu sẽ mở ngày bắt đầu của cảnh báo nghiêm trọng gần nhất.

Vì sao cần: bộ dữ liệu PoC có các vụ đã kết thúc (ngày cuối 29/01–05/03/2026), nên ở chế độ *Hiện tại*
các đợt thiếu nước lúc ra hoa, ngập úng... đều đã đóng. Chọn một ngày giữa vụ (ví dụ 10/01/2026) để thấy
dashboard như lúc vụ đang chạy: nông trại 01 thiếu nước lúc ra hoa, nông trại 02 ngập úng sau mưa lớn,
nông trại 04 vừa vượt ngưỡng thiếu nước.

## Tình hình cây trồng

Mỗi thửa một thẻ (`web/dashboard/crop.js`), đọc dòng `season_daily` của ngày đang xem. Mọi con số lấy từ
cân bằng nước FAO-56 của Gold (`src/lakehouse/gold.py`); dashboard chỉ thêm câu chữ khuyến nghị và ước lượng số ngày.

- **Thanh nước vùng rễ**: `depletion_pct_taw` (% TAW đã cạn) với vạch ngưỡng thiếu nước RAW/TAW (thường 60 %).
- **Số liệu**: mưa và tưới cộng 7 ngày gần nhất, nước cây dùng trong ngày (`etc_mm`), hệ số Ks.
- **Việc sắp tới**: các `operation_due` (bón thúc, làm cỏ, thu hoạch...) rơi vào 7 ngày tới.

Khuyến nghị, sắp nghiêm trọng → cảnh báo → ổn → lưu ý:

| Điều kiện (dòng `season_daily`) | Mức | Nội dung |
|---|---|---|
| `waterlog_flag` | nghiêm trọng | Ngập úng: khơi rãnh, ngừng tưới |
| `ks < 1` khi ra hoa (`mid_season`) | nghiêm trọng | Thiếu nước lúc ra hoa: tưới ngay khoảng `depletion_mm` mm |
| `ks < 1` giai đoạn khác | cảnh báo | Cây đang thiếu nước: tưới khoảng `depletion_mm` mm |
| `depletion_mm ≥ raw_mm` nhưng `ks = 1` (không phải giai đoạn chín) | cảnh báo | Vừa vượt ngưỡng trong ngày, sẽ thiếu nước từ ngày mai |
| chạm RAW trong ≤ 3 ngày với `etc_mm` hôm nay, không mưa, không tưới | cảnh báo khi ra hoa, lưu ý giai đoạn khác | Lên lịch tưới |
| mưa ≥ 30 mm khi ra hoa | cảnh báo | Kiểm tra rãnh, nguy cơ rụng hoa (giống `heavy_rain_flowering`) |
| `heat_stress_flag` hoặc nhiệt độ tối đa ≥ 35 °C | cảnh báo | Tưới sáng sớm hoặc chiều mát (giống `heat_stress`) |
| giai đoạn chín (`late_season`) | lưu ý | Đất khô dần là bình thường, giảm/ngừng tưới; không bao giờ khuyên tưới |
| không có mục cảnh báo nào | ổn | Đủ nước (dưới RAW), hoặc không cần tưới vì cây đang chín |

Ks của Gold tính theo độ thiếu hụt **đầu ngày**, còn `depletion_pct_taw` là **cuối ngày**; dòng "vừa vượt ngưỡng"
xử lý ngày chuyển tiếp đó để thẻ không vừa hiện 63 % TAW vừa nói "đủ nước". Trước ngày gieo và sau ngày cuối vụ
thẻ chỉ ghi chú; ở chế độ *Hiện tại* thẻ của vụ đã kết thúc có dòng nhắc chọn ngày để xem lại giữa vụ.
Ngưỡng nằm trong `CROP_THRESHOLDS` ở `web/dashboard/crop.js`.

## Logic cảnh báo

Hai nguồn, gộp vào một danh sách, sắp nghiêm trọng trước rồi mới nhất trước. Tab *Đang mở* chia hai nhóm:
**Cây trồng** (cảnh báo Gold về thiếu nước, ngập úng, mưa lớn, nắng nóng, việc canh tác trễ hạn, và `waterlog_now`) và **Thiết bị & dữ liệu**
(mất tín hiệu, pin, sóng, độ phủ, dữ liệu cũ; kể cả `battery_low`, `low_sensor_coverage` của Gold).

**1. Cảnh báo Gold** (`serving.alerts`, Spark tính hằng ngày trong `silver_to_gold.py` theo
`src/lakehouse/alerts.py`). Dashboard không tính lại, chỉ xét một cảnh báo **đang mở** khi
đợt cảnh báo đã bắt đầu và chưa kết thúc tại ngày của vụ theo mốc thời gian
(`start_date ≤ ngày ≤ end_date`, hoặc `ongoing = true` và `start_date ≤ ngày`),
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
- Ở chế độ *Hiện tại*, thời điểm so sánh là **giờ hiện tại** của trình duyệt. Nếu dữ liệu đã cũ (ví dụ bản dump dừng ở 10/03/2026),
  dashboard sẽ báo mất tín hiệu và dữ liệu cũ: đó là đúng sự thật, không phải lỗi giao diện. Hai chế độ còn lại xem mục *Mốc thời gian*.
- Khi làm mới ở chế độ *Hiện tại* mà xuất hiện cảnh báo mới (mức cảnh báo trở lên), trang hiện thông báo nhỏ; bấm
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

## Tên hiển thị

Trang không hiện tên biến hay mã nội bộ; `web/dashboard/labels.js` đổi chúng sang tên thường:

| Mã lưu trong serving | Hiển thị |
|---|---|
| `BINHTHUAN_01` | Nông trại 01 |
| `BINHTHUAN_01_P01` | thửa 1 |
| `SN_BINHTHUAN_01_P01_02` | cảm biến 2 (thửa khác 1: "thửa 2 · cảm biến 1"); nhiều cảm biến: "cảm biến 1, 2" |
| `data_quality_daily.dq_rule` (`valid_json`, `required_fields`, `vwc_pct 0-60`...) | lý do loại bản ghi: "Bản tin hỏng, không đọc được", "Thiếu trường bắt buộc", "Độ ẩm đất ngoài 0–60 %"... |
| nguồn cảnh báo `gold` / `live` / `pipeline` | Phân tích hằng ngày / Thời gian thực / Đồng bộ dữ liệu |

Mã cảm biến và mã thửa nằm trong câu cảnh báo do pipeline viết cũng được đổi khi hiển thị. Một quy tắc DQ mới
chưa có trong `DQ_RULE_LABEL` sẽ hiện nguyên tên cho tới khi được thêm nhãn.
