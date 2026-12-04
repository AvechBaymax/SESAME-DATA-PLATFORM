# Nợ kỹ thuật (tech debt)

Danh sách những chỗ PoC đang làm "đủ dùng" nhưng chưa đạt chuẩn production,
kèm cách xử lý. Cập nhật file này mỗi khi phát hiện hoặc trả xong một khoản nợ.

Mức ưu tiên:

- **P1** — gây mất hoặc sai dữ liệu mà không ai biết; sửa ngay trong kỳ này.
- **P2** — phải xong trước khi lên server production.
- **P3** — cải thiện khi hệ thống lớn lên.

## Tóm tắt

| ID | Ưu tiên | Vấn đề | Nhóm |
|---|---|---|---|
| TD-01 | ~~P1~~ ✅ | `sensor_recent` chỉ được ghi từ batch mới của stream; lỗi bị nuốt, không tự bù — **đã sửa 04/12/2026** | Serving |
| TD-02 | P1 | Không có CI: test, lint, import DAG chỉ chạy tay | CI/CD |
| TD-03 | P1 | Không có cảnh báo khi job hoặc stream lỗi, chỉ in log | Giám sát |
| TD-04 | P1 | OWM API key từng bị commit (b0229da) | Bảo mật |
| TD-05 | P2 | Export serving = truncate + insert không atomic: web có lúc thấy bảng trống | Serving |
| TD-06 | P2 | Mật khẩu mặc định nằm trong compose (admin/admin, `*_dev`) | Bảo mật |
| TD-07 | P2 | Checkpoint của stream và database serving có thể lệch nhau | Streaming |
| TD-08 | ~~P2~~ ✅ | Một bảng nháp `_sensor_stage` dùng chung, không chịu được 2 writer cùng lúc — **đã sửa cùng TD-01** | Serving |
| TD-09 | P2 | Kafka 1 broker, replication factor 1; không có schema registry | Hạ tầng |
| TD-10 | P2 | Chạy bằng Docker Compose trên 1 máy; 1 Spark worker, 2 core | Hạ tầng |
| TD-11 | P2 | Chưa có bảo trì bảng Iceberg (expire snapshot, compaction, xóa file mồ côi) | Lakehouse |
| TD-12 | P2 | Nguồn dữ liệu cảm biến là mock; chưa có cổng nhận dữ liệu thật (MQTT → Kafka) | Ingest |
| TD-13 | P2 | Các ngưỡng DQ, tham số FAO-56 và ngưỡng cảnh báo mới lấy từ tài liệu, chưa hiệu chỉnh bằng dữ liệu thật | Nghiệp vụ |
| TD-14 | P2 | Web có bộ luật riêng (`api/_rules.py`) trên dữ liệu Earth Engine; trùng với Gold | Kiến trúc |
| TD-15 | P3 | Iceberg JDBC catalog; nên chuyển sang REST catalog | Lakehouse |
| TD-16 | P3 | Great Expectations, OpenLineage mới có trong sơ đồ, chưa có trong code | Chất lượng |
| TD-17 | P3 | Không có môi trường staging; chưa có hạ tầng dạng code (Terraform/Helm) | CI/CD |
| TD-18 | P3 | Topic DLQ không có ai đọc hay xử lý lại | Streaming |
| TD-19 | P3 | Export serving ghi lại toàn bộ bảng mỗi lần; sẽ chậm khi dữ liệu lớn | Serving |

## Chi tiết

### TD-01 · `sensor_recent` không tự bù khi lỗi (P1) — ✅ đã sửa

Cách đã làm và kết quả kiểm chứng: xem mục "Đã sửa" ở cuối file.

Phần đầy đủ ở cuối file. Tóm tắt:

- **Vấn đề.** Bảng chỉ được ghi trong `foreachBatch` của stream. Khi ghi lỗi, stream in một
  dòng log rồi đi tiếp. Checkpoint vẫn tiến lên, nên batch đó không bao giờ được ghi lại.
- **Cách sửa.**
  - Thêm bước đồng bộ lại từ Silver vào `serving_export`.
  - Thêm số đếm lỗi.
  - Thêm kiểm tra độ tươi của dữ liệu.

### TD-02 · Chưa có CI (P1)

- **Vấn đề.** 141 test và test import DAG chỉ chạy khi có người nhớ chạy. Merge có thể làm
  hỏng `main` mà không ai biết.
- **Cách sửa.** Thêm `.github/workflows/ci.yml`, chạy cho mỗi PR và mỗi lần push lên `main`:
  - `ruff check`
  - `pytest` (test Spark chạy trong container `sesame-spark`, hoặc đánh dấu để bỏ qua khi không
    có Java)
  - `python -c "import dags..."`
  - `docker build`

  Sau đó bật quy tắc bảo vệ nhánh `main`: chỉ cho merge khi CI xanh.

### TD-03 · Lỗi không ai được báo (P1)

- **Vấn đề.** Các lỗi sau chỉ nằm trong log container hoặc giao diện Airflow:
  - Task Airflow fail
  - Stream ghi serving lỗi (TD-01)
  - Stream bị chậm (consumer lag tăng)
- **Cách sửa.**
  - **Ngay:** thêm `on_failure_callback` cho DAG để gửi thông báo qua Discord, Slack hoặc
    email. Thêm DAG kiểm tra độ tươi mỗi giờ (xem phần TD-01).
  - **Production:** dùng Prometheus + Grafana.
    - Spark: bật metrics servlet.
    - Kafka: dùng kafka-exporter để đo consumer lag.
    - Airflow: bật statsd.
    - Đặt alert rule cho lag, thời gian từ lần ghi cuối và tỉ lệ batch lỗi.

### TD-04 · Key bị lộ trong lịch sử git (P1)

- **Cách sửa.**
  - Thu hồi key OWM cũ và tạo key mới.
  - Đổi mật khẩu database Supabase đã từng dán ra ngoài.
  - Thêm `gitleaks` vào CI để chặn các lần commit lộ key sau này.

  Việc viết lại lịch sử git là không bắt buộc. Thu hồi key là đủ, vì key cũ không còn dùng
  được nữa.

### TD-05 · Export serving không atomic (P2)

- **Vấn đề.** Spark JDBC `truncate` commit trước, rồi mới insert theo từng partition. Trong
  vài giây giữa hai bước, web có thể đọc thấy bảng trống hoặc thiếu dòng. Nếu job chết giữa
  chừng, bảng sẽ trống luôn.
- **Cách sửa.**
  - Ghi vào bảng tạm `serving._<bảng>_next`.
  - Sau đó, trong một transaction duy nhất:
    `BEGIN; TRUNCATE <bảng>; INSERT INTO <bảng> SELECT * FROM _<bảng>_next; COMMIT;`
  - Hoặc đổi tên bảng (swap) trong một transaction.

### TD-06 · Mật khẩu mặc định (P2)

- **Vấn đề.** Các mật khẩu mặc định nằm ngay trong file compose: Airflow `admin/admin`,
  `data_platform_dev`, `web_app_dev`, key RustFS.
- **Cách sửa.**
  - Bỏ hết giá trị mặc định: thiếu biến thì compose dừng (`${VAR:?}`).
  - Production: dùng K8s Secrets, Vault hoặc secret manager của nhà cung cấp cloud.

### TD-07 · Checkpoint lệch với database (P2)

- **Vấn đề.** Checkpoint nằm trong volume `spark_checkpoints`, database nằm trong volume
  Postgres. Xóa một bên mà giữ bên kia thì dữ liệu sẽ:
  - bị đọc lại vào Bronze (gây trùng), hoặc
  - không bao giờ vào serving.
- **Cách sửa.**
  - Ghi lại quy trình reset: xóa cả hai, hoặc chạy bước đồng bộ ở TD-01.
  - Có script `make reset-stream`.
  - Production: lưu checkpoint trên object storage (S3/RustFS), có sao lưu.

### TD-08 · Bảng nháp dùng chung (P2)

- **Vấn đề.** `serving._sensor_stage` bị ghi đè ở mỗi batch. Nếu stream và job đồng bộ (TD-01)
  cùng ghi một lúc, dữ liệu của hai bên sẽ lẫn vào nhau.
- **Cách sửa.**
  - Mỗi writer dùng bảng nháp riêng (`_sensor_stage_stream`, `_sensor_stage_sync`), hoặc
  - giữ `pg_advisory_lock` trong lúc stage và upsert.

### TD-09, TD-10 · Hạ tầng một máy (P2)

- **Cách sửa.**
  - Kafka: 3 broker, replication factor 3, `min.insync.replicas=2`.
  - Thêm schema registry (Apicurio hoặc Confluent) cho định dạng tin nhắn cảm biến.
  - Spark và Airflow chạy trên Kubernetes: Spark Operator, Strimzi, Helm chart chính thức của
    Airflow, và chuyển sang `KubernetesExecutor` hoặc `CeleryExecutor`.

### TD-11 · Bảo trì Iceberg (P2)

- **Vấn đề.** Mỗi micro-batch tạo snapshot và file nhỏ mới. Sau vài tháng, số file và
  metadata phình to, truy vấn chậm dần.
- **Cách sửa.** Thêm DAG `iceberg_maintenance` chạy hằng ngày, gọi:
  - `expire_snapshots` (giữ 7 ngày)
  - `rewrite_data_files` (gộp file nhỏ của Bronze và Silver)
  - `remove_orphan_files`

### TD-12, TD-13 · Dữ liệu thật (P2)

- **Cách sửa.**
  - Viết cổng nhận dữ liệu: thiết bị → MQTT broker → bridge sang Kafka, cùng định dạng tin
    nhắn với producer mock.
  - Có bảng quản lý thiết bị (cấp phát, thu hồi).
  - Giữ producer mock để chạy test.
  - Sau 1–2 tháng có dữ liệu thật, hiệu chỉnh lại các ngưỡng DQ, cảnh báo và tham số FAO-56
    cùng chuyên gia nông học.

### TD-14 · Hai bộ luật song song (P2)

- **Cách sửa.** Thống nhất một nguồn sự thật:
  - Web đọc cảnh báo từ `serving.alerts`.
  - `api/_rules.py` chỉ còn dùng cho giao diện thử kịch bản, hoặc được bỏ hẳn.

  Nếu vẫn cần ảnh vệ tinh từ Earth Engine, đưa nó vào pipeline thành một nguồn dữ liệu riêng
  (Landing → Bronze).

### TD-15 → TD-19 (P3)

- **TD-15:** chuyển sang REST catalog (Lakekeeper, Polaris hoặc Nessie) khi có nhiều engine
  cùng đọc.
- **TD-16:** chạy Great Expectations trong quy trình write-audit-publish bằng branch của
  Iceberg; dùng OpenLineage + Marquez cho lineage.
- **TD-17:** có 3 môi trường dev, staging, prod; hạ tầng viết bằng Terraform và Helm; CD tự
  deploy lên staging, deploy lên prod phải có người duyệt.
- **TD-18:** có job đọc DLQ, thống kê lỗi theo thiết bị, cho phép sửa rồi đẩy lại.
- **TD-19:** export từng phần: MERGE theo khóa, chỉ ghi các ngày có thay đổi.

---

## Sự cố: `serving.sensor_recent` trống

### Triệu chứng (máy dev của nhóm, 03/12/2026)

- `lakehouse.silver.fact_sensor_reading` có khoảng 79.300 số đo, từ 10/11/2025 đến
  10/03/2026.
- `serving.sensor_recent` có 0 dòng, nên view `device_health` cũng trống.
- Các bảng serving khác (do DAG ghi) vẫn có dữ liệu.

### Cách dữ liệu vào bảng

Chỉ có một đường: mỗi micro-batch, `write_recent()` (`src/jobs/sensor_stream.py`) làm hai
bước:

1. Ghi các số đo của batch vào `_sensor_stage`.
2. Chạy `INSERT … ON CONFLICT DO NOTHING` sang `sensor_recent`.

Job `serving_export` của DAG **không** đụng tới bảng này.

### Nguyên nhân gốc

Silver có dữ liệu, nghĩa là stream đã xử lý các batch. Nhưng không batch nào ghi được vào
serving. Thiết kế hiện tại có hai điểm yếu dẫn tới chuyện này:

1. **Lỗi bị nuốt.** `write_recent` bắt mọi exception, in dòng
   `serving.sensor_recent not updated: …` và trả về `serving failed`. Stream vẫn chạy tiếp.
2. **Không có đường bù.** Checkpoint đã tiến qua các offset đó, nên stream không bao giờ đọc
   lại các batch đã lỗi. Không có job nào chép từ Silver sang để bù.

Các tình huống cụ thể gây ra điều này (chưa xác nhận được cái nào đã xảy ra, vì log
cũ không còn):

- Dữ liệu mùa vụ đã được stream xử lý **trước khi** có lớp serving (commit e87c13d), hoặc
  trước khi container `spark-streaming` được khởi động lại với code mới.
- Volume Postgres bị xóa và tạo lại, nhưng volume `spark_checkpoints` vẫn giữ (TD-07).
- Ghi serving bị lỗi ở mọi batch: sai mật khẩu `SERVING_DB_PASSWORD`, thiếu bảng, hoặc Postgres
  chưa sẵn sàng.

### Xử lý tạm thời (đã hướng dẫn)

Chạy `write_recent` một lần trên 7 ngày cuối của Silver. Lệnh pyspark nằm trong lịch sử trao
đổi. Sau đó dump lại lên Supabase và chạy lại lệnh `grant`.

### Sửa triệt để (đề xuất ban đầu)

1. **Tự bù mỗi ngày.** Thêm bước `sync_sensor_recent` vào cuối `gold_to_serving.py`:
   - Đọc 7 ngày cuối của Silver.
   - Ghi vào bảng nháp riêng `_sensor_stage_sync`, rồi upsert
     `ON CONFLICT (device_id, ts) DO NOTHING`.
   - Vì upsert bỏ qua dòng đã có, chạy lại bao nhiêu lần cũng không sinh trùng.
   - Từ đó, mọi lỗ hổng sẽ được lấp ở lần chạy DAG kế tiếp.

   Bước này cũng giải quyết luôn TD-08: hai writer dùng hai bảng nháp khác nhau.
2. **Không im lặng nữa.**
   - Stream đếm số batch ghi serving lỗi liên tiếp và in mức ERROR kèm số đếm.
   - Nếu lỗi quá N batch liên tiếp (ví dụ 10), ghi một dòng vào bảng `serving.pipeline_health`
     để web và giám sát thấy được.
3. **Kiểm tra độ tươi.**
   - Thêm check `serving` vào `evaluate_pipeline.py`: so `max(ts)` và số dòng 7 ngày cuối giữa
     Silver và `sensor_recent`; lệch thì báo FAIL.
   - Thêm một task chạy sau `serving_export` trong DAG daily, fail nếu `sensor_recent` trống
     trong khi Silver có dữ liệu.
4. **Test.**
   - Unit test cho hàm chọn cửa sổ 7 ngày.
   - Test tích hợp: Silver có dữ liệu, `sensor_recent` trống → chạy sync → số dòng khớp.

### Kiểm tra sau khi sửa

```bash
docker exec airflow-postgres psql -U airflow -d sesame -c \
  "select farm_id, count(*), max(ts) from serving.sensor_recent group by 1;"
docker exec airflow-scheduler python -m jobs.evaluate_pipeline serving   # sau khi thêm check
```

Kỳ vọng: mỗi farm có khoảng 672 dòng cho mỗi thiết bị (7 ngày × 96 số đo/ngày, trừ phần bị
quarantine). `max(ts)` phải bằng `max(ts)` của Silver.

### Đã sửa (04/12/2026)

| Thay đổi | File |
|---|---|
| Gom phần ghi `sensor_recent` (stage → upsert) và phần so sánh với Silver vào một module dùng chung | `src/lakehouse/serving_jdbc.py` (mới) |
| Thêm bảng nháp riêng `_sensor_stage_sync`; thêm `recent_cutoff()` và `recent_gaps()` | `src/lakehouse/serving.py` |
| Bước đồng bộ lại sau khi export các bảng batch: upsert 7 ngày cuối của Silver, so sánh lại, **thoát với lỗi nếu còn thiếu**, nên task `serving_export` trên Airflow sẽ báo đỏ. Có cờ `--skip-recent-sync` để bỏ qua | `src/jobs/gold_to_serving.py` |
| Khi ghi lỗi, stream in dòng `ERROR … (N batch(es) in a row …)`; ghi lại được thì in thông báo đã khôi phục. Dòng log của mỗi batch được flush ngay | `src/jobs/sensor_stream.py` |
| Thêm check `serving` cho evaluation: số dòng còn thiếu theo từng thiết bị | `src/jobs/evaluate_pipeline.py` |
| Thêm biến `SERVING_*` cho `spark-master`, để `$EVAL serving` chạy được | `infrastructure/docker/docker-compose.yml` |
| Test: stage riêng, cutoff, gaps, cửa sổ 7 ngày, so sánh khi có dòng bị prune, bộ đếm lỗi của stream | `tests/test_serving.py`, `tests/test_serving_spark.py` (mới) |
| Tài liệu | `README.md`, `docs/data-model.md`, `docs/evaluation.md` |

So với đề xuất ban đầu, bảng `serving.pipeline_health` **chưa làm**. Thay vào đó:

- Task `serving_export` fail khi `sensor_recent` thiếu số đo, nên lỗi hiện trên Airflow.
- Lệnh `evaluate_pipeline.py serving` cho biết thiết bị nào thiếu.

Muốn web hiển thị được tình trạng pipeline thì làm `pipeline_health` cùng với TD-03.

**Kiểm chứng trên stack sandbox:**

1. Xóa trắng `sensor_recent` (0 dòng), chạy `gold_to_serving.py` → bù lại đủ 1.260/1.260 dòng.
2. Xóa 180 dòng của một thiết bị → `evaluate_pipeline.py serving` báo
   `SN_BINHTHUAN_01_P01_02 missing 180`, `ok: false`.
3. Chạy lại export → còn thiếu 0 dòng, `ok: true`. Upsert bỏ qua các dòng đã có, nên không
   sinh dòng trùng.
4. Restart stream với code mới, gửi số đo live → `batch 45: 70 reading(s) … serving updated`;
   `sensor_recent` tăng lên 1.330 dòng.
5. `pytest`: 123 passed (máy không có Spark); 19 test serving passed trong image Spark.

**Trên máy của nhóm:**

- Pull code về, rồi chạy `docker compose … up -d` để `spark-master` nhận biến mới và
  `spark-streaming` chạy code mới.
- Trigger DAG `sesame_ingest_daily` (hoặc `sesame_poc_bootstrap`). Task `serving_export` sẽ tự
  bù `sensor_recent`, không cần chạy lệnh pyspark tay nữa.
