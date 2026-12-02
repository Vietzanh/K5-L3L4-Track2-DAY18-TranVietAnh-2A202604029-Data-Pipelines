# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox, Crash/Replay)

## 1. Thông tin

- Họ và tên: Trần Việt Anh
- MSSV: 2A202604029
- Lớp: AI20K — K5 · L3/L4 · Track2 · Day18
- Repo bài nộp: https://github.com/Vietzanh/K5-L3L4-Track2-DAY18-TranVietAnh-2A202604029-Data-Pipelines
- Commit được nộp: `89948cc` (code + log M1–M5); commit báo cáo nằm ngay sau trên nhánh `main`
- Môi trường: Windows 11, Python 3.13.5, pytest 8.4.2 (cài từ `lab/config/requirements.txt`)

## 2. Tóm tắt cách làm

Luồng dữ liệu mô phỏng: **Postgres (SQLite + WAL giả lập) → replication slot → Debezium envelope / Outbox Event Router → Kafka (broker cục bộ 6 partition) → consumer at-least-once → sink phân tích (merge hoặc append)**, có thêm Schema Registry cục bộ kiểm BACKWARD.

Đã hoàn thành cả 5 checkpoint core trong `lab/src/template.py`:

| CP | Hàm | Kết quả |
|---|---|---|
| M1 | `run_delete_visibility_drill` | 2/2 test đạt |
| M2 | `write_order_and_outbox_atomic`, `route_outbox_event` | 3/3 test đạt |
| M3 | `consume_batch_with_sink`, `run_crash_and_replay_proof` | 2/2 test đạt + 3 test biên M3 đạt |
| M4 | `run_slot_hygiene_drill` | 1/1 test đạt |
| M5 | `check_schema_evolution_backward` | 2/2 test đạt |

Giới hạn mô phỏng: WAL là bảng `wal_log` trong SQLite, "byte" lag là kích thước JSON + 128 byte overhead chứ không phải byte WAL thật; Kafka chỉ là list trong bộ nhớ, phân partition bằng MD5 key; không có rebalancing, không có exactly-once transaction của Kafka; registry chỉ kiểm tập quy tắc BACKWARD đã giản lược (field mới required không default, đổi type).

## 3. Kết quả và bằng chứng

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed`), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`18 passed`)
- `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`.

- Batch (`extract_nightly_batch`) trả về 9 vận đơn, **không có `LX-DEL-001`** (`batch_saw_delete=False`), và `LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED` (`batch_saw_intermediate_failed=False`).
- CDC (`read_cdc_events` từ slot `logix_m1_slot` tạo ở LSN 0 trước khi insert) cho: 1 sự kiện `op='d'` có `before.shipment_id = LX-DEL-001`, `after = None`; 1 tombstone (`value=None`); lịch sử `LX-HOP-001` = `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- Ý nghĩa: batch chỉ là "ảnh chụp" trạng thái hiện tại nên mất xóa cứng và các trạng thái trung gian; CDC đọc log nên giữ đủ lịch sử. Khi lọc sự kiện phải kiểm `isinstance(e["value"], dict)` trước, vì tombstone có `value=None`.

### M2 — Transactional Outbox

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`.

- Ghi thành công: `cod_shipments` và `outbox_events` mỗi bảng 1 dòng, `aggregateid = LX-OBX-01`.
- Tiêm lỗi (`fail_after_order=True`) sau khi insert order: `RuntimeError` được ném ra trong `with db.transaction()`, SQLite `ROLLBACK` → cả hai bảng đều rỗng, không còn order "mồ côi" thiếu event.
- Router: topic `logix.outbox.event.Shipment`, key = `aggregateid` (`LX-KEY-99`), 3 sự kiện rơi vào **cùng một partition** nên giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`; headers chứa `event_id`, `event_type`; payload JSON string được `json.loads` thành dict.

### M3 — Crash-and-Replay Proof

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` và test biên trong `pytest-edge.txt`.

Bốn lượt đối chứng (mỗi lượt broker và sink mới, cùng file `logix_cod_events.jsonl` 14 dòng, `crash_after_n=4`):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 (rút gọn) |
|---|---:|---:|---|
| 1. Merge không crash (golden) | 5 | 2.650.000 | `f5f29671…98fa56` |
| 2. Merge crash sau 4 msg + replay | 5 | 2.650.000 | `f5f29671…98fa56` (khớp golden) |
| 3. Append không crash (baseline) | 12 | 7.850.000 | `36500a95…b17a9` |
| 4. Append crash sau 4 msg + replay | 16 | 10.900.000 | `dee53df5…4b65b` |

Phân tích:

- **Merge**: crash xảy ra sau khi đã ghi 4 thông điệp vào sink nhưng trước `commit_offset`, nên lần chạy lại đọc lại từ offset 0. Upsert theo `shipment_id` có chặn LSN (không ghi đè bằng LSN cũ, không "hồi sinh" dòng đã xóa) nên ghi lại lần hai không đổi kết quả → `merge_matches_golden=True`. Bản ghi trùng `LX-2002 lsn=109` trong dữ liệu cũng bị hấp thụ.
- **Append**: phải tách 2 nguồn sai lệch:
  - Sai lệch **do bản chất append** (lượt 3 so với golden): 12 dòng thay vì 5, vì append lưu mọi lần create/update thành dòng riêng và không xóa được `LX-2003`. Phần này có cả khi không crash.
  - Sai lệch **do replay** (lượt 4 so với lượt 3): thêm đúng `replay_extra_rows = 16 − 12 = 4` dòng, tổng tăng 3.050.000 đồng — chính là 4 thông điệp đã ghi trước khi crash bị ghi lại lần hai.
- Test biên: crash sau 2 và sau 8 thông điệp cho cùng SHA-256 merge; batch chỉ có tombstone vẫn commit offset mà không ghi sink.

### M4 — Replication Slot Hygiene

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`.

- Dừng connector (slot `logix_cod_slot` inactive) rồi ghi 12 noise event × 4096 byte vào bảng ngoài publication → `lag_while_paused_bytes = 50.918` > ngưỡng 32.768 → `alert_triggered=True`.
- Phục hồi A: `resume_connector` + `emit_heartbeat` → `confirmed_flush_lsn` nhảy tới LSN heartbeat → `lag_after_heartbeat_bytes = 0`.
- Phục hồi B: `drop_replication_slot` + `reclaim_wal` → `retained_wal_after_drop_bytes = 0`.
- Ý nghĩa: slot không tiến thì Postgres phải giữ WAL, có thể làm đầy đĩa. Heartbeat dùng khi connector vẫn cần chạy nhưng bảng CDC ít ghi; drop slot chỉ khi bỏ hẳn luồng CDC đó (sẽ mất vị trí đọc, phải snapshot lại nếu bật lại).

### M5 — Schema Evolution BACKWARD

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`.

| Schema | compatible | registered_version | breaking_fields / lý do |
|---|---|---|---|
| v1 baseline | True | 1 | chưa có schema trước → đăng ký làm gốc |
| v2 thêm `cod_fee_vnd` (default 0) | True | 2 | — |
| v3 thêm `customs_clearance_code` required, không default | False | None | `customs_clearance_code`: dữ liệu cũ không có giá trị để điền |
| v4 đổi `cod_amount_vnd` int → string | False | None | `cod_amount_vnd`: đổi type |

Version chỉ tăng khi schema được chấp nhận (v3, v4 không được đăng ký).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần S1 (không chạy Docker/dbt); không có log stretch.

## 4. Quyết định kỹ thuật

**Ghi sink trước, commit offset sau, và không commit trong `finally`.** Trong `consume_batch_with_sink`, offset chỉ được commit sau khi vòng lặp chạy hết mà không lỗi. Đầu vào là các thông điệp chưa commit; đầu ra là số thông điệp đã xử lý và offset `max_offset + 1` cho từng partition đã chạm.

- Đánh đổi: cách này cho **at-least-once** — không mất dữ liệu nhưng có thể xử lý trùng. Nếu đảo thứ tự (commit trước, ghi sau) sẽ thành at-most-once: crash giữa chừng làm mất sự kiện vĩnh viễn. Vì đã chấp nhận trùng, sink phải idempotent (merge + chặn LSN); với append-only thì trùng lặp thành dòng thừa như M3 cho thấy.
- Commit theo batch (cuối vòng) đơn giản nhưng replay nhiều hơn so với commit từng thông điệp; trong production thường commit định kỳ và dựa vào idempotency của sink.
- Production vs. mô phỏng: Kafka thật commit offset theo consumer group trên broker, có rebalance và có thể dùng transaction/exactly-once; ở đây broker là dict trong bộ nhớ và crash là exception do mình ném ra.

## 5. Khó khăn và cách xử lý

- Tombstone `value=None` làm `msg.value["op"]` lỗi `TypeError`: xử lý bằng nhánh `if msg.value is not None` trước khi đọc payload, nhưng vẫn tính vào `processed` và vẫn commit offset (đã kiểm bằng `test_tombstone_only_batch_does_not_crash_consumer`).
- Mỗi lượt M3 phải dùng broker/sink/consumer group mới, nếu dùng chung broker thì offset của lượt trước làm lượt sau không đọc được gì. Viết hàm phụ `_fresh_broker()` và `_run(mode, crash)` để bốn lượt độc lập.
- `cdc_hop_statuses` lấy từ `after.status`, nên phải lọc sự kiện có `after` là dict (sự kiện delete có `after=None`).

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí (docs/RUBRIC.md) | Điểm tối đa | Tự đánh giá |
|---|---:|---|
| M1 Delete Visibility | 15 | Đạt — 2/2 test, số liệu ở mục 3 |
| M2 Transactional Outbox | 20 | Đạt — 3/3 test |
| M3 Crash-and-Replay | 35 | Đạt cả hai tiêu chí: merge khớp golden (5 dòng, 2.650.000, cùng SHA-256); append 12 → 16 khi replay 4 thông điệp |
| M4 Slot Hygiene | 15 | Đạt — lag 50.918 > 32.768, heartbeat → 0, drop+reclaim → 0 |
| M5 Schema BACKWARD | 15 | Đạt — v1, v2 chấp nhận; v3, v4 bị từ chối kèm tên trường |

Không có mục chưa đạt trong phần core. Phần S1 (tham khảo) không làm.

Sử dụng AI: dùng Claude Code (Anthropic) để đọc đề, gợi ý cài đặt 7 TODO, chạy test và soạn nháp báo cáo này. Tự kiểm chứng bằng: `check_frozen.py` (FROZEN OK), autograder 10/10, edge + frozen 18/18, và in ra số liệu thật của bốn lượt M3, M4, M5 để đối chiếu với bảng trên. Không sửa engine, raw-data, test hay log.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `lab/src/pipeline_engine.py`.
- Khái niệm tham khảo chung: Debezium documentation (Postgres connector, Outbox Event Router), Confluent Schema Registry (compatibility types). Không sao chép code từ nguồn ngoài.
