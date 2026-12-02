# Giải thích Lab 18 — Data Pipelines cho người mới bắt đầu

File này giải thích bằng ngôn ngữ đời thường: bài lab muốn dạy gì, gồm những phần nào, chúng ta đã làm gì, và **vì sao** phải làm như vậy. Đọc từ trên xuống, mỗi phần dựa trên phần trước.

---

## 0. Bối cảnh: câu chuyện của công ty LogiX-VN

Hãy tưởng tượng LogiX-VN là một công ty giao hàng thu tiền hộ (COD — *Cash On Delivery*: shipper giao hàng và thu tiền mặt của người nhận).

Công ty có hai "thế giới" dữ liệu:

1. **Cơ sở dữ liệu vận hành (OLTP)** — giống cuốn sổ ghi chép trực tiếp. Mỗi khi tạo đơn, đổi trạng thái (đang giao, giao thất bại, đã thu tiền…) hay xóa đơn, hệ thống ghi ngay vào đây. Trong thực tế thường là **PostgreSQL**.
2. **Kho dữ liệu phân tích (warehouse / sink)** — nơi phòng kế toán, phòng phân tích dùng để tính "hôm nay thu được bao nhiêu tiền COD", "kho nào giao thất bại nhiều"…

**Data pipeline** (đường ống dữ liệu) là hệ thống chuyển dữ liệu từ thế giới 1 sang thế giới 2. Câu hỏi lớn của bài lab:

> Làm sao chuyển dữ liệu **đầy đủ, đúng thứ tự, không mất, không nhân đôi**, kể cả khi hệ thống bị sập giữa chừng?

Nếu pipeline sai, kế toán sẽ thấy số tiền COD sai — đây là tiền thật, nên sai một đồng cũng là vấn đề.

---

## 1. Mục đích của bài lab

Bài lab giúp bạn **tự tay chứng minh bằng số liệu** 5 ý quan trọng khi xây pipeline:

1. Chụp dữ liệu định kỳ (batch) bỏ sót thông tin; đọc nhật ký thay đổi (CDC) thì không.
2. Ghi dữ liệu và ghi "thông báo sự kiện" phải nằm chung một giao dịch (Outbox), nếu không sẽ lệch nhau.
3. Khi consumer bị sập và chạy lại, dữ liệu có thể bị xử lý **hai lần** → nơi nhận phải chịu được việc đó (idempotent). **Đây là phần quan trọng nhất (35/100 điểm).**
4. Nếu bỏ quên "replication slot", ổ đĩa của database có thể bị đầy.
5. Khi thay đổi cấu trúc dữ liệu (schema), phải kiểm tra để không làm hỏng hệ thống đang chạy.

Mọi thứ chạy **trên laptop**, không cần Docker hay cloud: file `lab/src/pipeline_engine.py` (do đề cho, không được sửa) đã mô phỏng sẵn Postgres, Kafka, Schema Registry bằng SQLite và Python. Việc của chúng ta là viết 7 hàm trong `lab/src/template.py`.

---

## 2. Từ điển nhỏ — đọc trước khi đi tiếp

| Thuật ngữ | Giải thích dễ hiểu |
|---|---|
| **WAL** (Write-Ahead Log) | "Nhật ký" của database. Trước khi thay đổi dữ liệu, Postgres ghi một dòng vào nhật ký: "lúc X, đơn A đổi từ trạng thái B sang C". Mỗi dòng có một số thứ tự tăng dần gọi là **LSN**. |
| **CDC** (Change Data Capture) | Kỹ thuật đọc nhật ký WAL để biết **mọi thay đổi**, thay vì chỉ nhìn trạng thái hiện tại. Công cụ phổ biến: **Debezium**. |
| **Batch / nightly batch** | Cách cũ: mỗi đêm chạy `SELECT * FROM bảng` để chụp lại toàn bộ bảng. |
| **Replication slot** | "Cái bookmark" mà database giữ cho người đọc CDC: "người này đã đọc tới LSN số mấy". Database sẽ **không xóa** nhật ký phía sau bookmark. |
| **Kafka** | Hệ thống "băng chuyền tin nhắn". Bên gửi (producer) đặt tin nhắn lên, bên nhận (consumer) lấy xuống xử lý. |
| **Topic / Partition** | Topic là tên một băng chuyền. Mỗi topic chia thành nhiều làn (partition). **Thứ tự chỉ được đảm bảo trong cùng một làn.** |
| **Key** | Nhãn của tin nhắn. Tin nhắn cùng key luôn vào cùng một partition → giữ đúng thứ tự cho cùng một đơn hàng. |
| **Offset** | Số thứ tự của tin nhắn trong một partition. Consumer **commit offset** = báo "tôi đã xử lý xong tới đây". |
| **Tombstone** | Tin nhắn có key nhưng `value = None` — "bia mộ" báo rằng bản ghi đã bị xóa. |
| **Sink** | Nơi nhận dữ liệu cuối cùng (bảng trong warehouse). |
| **Merge / Upsert** | Ghi kiểu "có rồi thì cập nhật, chưa có thì thêm". |
| **Append** | Ghi kiểu "lúc nào cũng thêm dòng mới". |
| **Idempotent** | Làm một việc 1 lần hay 10 lần thì kết quả vẫn như nhau. |
| **SHA-256** | "Dấu vân tay" của dữ liệu: hai bảng giống hệt nhau thì có cùng mã; khác dù 1 ký tự là mã khác hoàn toàn. |
| **Schema** | Bản mô tả cấu trúc dữ liệu: có những trường nào, kiểu gì (số, chữ…), bắt buộc hay không. |

---

## 3. Bài lab gồm những phần nào

| Phần | Nội dung | Điểm |
|---|---|---:|
| CP0 | Cài môi trường, chạy thử | — |
| M1 | Delete Visibility — batch vs. CDC | 15 |
| M2 | Transactional Outbox — ghi nguyên tử + định tuyến Kafka | 20 |
| M3 | Crash-and-Replay — sập rồi chạy lại, dữ liệu có đúng không | 35 |
| M4 | Replication Slot Hygiene — dọn dẹp WAL | 15 |
| M5 | Schema Evolution BACKWARD — kiểm tra thay đổi schema | 15 |
| Nộp bài | Lưu log test, viết báo cáo, commit, push | — |
| S1 (tùy chọn) | Đọc cấu hình Docker/dbt thật | 0 |

---

## 4. Chúng ta đã làm gì — từng phần một

### CP0 — Chuẩn bị

**Đã làm:** cài thư viện (`pip install -r lab/config/requirements.txt`), chạy `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17`.

**Mục đích:** "FROZEN" là cơ chế chống gian lận: các file của đề (engine, dữ liệu, test) được khóa bằng mã SHA-256. Nếu sửa chúng để test "xanh" thì bị 0 điểm. Chúng ta chỉ sửa `template.py`, báo cáo và log.

---

### M1 — Batch bỏ sót gì mà CDC thì không?

**Thí nghiệm đã làm** (hàm `run_delete_visibility_drill`):

1. Tạo database giả, **đặt bookmark (replication slot) trước** rồi mới thêm 10 đơn hàng.
2. Đơn `LX-HOP-001` đổi trạng thái 3 lần: `IN_TRANSIT` → `DELIVERY_FAILED` (giao thất bại) → `COD_COLLECTED` (đã thu tiền).
3. Xóa hẳn đơn `LX-DEL-001`.
4. Đọc dữ liệu bằng 2 cách và so sánh.

**Kết quả:**

| | Batch (chụp ảnh) | CDC (đọc nhật ký) |
|---|---|---|
| Thấy đơn bị xóa `LX-DEL-001`? | Không — dòng đã biến mất | Có — sự kiện `op='d'` + 1 tombstone |
| Thấy trạng thái `DELIVERY_FAILED`? | Không — chỉ thấy trạng thái cuối | Có — `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` |

**Mục đích / bài học:** Batch giống chụp ảnh lúc nửa đêm — bạn chỉ thấy cảnh cuối cùng. CDC giống quay phim — thấy từng khoảnh khắc. Với nghiệp vụ COD, biết đơn từng "giao thất bại" là quan trọng (để tính phí, đánh giá shipper), và kho dữ liệu phải biết đơn đã bị xóa để không tính tiền của nó nữa.

**Điểm cần cẩn thận:** tombstone có `value = None`, nên phải kiểm tra trước khi đọc `value["op"]`, không thì chương trình lỗi.

---

### M2 — Transactional Outbox: tránh "nói một đằng làm một nẻo"

**Vấn đề "dual write" (ghi hai nơi):** Khi tạo đơn, ứng dụng muốn (a) lưu đơn vào database và (b) gửi thông báo "đơn mới được tạo" lên Kafka. Nếu (a) thành công nhưng chương trình sập trước (b) → database có đơn nhưng hệ thống khác không hề biết. Hai nơi bị lệch nhau.

**Giải pháp Outbox:** thay vì gửi thẳng lên Kafka, ta ghi thông báo vào một bảng phụ tên `outbox_events` **trong cùng một transaction** với việc lưu đơn. Transaction là "tất cả hoặc không gì cả": hoặc cả hai được lưu, hoặc cả hai bị hủy. Sau đó Debezium đọc bảng outbox qua CDC và đẩy lên Kafka.

**Đã làm:**

- `write_order_and_outbox_atomic`: mở `with db.transaction():`, ghi đơn, (nếu được yêu cầu thì cố tình ném lỗi ngay giữa chừng), rồi ghi outbox.
  - Kết quả bình thường: cả 2 bảng có 1 dòng.
  - Kết quả khi cố tình gây lỗi: **cả 2 bảng đều rỗng** — database tự hoàn tác (rollback) cả việc ghi đơn. Không còn tình trạng lệch.
- `route_outbox_event`: mô phỏng bộ định tuyến của Debezium (Outbox Event Router):
  - Tên topic: `logix.outbox.event.Shipment`.
  - **Key = mã đơn hàng** → mọi sự kiện của cùng một đơn vào cùng một partition → giữ đúng thứ tự (không thể "đã thu tiền" đến trước "đã tạo").
  - Kèm header `event_id`, `event_type` để bên nhận biết đây là sự kiện gì.

---

### M3 — Sập giữa chừng rồi chạy lại (phần chấm điểm chính)

**Bối cảnh:** consumer lấy tin nhắn từ Kafka, ghi vào kho, rồi commit offset ("tôi xong tới đây rồi"). Nếu sập **sau khi ghi kho nhưng trước khi commit**, lần chạy lại Kafka sẽ giao lại những tin nhắn đó → **xử lý 2 lần**. Đây gọi là **at-least-once** (ít nhất một lần): không bao giờ mất, nhưng có thể trùng.

Vì sao không commit trước rồi ghi sau? Vì nếu sập sau khi commit mà chưa ghi → tin nhắn **mất vĩnh viễn**. Với tiền COD, mất còn tệ hơn trùng. Vậy nên ta chọn at-least-once và bắt buộc nơi nhận phải chịu được trùng lặp.

**Đã làm:**

- `consume_batch_with_sink`: vòng lặp đọc tin nhắn → bỏ qua tombstone → ghi vào sink (merge thì upsert/xóa, append thì chỉ thêm dòng) → nếu được yêu cầu thì "giả vờ sập" sau N tin nhắn **trước khi commit** → nếu không sập thì commit offset cuối cùng.
- `run_crash_and_replay_proof`: chạy **4 lượt thí nghiệm có đối chứng** trên cùng file 14 sự kiện:

| Lượt | Cách ghi | Có sập? | Số dòng | Tổng COD | Vân tay SHA-256 |
|---|---|---|---:|---:|---|
| 1 (chuẩn — "golden") | Merge | Không | 5 | 2.650.000đ | `f5f29671…` |
| 2 | Merge | Sập sau 4 tin, chạy lại | 5 | 2.650.000đ | `f5f29671…` ✅ giống hệt |
| 3 (đối chứng) | Append | Không | 12 | 7.850.000đ | `36500a95…` |
| 4 | Append | Sập sau 4 tin, chạy lại | 16 | 10.900.000đ | `dee53df5…` ❌ |

**Đọc kết quả thế nào:**

- **Merge** (lượt 1 vs 2): giống hệt đến từng byte (cùng SHA-256). Vì upsert theo mã đơn: ghi lại lần 2 chỉ "cập nhật thành chính nó". Thêm nữa sink có "chốt LSN": không cho bản cũ đè bản mới, không cho đơn đã xóa "sống lại". → **Merge là idempotent, an toàn khi replay.**
- **Append** có **hai nguồn sai** và bài lab muốn bạn tách bạch chúng — đó là lý do có lượt 3:
  - Lượt 3 vs lượt 1: 12 dòng thay vì 5, ngay cả khi **không sập**. Lý do: append ghi mỗi lần cập nhật thành một dòng mới, và không xóa được đơn `LX-2003`. Đây là sai do **kiểu ghi**, không phải do sập.
  - Lượt 4 vs lượt 3: thêm đúng **4 dòng** (`replay_extra_rows = 4`) — chính là 4 tin nhắn đã ghi trước khi sập rồi bị ghi lại. Đây là sai do **replay**.

**Bài học:** trong hệ thống thật, sập là chuyện chắc chắn sẽ xảy ra. Thiết kế đúng là **at-least-once + sink idempotent (merge theo khóa)**. Dùng mã SHA-256 để chứng minh "giống hệt" chứ không chỉ so số dòng.

---

### M4 — Replication slot: cái bookmark có thể làm đầy ổ đĩa

**Vấn đề:** replication slot bảo database "đừng xóa nhật ký sau vị trí này, tôi chưa đọc". Nếu connector (người đọc) bị tắt mà quên xóa slot, database vẫn tiếp tục ghi nhật ký, và **không được phép xóa** → nhật ký phình to mãi → đầy ổ đĩa → database chết. Đây là sự cố có thật và rất phổ biến khi vận hành CDC.

**Đã làm** (`run_slot_hygiene_drill`):

1. Tạo slot, rồi tạm dừng connector.
2. Ghi 12 sự kiện "rác" (bảng không thuộc diện CDC) → độ trễ (lag) = **50.918 byte**, vượt ngưỡng cảnh báo 32.768 → **bật cảnh báo**.
3. Cách phục hồi A — **Heartbeat**: bật lại connector và ghi một "nhịp tim" vào bảng heartbeat (bảng thuộc diện CDC). Bookmark nhảy tới vị trí mới → lag = **0**. Dùng khi connector vẫn cần chạy nhưng bảng chính ít thay đổi.
4. Cách phục hồi B — **Drop slot**: xóa hẳn bookmark rồi dọn nhật ký → dung lượng giữ lại = **0**. Chỉ dùng khi bỏ hẳn luồng CDC đó (vì mất vị trí đọc).

**Bài học:** phải giám sát lag của slot và có kịch bản xử lý; không bao giờ tắt connector rồi bỏ mặc slot.

---

### M5 — Schema Evolution: thay đổi cấu trúc mà không làm hỏng hệ thống

**Vấn đề:** dữ liệu cũ đã nằm trong Kafka với cấu trúc cũ. Nếu đổi cấu trúc, chương trình đọc mới phải vẫn đọc được dữ liệu cũ. Quy tắc này gọi là **BACKWARD compatibility** (tương thích ngược).

**Hai quy tắc (đã giản lược) mà ta kiểm:**

- Thêm trường mới **có giá trị mặc định** → OK (dữ liệu cũ thiếu trường đó thì dùng mặc định).
- Thêm trường mới **bắt buộc mà không có mặc định** → Hỏng (dữ liệu cũ không có giá trị nào để điền).
- **Đổi kiểu** của trường cũ (ví dụ số → chữ) → Hỏng.

**Đã làm** (`check_schema_evolution_backward`): so từng trường của schema mới với schema mới nhất đã đăng ký; chỉ đăng ký nếu không có vi phạm.

| Phiên bản | Thay đổi | Kết quả |
|---|---|---|
| v1 | Bản đầu tiên | Chấp nhận → version 1 |
| v2 | Thêm `cod_fee_vnd` có mặc định 0 | Chấp nhận → version 2 |
| v3 | Thêm `customs_clearance_code` bắt buộc, không mặc định | **Từ chối**, chỉ rõ trường gây lỗi |
| v4 | Đổi `cod_amount_vnd` từ số sang chữ | **Từ chối**, chỉ rõ trường gây lỗi |

**Bài học:** Schema Registry đóng vai "người gác cổng" — chặn thay đổi nguy hiểm trước khi nó làm sập consumer đang chạy.

---

## 5. Nộp bài — đã làm gì

| Việc | Mục đích |
|---|---|
| Chạy `check_frozen.py` → FROZEN OK | Chứng minh không sửa file bị khóa |
| Chạy autograder → `10 passed`, lưu vào `lab/results/pytest-core.txt` | Bằng chứng M1–M5 đúng |
| Chạy test biên + FROZEN → `18 passed`, lưu vào `lab/results/pytest-edge.txt` | Bằng chứng xử lý được trường hợp đặc biệt (tombstone, sập nhiều lần, LSN cũ…) |
| Đổi tên báo cáo thành `report/individual/2A202604029_TranVietAnh.md` và điền nội dung | Theo quy định nộp bài |
| Commit + push lên GitHub | Nộp link repo lên LMS |

---

## 6. Tóm tắt một câu cho mỗi phần (để ôn vấn đáp)

- **M1:** Batch chỉ thấy trạng thái cuối nên bỏ sót xóa và trạng thái trung gian; CDC đọc WAL nên thấy hết.
- **M2:** Ghi đơn + ghi outbox trong cùng transaction để không bao giờ lệch; key = mã đơn để giữ thứ tự trong Kafka.
- **M3:** Ghi sink trước, commit offset sau (at-least-once) → có thể trùng → sink merge idempotent cho kết quả giống hệt golden, sink append bị thừa 4 dòng do replay (ngoài 7 dòng thừa vốn có của append).
- **M4:** Slot không tiến thì WAL phình to; heartbeat đẩy slot tiến lên, drop slot giải phóng WAL khi không cần CDC nữa.
- **M5:** BACKWARD cho phép thêm trường có mặc định, cấm thêm trường bắt buộc không mặc định và cấm đổi kiểu.

## 7. Giới hạn cần nhớ

Đây là **mô phỏng**: Postgres là SQLite, Kafka là danh sách trong bộ nhớ, "byte WAL" là con số ước lượng. Khái niệm thì đúng như hệ thống thật, nhưng chưa phải vận hành Postgres/Kafka/Debezium thật (phần đó nằm trong thư mục `docs/references/docker/` để tham khảo).
