# Báo cáo cá nhân — Lab 18 · Trần Việt Tiến

## 1. Thông tin

- Họ và tên: Trần Việt Tiến
- MSSV: 2A202603394
- Lớp: K5 · L3/L4 · Track 2 · Day18
- Repo bài nộp: [K5-L3L4-Track2-DAY18-TranVietTien-2A202603394-Data-Pipelines](https://github.com/chuvoicon-cpu/K5-L3L4-Track2-DAY18-TranVietTien-2A202603394-Data-Pipelines)
- Commit được nộp: `5f21755` (commit code + log + báo cáo)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.14.4 trên Linux; pytest 8.4.2 trong `.venv`; core chỉ dùng thư viện chuẩn.

## 2. Tóm tắt cách làm

Bài làm hoàn thiện 7 TODO trong `lab/src/template.py`, không sửa `pipeline_engine.py`, dữ liệu, test hay manifest FROZEN. Luồng chính là: nguồn OLTP ghi WAL → CDC đọc lại lịch sử thay đổi → transactional outbox phát sự kiện → sink tiêu thụ theo at-least-once → kiểm chứng bằng count, tổng COD và SHA-256.

- **M1 — Delete Visibility:** tạo replication slot trước khi ghi, nạp 10 vận đơn seed, đẩy `LX-HOP-001` qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, rồi hard-delete `LX-DEL-001`. Batch chỉ đọc trạng thái hiện tại nên không thấy dòng đã xóa và trạng thái trung gian; CDC đọc WAL nên thấy đủ lịch sử, sự kiện `op="d"` và tombstone `value=None`.
- **M2 — Transactional Outbox:** ghi `cod_shipments` và `outbox_events` trong cùng một `with db.transaction():`. Khi tiêm lỗi giữa hai lần ghi, cả hai bảng đều rollback. Router mô phỏng Debezium Outbox Event Router: topic theo `aggregatetype`, key theo `aggregateid`, value là JSON đã parse và headers chứa `event_id`/`event_type`.
- **M3 — Crash-and-Replay Proof:** chạy bốn lượt đối chứng trên cùng file `logix_cod_events.jsonl`: merge không crash, merge crash rồi replay, append không crash, append crash rồi replay. Consumer ghi sink trước, chỉ commit offset sau khi xử lý xong cả batch; crash được ném trước commit nên lần replay đọc lại đúng các offset chưa commit.
- **M4 — Replication Slot Hygiene:** tạm dừng connector nhưng giữ slot, tạo 12 lượt ghi noise 4096 byte. Lag vượt ngưỡng cảnh báo; heartbeat đưa lag về 0; drop slot rồi reclaim đưa WAL lưu giữ về 0.
- **M5 — Schema Evolution BACKWARD:** v1 được đăng ký, v2 thêm cột có default được chấp nhận; v3 thêm cột bắt buộc không default và v4 đổi type bị từ chối, không tăng version.

Giới hạn mô phỏng: engine dùng SQLite in-memory thay cho PostgreSQL/WAL thật, broker tự viết thay cho Kafka, và registry cục bộ chỉ cài một tập quy tắc BACKWARD giản lược. Vì vậy kết quả chứng minh logic pipeline và tính idempotent của sink, không thay thế một lượt vận hành Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

Code: [`lab/src/template.py`](../../lab/src/template.py). Log chạy thật:

- [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `10 passed`
- [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `18 passed`

Kiểm tra FROZEN: `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

Lệnh kiểm tra:

```bash
python lab/tools/test_lab.py lab/tests/autograder -k m1 -v
```

Kết quả thực tế: `2 passed`. Batch trả về 9 mã vận đơn còn lại, không có `LX-DEL-001`; `batch_saw_delete=False` và `batch_saw_intermediate_failed=False`. CDC trả về đúng 1 sự kiện delete, 1 tombstone và chuỗi trạng thái của `LX-HOP-001` là `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`. Điều này cho thấy batch polling mù với hard-delete và trạng thái trung gian, còn log-based CDC giữ được đầy đủ lịch sử.

### M2 — Transactional Outbox

Lệnh kiểm tra:

```bash
python lab/tools/test_lab.py lab/tests/autograder -k m2 -v
```

Kết quả thực tế: `3 passed`. Lượt ghi thành công có đúng 1 dòng trong `cod_shipments` và 1 dòng trong `outbox_events`, với `aggregateid="LX-OBX-01"`. Lượt tiêm lỗi `fail_after_order=True` ném `RuntimeError` và để cả hai bảng rỗng, chứng minh không còn dual-write. Ba sự kiện liên tiếp của cùng `LX-KEY-99` vào cùng một topic `logix.outbox.event.Shipment`, cùng key và cùng partition, đúng thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`.

### M3 — Crash-and-Replay Proof

Lệnh kiểm tra:

```bash
python lab/tools/test_lab.py lab/tests/autograder -k m3 -v
```

Kết quả thực tế: `2 passed`. Bốn lượt đối chứng với `crash_after_n=4`:

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Golden — merge không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge — crash rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append — không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append — crash rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp 100% Golden Run (`merge_matches_golden=True`). Append bị nhân đôi dòng và lệch tổng tiền (`append_corrupted=True`); `replay_extra_rows = 16 - 12 = 4`. Như vậy sai số của append không quy hết cho replay: bản thân append đã tạo 12 dòng thay vì 5 do lưu cả các lần cập nhật, và replay 4 thông điệp đầu làm tăng thêm đúng 4 dòng.

### M4 — Replication Slot Hygiene

Lệnh kiểm tra:

```bash
python lab/tools/test_lab.py lab/tests/autograder -k m4 -v
```

Kết quả thực tế: `1 passed`. Khi connector bị pause và có 12 lượt ghi noise, `lag_while_paused_bytes = 50.918` (> ngưỡng 32.768), nên `alert_triggered=True`. Sau khi resume và phát heartbeat, `lag_after_heartbeat_bytes = 0`. Sau khi drop slot và reclaim WAL, `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

Lệnh kiểm tra:

```bash
python lab/tools/test_lab.py lab/tests/autograder -k m5 -v
```

Kết quả thực tế: `2 passed`. v1 được đăng ký ở version 1; v2 thêm `cod_fee_vnd` có `default` được chấp nhận ở version 2 với `breaking_fields=[]`. v3 bị từ chối vì `customs_clearance_code` là trường bắt buộc mới không có default; v4 bị từ chối vì `cod_amount_vnd` đổi từ `int` sang `string`. Cả v3 và v4 đều trả `registered_version=None` và nêu đúng tên trường trong `breaking_fields`/`reasons`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc cấu hình tham khảo trong `docs/references/docker`: Kafka KRaft không dùng ZooKeeper, Postgres 18 với `wal_level=logical` và `max_slot_wal_keep_size=2GB`, Debezium dùng `plugin.name: pgoutput`, `tombstones.on.delete`, `heartbeat.action.query`, `signal.data.collection` và SMT `EventRouter` cho outbox. Model dbt `fct_cod_settlement` dùng `on_schema_change='append_new_columns'` để thêm cột mới mà không phá bảng hiện có, và lọc `where op is not null` trước `row_number()` để loại bản ghi tombstone trước khi xếp hạng. Không chạy cụm Docker/dbt thật.

## 4. Quyết định kỹ thuật

Quyết định quan trọng nhất là **commit offset chỉ sau khi cả batch xử lý xong**, không đặt trong `finally`. Nếu commit trong `finally` khi crash, 4 thông điệp đầu sẽ bị đánh dấu đã xử lý dù sink mới ghi một phần, và lần replay sẽ bỏ qua chúng. Cách đã chọn là ghi sink trước, cập nhật `max_offset_by_partition`, ném `SimulatedCrashError` ngay sau thông điệp thứ `crash_after_n`, rồi chỉ commit `highest_offset + 1` khi vòng lặp kết thúc bình thường. Đánh đổi là consumer có thể xử lý lặp (at-least-once), nên sink merge phải idempotent theo `shipment_id` và có guard LSN; append thì chấp nhận nhân bản dòng.

Một quyết định khác là tách riêng lượt append không crash để làm baseline. Nếu chỉ so append có crash với merge golden, sẽ không phân biệt được dòng tăng do bản chất append hay do replay. Bốn lượt đối chứng giúp tách hai ảnh hưởng này.

## 5. Khó khăn và cách xử lý

- **Tombstone `value=None`:** lần đọc CDC đầu tiên có thể làm consumer crash nếu truy cập `msg.value["op"]` trực tiếp. Đã sửa bằng cách kiểm tra `msg.value is None` trước, chỉ tăng `processed` và bỏ qua sink.
- **Quên tạo slot trước khi ghi:** nếu tạo slot sau khi insert, CDC sẽ bỏ lỡ các sự kiện đầu vì `confirmed_flush_lsn` bắt đầu từ cuối WAL. Đã tạo slot với `start_lsn=0` trước mọi thao tác ghi.
- **Crash không được commit offset:** đã kiểm tra bằng cách chạy `run_crash_and_replay_proof(crash_after_n=2)` và `crash_after_n=8`; cả hai vẫn khớp SHA-256 golden, chứng minh replay không bỏ sót thông điệp.
- **Môi trường thiếu pytest:** tạo `.venv` và cài `lab/config/requirements.txt`; sau đó chạy lại toàn bộ test và lưu log thật.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu rubric: M1 đạt 15/15, M2 đạt 20/20, M3 đạt 35/35, M4 đạt 15/15, M5 đạt 15/15 — tổng 100/100 theo các tiêu chí hành vi mà test kiểm. Phần vấn đáp và giải thích tại lớp vẫn do học viên tự trình bày.

AI được dùng để hỗ trợ đọc repo, gợi ý cách triển khai các TODO và soạn nội dung báo cáo từ kết quả chạy thật. Học viên đã tự chạy `check_frozen.py`, smoke, autograder, edge tests và toàn bộ suite; các số liệu trong báo cáo được lấy trực tiếp từ lần chạy đó, không hard-code hay sửa log.

## 7. Tài liệu tham khảo

- README, RULES, RUBRIC, CHECKPOINTS, SUBMISSION và student guide trong repo.
- `lab/src/pipeline_engine.py` — hợp đồng của `SourceDatabase`, `LocalKafkaBroker`, `CodSinkTable`, `LocalSchemaRegistry`.
- `docs/references/docker/` — cấu hình tham khảo Kafka KRaft, Postgres 18, Debezium và dbt.
- Không dùng nguồn ngoài ngoài các tài liệu trên.
