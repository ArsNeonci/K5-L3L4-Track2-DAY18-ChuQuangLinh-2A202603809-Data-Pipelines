# Báo cáo cá nhân — Lab 18

> Bản nháp kỹ thuật do Codex hỗ trợ tổng hợp từ code và kết quả chạy thật ngày 02/12/2026. Học viên cần tự chạy lại, kiểm tra thông tin, tự viết phần giải thích/trải nghiệm cá nhân và xác nhận trước khi dùng làm báo cáo nộp. Nội dung này không xác nhận học viên đã tự thực hiện hoặc tự giải thích được các bước.

## 1. Thông tin

- Họ và tên: Chu Quang Linh (suy ra từ tên repo; cần học viên xác nhận).
- MSSV: 2A202603809 (suy ra từ tên repo; cần học viên xác nhận).
- Khóa/level/track: K5 / L3L4 / Track2. Lớp cụ thể: học viên bổ sung.
- Repo bài nộp: https://github.com/ArsNeonci/K5-L3L4-Track2-DAY18-ChuQuangLinh-2A202603809-Data-Pipelines
- Commit code được kiểm chứng: `2e0f98397260f971282eb9a1cd106914769da098`; commit đóng gói báo cáo/log xem bằng `git log -1 --oneline` trên nhánh nộp.
- Môi trường đo thực tế: Windows 11 (10.0.26300), Python 3.12.6, pytest 8.4.2; colorama 0.4.6, iniconfig 2.3.1, packaging 26.4, pluggy 1.7.0, pygments 2.21.0. Dùng `.venv`, không đưa môi trường ảo lên Git.

## 2. Tóm tắt cách làm

Code hoàn thiện 7 TODO của M1–M5 trong [template.py](../../lab/src/template.py). M1 quan sát batch và CDC trên cùng nguồn; M2 ghi nghiệp vụ và outbox nguyên tử rồi định tuyến sự kiện; M3 đọc một bộ CDC riêng để so sánh merge và append dưới crash/replay; M4 mô phỏng giữ và giải phóng WAL; M5 kiểm các quy tắc BACKWARD được đề bài cấp.

Các drill chạy độc lập, không phải một connector production nối liên tục mọi milestone. SourceDatabase dùng SQLite trong RAM; broker, replication slot, WAL và registry đều là mô phỏng. Không có lần triển khai Postgres/Kafka/Debezium thật trong phần bằng chứng này.

Học viên tự trình bày lại luồng và lý do thiết kế sau khi kiểm tra code.

## 3. Kết quả và bằng chứng

Các bằng chứng dưới đây được tạo bằng chương trình, không điền từ số mẫu:

- [Code](../../lab/src/template.py).
- [Core: 10 passed](../../lab/results/pytest-core.txt).
- [Edge/FROZEN: 18 passed](../../lab/results/pytest-edge.txt).
- [Smoke](../../lab/results/smoke.txt) và [kiểm tra file khóa](../../lab/results/frozen.txt).
- [Số đo từng milestone, môi trường và SHA-256 đầy đủ](../../lab/results/milestone-evidence.json).
- [Script tái tạo số đo và kiểm tra bổ sung](../../lab/results/reproduce_evidence.py).

Lệnh chạy từ root trên PowerShell (các lệnh dùng đúng Python trong `.venv`):

```powershell
.venv\Scripts\python.exe lab/tools/check_frozen.py
.venv\Scripts\python.exe lab/src/template.py
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
.venv\Scripts\python.exe lab/results/reproduce_evidence.py
```

Các lượt đầu lưu log qua `2>&1 | Tee-Object -FilePath ...` và kiểm tra `$LASTEXITCODE`. Vì PowerShell lưu UTF-16 khiến Git coi log là binary, lượt cuối chạy lại đúng các lệnh bằng Python `subprocess.run`, gộp stderr vào stdout, đặt `PYTHONIOENCODING=utf-8` và ghi nguyên byte output vào file. Cả hai lượt kiểm thử cuối trả exit code 0; không sửa tay kết quả.

### M1 — Delete Visibility

- Commit triển khai M1/M2: `519eeba`.
- Batch còn 9 vận đơn, không có `LX-DEL-001`; không thấy `DELIVERY_FAILED` của `LX-HOP-001`.
- CDC có đúng một sự kiện delete (`lsn=14`, `before.shipment_id=LX-DEL-001`, `after=null`) và một tombstone (`value=null`).
- Lịch sử hop đo được: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- Hai test M1 đạt; xem `pytest-core.txt` và mục `m1` trong JSON bằng chứng.

Slot được tạo trước seed; tombstone được nhận diện trước khi đọc payload. Batch là ảnh trạng thái hiện tại nên không còn dòng đã xóa hoặc trạng thái trung gian đã bị thay thế. Đây là so sánh một lượt batch với lịch sử CDC, không khẳng định mọi chiến lược batch đều không thể phát hiện xóa bằng đối chiếu snapshot.

### M2 — Transactional Outbox

- Thành công: 1 shipment và 1 outbox event.
- Tiêm `RuntimeError("Simulated mid-tx failure")` giữa hai lần ghi: cả hai bảng đều có 0 dòng.
- Sự kiện đo được đi tới `logix.outbox.event.Shipment`, key `LX-EVIDENCE-1`, partition 3; headers gồm `event_id=evt-evidence-1`, `event_type=ShipmentCreated`. Payload JSON được parse về dictionary.
- Ba test M2 đạt, bao gồm ba trạng thái của cùng key được đưa vào cùng partition theo đúng thứ tự. Bằng chứng bổ sung kiểm tra cả headers.

Transaction bao cả hai lần ghi nên exception kích hoạt rollback và tránh shipment không có sự kiện tương ứng. Key là chuỗi aggregateid; thứ tự bảo đảm theo partition của cùng key, không phải thứ tự toàn topic. Outbox nguyên tử ở nguồn không tự loại bỏ duplicate ở consumer.

### M3 — Crash-and-Replay Proof

- Commit M3: `f0d149a`. Hai test M3 và các test biên liên quan đều đạt.
- Mỗi lượt có broker và sink mới; riêng replay giữ broker và sink đã ghi một phần của chính lượt đó. Bộ dữ liệu gồm delete, tombstone và duplicate retry.

| Lượt | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | A |
| Merge crash sau 4 thông điệp rồi replay | 5 | 2.650.000 | A |
| Append không crash | 12 | 7.850.000 | B |
| Append crash sau 4 thông điệp rồi replay | 16 | 10.900.000 | C |

SHA-256 đo từ snapshot chuẩn hóa của engine:

```text
A = f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56
B = 36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9
C = dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b
```

`merge_matches_golden=True`, `append_corrupted=True`, `replay_extra_rows=4`. Append vốn nhiều hơn golden 7 dòng và 5.200.000 đồng ngay cả khi không crash, do lưu lịch sử cập nhật/duplicate và không áp dụng xóa. Phần tăng riêng do replay là `16 - 12 = 4` dòng và `10.900.000 - 7.850.000 = 3.050.000` đồng. Không quy toàn bộ chênh lệch append so với merge cho replay.

Consumer ghi sink trước offset. Nếu crash, chưa commit partition nào; lượt tiếp theo đọc lại thông điệp. Merge dùng khóa shipment và LSN guard của engine để chống ghi cũ và tránh sống lại dòng đã xóa; append chèn thêm dòng. Offset chỉ được commit sau batch thành công, bằng offset cao nhất cộng một của từng partition. Tombstone không ghi sink nhưng vẫn tăng processed và được commit offset.

Script bằng chứng đã thử cả 14 vị trí crash, tất cả merge khớp golden. Crash sau 8 thông điệp chỉ tạo thêm 7 dòng append vì có một delete không chèn dòng; số thông điệp replay không luôn bằng số dòng tăng. Test biên còn kiểm tra batch chỉ có tombstone, stale LSN và delete watermark.

### M4 — Replication Slot Hygiene

- Commit M4/M5: `2e0f983`.
- Dừng connector, tạo 12 noise writes: lag `50.918` byte, vượt ngưỡng `32.768`, `alert_triggered=True`.
- Resume rồi heartbeat: lag `0` byte.
- Drop slot rồi reclaim: retained WAL `0` byte.
- Test M4 đạt; số đo đầy đủ trong mục `m4` của JSON.

Noise không thuộc publication nhưng vẫn sinh WAL cần giữ khi slot chưa tiến. Heartbeat trong mô phỏng giúp tiến vị trí xác nhận; lag về 0 không tự có nghĩa WAL vật lý đã được dọn. Drop slot và reclaim là hai bước riêng; không drop slot tùy tiện khi vẫn cần tiếp tục CDC.

### M5 — Schema Evolution BACKWARD

| Schema ứng viên | Kết quả | Version đăng ký | Giải thích |
|---|---|---:|---|
| v1 baseline | Chấp nhận | 1 | Chưa có schema trước |
| v2 additive | Chấp nhận | 2 | Thêm cod_fee_vnd có default=0 |
| v3 required | Từ chối | null | customs_clearance_code bắt buộc nhưng không có default |
| v4 type change | Từ chối | null | cod_amount_vnd đổi từ int sang string |

Sau cả bốn lần thử, registry vẫn chỉ có 2 version. Hai test M5 đạt. Kiểm tra bổ sung cho default `0`, `False`, `None` đều được chấp nhận khi có khóa default; so sánh sự tồn tại của khóa, không kiểm tra truthiness.

BACKWARD ở đây xét schema mới đọc dữ liệu viết theo schema cũ, so với schema mới nhất đã được chấp nhận. Đây là tập quy tắc giản lược của lab, không phải bộ kiểm Avro đầy đủ hoặc BACKWARD_TRANSITIVE.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua stretch để ưu tiên core và bằng chứng; phần này không cộng điểm. Không có log hay tuyên bố vận hành cụm thật.

## 4. Quyết định kỹ thuật

Quyết định trong code: chỉ commit offset khi toàn batch đã ghi sink thành công. Đầu vào là các thông điệp chưa commit từ nhiều partition; đầu ra là sink đã cập nhật và next offset theo partition. Đánh đổi: crash cuối batch có thể replay nhiều thông điệp, nên sink phải chịu được lặp. Merge của engine đáp ứng nhờ khóa chính và LSN guard; append cố ý không đáp ứng để làm đối chứng.

Đây là at-least-once kết hợp sink idempotent trong mô phỏng, không phải chứng minh Kafka exactly-once production. Học viên cần tự giải thích quyết định và đánh đổi bằng lời của mình.

## 5. Khó khăn và cách xử lý

Các sự cố môi trường được quan sát trong phiên hỗ trợ:

- `python -m venv .venv` gặp PermissionError khi ensurepip ghi file tạm trong sandbox Windows. Tạo venv/cài dependency bằng quyền thực thi phù hợp đã thành công; không sửa requirements.
- Lần test M1/M2 đầu đạt 5 test nhưng có cảnh báo không tạo được pytest cache trong sandbox. Lượt kiểm thử cuối chạy với quyền cho phép tạo cache/thư mục tạm, không còn cảnh báo; log cuối ghi 10 core và 18 edge/FROZEN đạt.
- Git ban đầu không tạo được `.git/index.lock` trong sandbox; các commit milestone được tạo với quyền phù hợp, chỉ stage file thuộc bài làm.

Chưa ghi nhận test chức năng thất bại sau các lần triển khai milestone trong phiên này. Phần khó khăn do học viên trực tiếp gặp và cách tự xử lý: học viên bổ sung, không coi các ghi chú môi trường trên là trải nghiệm cá nhân đã xác nhận.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu kỹ thuật: M1–M5 có kết quả đúng các mốc rubric; core 10/10, edge/FROZEN 18/18, file khóa khớp 17/17. Đây là kết quả tự kiểm, không phải điểm chính thức hoặc xác nhận đã qua vấn đáp TA.

AI đã dùng: OpenAI Codex để đọc đề, lập kế hoạch, hỗ trợ triển khai cả 7 TODO, chạy test, tạo bằng chứng và tổng hợp bản nháp kỹ thuật này. Không tuyên bố code/báo cáo là phần học viên tự viết khi chưa có xác nhận. Code, log và giải thích cần được học viên kiểm tra và điều chỉnh theo quy định lớp; phạm vi AI được chấp nhận do coach/TA quyết định.

Các bước cần học viên tự hoàn tất:

- [ ] Xác nhận thông tin họ tên, MSSV, lớp.
- [ ] Tự chạy lại lệnh và đối chiếu số đo với code.
- [ ] Tự viết phần trình bày, quyết định kỹ thuật, khó khăn và tự đánh giá bằng hiểu biết của mình theo mẫu báo cáo gốc.
- [ ] Giải thích được tombstone, rollback, partition key, offset, LSN guard, bốn đối chứng và schema BACKWARD.
- [ ] Xác nhận commit nộp và tự nộp link repo trên LMS trước deadline.

## 7. Tài liệu tham khảo

- [Rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [hướng dẫn](../../docs/student_guide.md), [checkpoint](../../docs/CHECKPOINTS.md), [bài tập](../../docs/exercises.md), [nộp bài](../../docs/SUBMISSION.md).
- Engine, dữ liệu và test được cấp trong repo, chỉ đọc để xác định contract và tự kiểm.
- Không dùng tài liệu web bên ngoài hoặc lời giải supporter. Công cụ AI và phạm vi hỗ trợ đã khai ở mục 6.
