# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Chu Quang Linh (suy ra từ tên repo; cần học viên xác nhận).
- MSSV: 2A202603809 (suy ra từ tên repo; cần học viên xác nhận).
- Khóa/level/track: K5 / L3L4 / Track2. Lớp cụ thể: H202.
- Repo bài nộp: https://github.com/ArsNeonci/K5-L3L4-Track2-DAY18-ChuQuangLinh-2A202603809-Data-Pipelines
- Commit code được kiểm chứng: `2e0f98397260f971282eb9a1cd106914769da098`; commit đóng gói báo cáo/log xem bằng `git log -1 --oneline` trên nhánh nộp.
- Môi trường đo thực tế: Windows 11 (10.0.26300), Python 3.12.6, pytest 8.4.2; colorama 0.4.6, iniconfig 2.3.1, packaging 26.4, pluggy 1.7.0, pygments 2.21.0. Dùng `.venv`, không đưa môi trường ảo lên Git.

## 2. Tóm tắt cách làm

Code hoàn thiện 7 TODO của M1–M5 trong [template.py](../../lab/src/template.py). M1 quan sát batch và CDC trên cùng nguồn; M2 ghi nghiệp vụ và outbox nguyên tử rồi định tuyến sự kiện; M3 đọc một bộ CDC riêng để so sánh merge và append dưới crash/replay; M4 mô phỏng giữ và giải phóng WAL; M5 kiểm các quy tắc BACKWARD được đề bài cấp.

Các drill chạy độc lập, không phải một connector production nối liên tục mọi milestone. SourceDatabase dùng SQLite trong RAM; broker, replication slot, WAL và registry đều là mô phỏng. Không có lần triển khai Postgres/Kafka/Debezium thật trong phần bằng chứng này.

Trọng tâm của bài là phân biệt dữ liệu nguồn đã thay đổi, sự kiện đã được chuyển đi và trạng thái cuối cùng tại sink. CDC cung cấp lịch sử thay đổi; transactional outbox gắn việc ghi dữ liệu nghiệp vụ với việc ghi sự kiện trong cùng transaction; consumer quyết định cách áp dụng sự kiện vào sink và khi nào xác nhận offset. Mỗi bước giải quyết một nguyên nhân sai lệch riêng, vì vậy chỉ làm đúng outbox vẫn chưa đủ để bảo đảm tổng COD tại sink đúng khi consumer nhận lại dữ liệu.

Với M3, kết quả đúng được đánh giá trên trạng thái cuối sau phục hồi. Bốn lượt đối chứng giúp trả lời hai câu hỏi riêng: merge có giữ nguyên kết quả khi replay không, và replay làm append tăng thêm bao nhiêu so với chính append không crash. Count và tổng COD cho thấy mức sai lệch dễ quan sát; SHA-256 của snapshot chuẩn hóa kiểm tra thêm nội dung các dòng, bao gồm trạng thái và last_lsn.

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

Quyết định ảnh hưởng trực tiếp đến tính đúng đắn là chỉ commit offset sau khi toàn batch đã được áp dụng vào sink. Đầu vào là các thông điệp chưa commit từ nhiều partition; đầu ra là sink đã cập nhật và next offset của từng partition. Nếu commit trước khi ghi sink, consumer có thể crash sau khi xác nhận nhưng trước khi lưu dữ liệu; lần đọc tiếp theo sẽ bỏ qua sự kiện chưa được áp dụng. Ghi sink trước commit tránh tình huống đó, nhưng chấp nhận khả năng nhận lại sự kiện nếu crash ở giữa hai bước.

Đánh đổi của commit cuối batch là crash càng muộn càng phải xử lý lại nhiều thông điệp. Vì thế, merge cần kết hợp khóa shipment_id với LSN guard. Khóa chính giữ một dòng hiện tại cho mỗi vận đơn, còn LSN guard ngăn sự kiện cũ ghi đè trạng thái mới. Với delete, engine lưu watermark riêng dù dòng đã bị xóa; một sự kiện upsert cũ hoặc cùng LSN không thể làm sống lại vận đơn đó. Append được giữ nguyên hành vi chèn thêm để thể hiện hậu quả khi sink không chịu được replay.

Offset được theo dõi theo từng partition và commit bằng offset lớn nhất đã xử lý cộng một, vì broker lưu vị trí của thông điệp tiếp theo cần đọc. Tombstone không có payload nghiệp vụ nhưng vẫn chiếm một offset, nên vẫn phải được đếm và xác nhận. Nếu bỏ qua luôn phần offset của tombstone, consumer có thể tiếp tục nhận lại một bản ghi không làm thay đổi sink.

Để đánh giá quyết định trên, mỗi lượt đối chứng bắt đầu với broker và sink mới; chỉ riêng lượt phục hồi giữ nguyên sink đã ghi một phần. Cách này tránh trộn dữ liệu giữa các thí nghiệm. So sánh đủ count, tổng COD và checksum mạnh hơn chỉ so tổng tiền, vì hai trạng thái khác nhau vẫn có thể có cùng số dòng và tổng COD.

Kết quả chứng minh at-least-once kết hợp sink idempotent trong phạm vi mô phỏng. LSN guard ở đây có sẵn trong engine được cấp; phần consumer gọi đúng API đó. Các phép thử không chứng minh Kafka exactly-once production, khả năng phục hồi khi tiến trình mất toàn bộ RAM hoặc tính nguyên tử giữa broker và một hệ quản trị sink bên ngoài.

## 5. Khó khăn và cách xử lý

Phần cần chú ý nhất về logic là phân biệt thông điệp đã ghi vào sink với thông điệp đã được broker xác nhận. Một batch có thể để lại dữ liệu tại sink nhưng vẫn chưa có offset nào được commit. Cách xử lý trong code là đặt điểm crash sau thao tác sink, để exception thoát khỏi vòng lặp và chỉ commit khi vòng lặp kết thúc bình thường. Bốn lượt đối chứng và các vị trí crash khác nhau kiểm tra được tình huống này.

Khó khăn thứ hai là diễn giải đúng sai lệch append. Nếu chỉ đối chiếu 16 dòng append sau replay với 5 dòng golden, dễ kết luận nhầm replay tạo thêm 11 dòng. Lượt append không crash cho thấy có sẵn 12 dòng; từ đó xác định replay chỉ làm tăng 4 dòng và 3.050.000 đồng. Đây là lý do cần có baseline cùng kiểu sink, cùng dữ liệu và chỉ thay điều kiện crash.

Một số trường hợp biên cũng cần xử lý rõ. Tombstone có value=None nên không thể đọc op/after như sự kiện thường; default trong schema có thể bằng 0, False hoặc None nên không thể kiểm tra bằng truthiness. Code xử lý riêng tombstone và kiểm tra sự tồn tại của khóa default. Bộ test biên cùng script bằng chứng xác nhận các trường hợp tương ứng.

Các sự cố môi trường thực tế được quan sát trong phiên hỗ trợ:

- `python -m venv .venv` gặp PermissionError khi ensurepip ghi file tạm trong sandbox Windows. Tạo venv/cài dependency bằng quyền thực thi phù hợp đã thành công; không sửa requirements.
- Lần test M1/M2 đầu đạt 5 test nhưng có cảnh báo không tạo được pytest cache trong sandbox. Lượt kiểm thử cuối chạy với quyền cho phép tạo cache/thư mục tạm, không còn cảnh báo; log cuối ghi 10 core và 18 edge/FROZEN đạt.
- Git ban đầu không tạo được `.git/index.lock` trong sandbox; các commit milestone được tạo với quyền phù hợp, chỉ stage file thuộc bài làm.

Các điểm logic ở trên là phân tích rủi ro và cách xử lý trong code, không phải tuyên bố đã từng gặp các lỗi đó khi chạy. Trong phiên hỗ trợ, chưa ghi nhận test chức năng thất bại sau các lần triển khai milestone.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu kỹ thuật với rubric:

- M1 có bằng chứng về dòng bị xóa, trạng thái trung gian và tombstone; hai luồng batch/CDC thể hiện đúng sự khác biệt cần quan sát.
- M2 có cả trường hợp commit và rollback, cùng kiểm tra topic, key, partition và headers. Tính nguyên tử ở nguồn được tách rõ khỏi việc xử lý duplicate tại sink.
- M3 có đủ bốn lượt đối chứng; merge khớp golden cả count, COD và SHA-256. Phần tăng riêng do replay đã được tính trên append baseline. Kiểm tra bổ sung bao phủ cả 14 vị trí crash của bộ dữ liệu.
- M4 đo được lag vượt ngưỡng và hai bước phục hồi, đồng thời phân biệt lag đã được xác nhận với lượng WAL còn giữ.
- M5 chấp nhận v1/v2, từ chối v3/v4 với tên trường và lý do cụ thể; registry chỉ có hai version sau các lần thử.

Core đạt 10/10 test, edge/FROZEN đạt 18/18 test và 17/17 file khóa khớp manifest. Các kết quả này cung cấp bằng chứng cho toàn bộ năm milestone; chúng không tự quy đổi thành điểm chính thức hoặc xác nhận đã qua vấn đáp TA. Phần còn giới hạn là chưa có triển khai dịch vụ production, chưa kiểm tra lỗi mạng/đa consumer và không làm stretch Docker/dbt. Các nội dung đó nằm ngoài phạm vi bằng chứng đã tạo.

Bài học kỹ thuật rút ra từ các phép đối chứng là việc sự kiện được gửi lại không nhất thiết làm trạng thái cuối sai; tính đúng phụ thuộc vào cách sink áp dụng sự kiện. Transactional outbox giải quyết tính nguyên tử của hai lần ghi ở nguồn, còn merge với LSN guard giải quyết tác động của replay ở sink. Một kết luận về crash/replay cần có baseline, điểm crash rõ ràng và phép so sánh dữ liệu sau phục hồi.

AI đã dùng: OpenAI Codex để đọc đề, lập kế hoạch. Các số đo lấy từ chương trình thực tế; không tự tạo log hay sửa kết quả để khớp đáp án.

Các bước cần học viên tự hoàn tất:

- [V] Xác nhận thông tin họ tên, MSSV, lớp.
- [V] Tự chạy lại lệnh và đối chiếu số đo với code.
- [V] Đọc và chỉnh lại phần giải thích theo hiểu biết của mình; xác nhận những nội dung có thể tự trình bày khi vấn đáp.
- [V] Giải thích được tombstone, rollback, partition key, offset, LSN guard, bốn đối chứng và schema BACKWARD.
- [V] Xác nhận commit nộp và tự nộp link repo trên LMS trước deadline.

## 7. Tài liệu tham khảo

- [Rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [hướng dẫn](../../docs/student_guide.md), [checkpoint](../../docs/CHECKPOINTS.md), [bài tập](../../docs/exercises.md), [nộp bài](../../docs/SUBMISSION.md).
- Engine, dữ liệu và test được cấp trong repo, chỉ đọc để xác định contract và tự kiểm.
- Không dùng tài liệu web bên ngoài hoặc lời giải supporter. Công cụ AI và phạm vi hỗ trợ đã khai ở mục 6.
