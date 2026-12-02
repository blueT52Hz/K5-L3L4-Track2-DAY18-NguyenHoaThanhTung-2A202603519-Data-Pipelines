# Báo cáo cá nhân — Lab 18 · Data Pipelines

## 1. Thông tin

| Mục | Giá trị |
|---|---|
| Họ và tên | Nguyễn Hoa Thanh Tùng |
| MSSV | 2A202603519 |
| Lớp | K5-L34-Track2 |
| Repo bài nộp và commit cuối | https://github.com/blueT52Hz/Fork-K5-L3L4-Track2-DAY18-NguyenHoaThanhTung-2A202603519-Data-Pipelines |
| Commit chứa mã và log kiểm thử | `c1cc3c4` |
| Môi trường CP0 | Windows, Python 3.12.5, pytest 8.4.2 |
| Kiểm tra toàn vẹn | `FROZEN OK` · 17/17 file khớp |

## 2. Tóm tắt cách làm

SQLite lưu trạng thái hiện tại của từng vận đơn và ghi các thay đổi vào nhật ký mô phỏng WAL. Một lần đọc batch cho biết vận đơn đang ở trạng thái nào. Đọc CDC từ replication slot cho phép lần lại cả các bước cập nhật và xóa. Ở bài outbox, một giao dịch ghi cả vận đơn lẫn sự kiện. Router dùng mã vận đơn làm khóa để các sự kiện của cùng vận đơn đi vào cùng partition. Ở bài replay, consumer đọc bộ sự kiện mẫu, ghi vào sink rồi mới commit offset. Các phép đo dùng SQLite và broker Kafka mô phỏng cục bộ.

## 3. Kết quả và bằng chứng

Các phép đo dưới đây dùng mã tại commit `c1cc3c4`. Bộ core đạt 10/10, bộ edge và frozen đạt 18/18. Có thể chạy lại riêng từng checkpoint bằng lệnh `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`, thay `m3` bằng milestone tương ứng. [Mã triển khai](../../lab/src/template.py) · [Log core theo tên test](../../lab/results/pytest-core.txt) · [Log edge và frozen](../../lab/results/pytest-edge.txt) · [Dữ liệu đo](../../lab/results/checkpoints.json)

### CP1 — Delete visibility

Batch cuối kỳ có 9 vận đơn. Với `LX-HOP-001`, batch ghi nhận `COD_COLLECTED`, còn CDC ghi lần lượt `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Với `LX-DEL-001`, CDC ghi sự kiện xóa tại LSN 14 với ảnh trước khi xóa trong `before`, tiếp theo là tombstone cùng khóa với `value=null`. Vận đơn này đã biến mất khỏi batch.

### CP2 — Transactional outbox

| Trường hợp | Quan sát |
|---|---|
| Commit thành công | 1 dòng vận đơn và 1 dòng outbox cùng mã vận đơn |
| Tiêm lỗi sau khi ghi vận đơn | Giao dịch rollback, cả hai bảng có 0 dòng |
| Định tuyến 3 sự kiện cùng vận đơn | Cùng topic `logix.outbox.event.Shipment`, cùng key và partition, giữ thứ tự trạng thái |

Hàm router lấy `event_id` từ `id` và `event_type` từ `type` để tạo headers. Có thể đối chiếu trực tiếp trong [hàm route_outbox_event](../../lab/src/template.py).

### CP3 — Crash và replay

Bốn lượt dùng cùng dữ liệu đầu vào, mỗi lượt bắt đầu với broker và sink mới. Hai lượt có crash đều dừng sau thông điệp thứ tư, trước khi commit offset.

| Sink | Tình huống | Số dòng | Tổng COD (đồng) | SHA-256 (8 ký tự đầu) |
|---|---|---:|---:|---|
| Merge | Chạy liên tục | 5 | 2.650.000 | `f5f29671` |
| Merge | Crash rồi replay | 5 | 2.650.000 | `f5f29671` |
| Append | Chạy liên tục | 12 | 7.850.000 | `36500a95` |
| Append | Crash rồi replay | 16 | 10.900.000 | `dee53df5` |

Hai lượt merge khớp toàn bộ SHA-256. Với append, chênh lệch giữa hai lượt là **4 dòng và 3.050.000 đồng**. Ngay cả khi chạy liên tục, append đã có nhiều hơn merge 7 dòng. [Checksum đầy đủ và số liệu bốn lượt](../../lab/results/checkpoints.json)

Append thêm một dòng cho mỗi lần ghi, kể cả khi vận đơn chỉ đổi trạng thái. Vì vậy, 12 dòng của lượt append chạy liên tục là mốc đối chứng. Giữ nguyên kiểu sink và dữ liệu đầu vào, rồi chỉ thay đổi việc có crash hay không, cho phép quy 4 dòng tăng thêm (16 − 12) cho lần đọc lại. Nếu lấy 5 dòng của merge làm mốc, phép trừ sẽ tính cả những dòng lịch sử mà append vốn lưu.

### CP4 — Replication slot

Khi connector tạm dừng, lag đạt 50.918 byte, vượt ngưỡng cảnh báo 32.768 byte. Sau khi connector chạy lại và phát heartbeat, lag về 0 byte. Sau thao tác drop slot và reclaim, lượng WAL còn giữ là 0 byte.

### CP5 — Schema evolution BACKWARD

| Schema | Kết quả của registry cục bộ |
|---|---|
| v1 | Đăng ký phiên bản 1 làm mốc so sánh |
| v2 | Đăng ký phiên bản 2 khi trường thêm mới có default |
| v3 | Từ chối trường bắt buộc mới `customs_clearance_code` vì thiếu default |
| v4 | Từ chối đổi kiểu `cod_amount_vnd` từ `int` sang `string` |

Sau cả hai lần từ chối, phiên bản đã đăng ký mới nhất vẫn là 2. Các kết quả trên áp dụng cho bộ quy tắc BACKWARD giản lược trong lab.

## 4. Quyết định kỹ thuật

Consumer chỉ commit offset kế tiếp của từng partition khi đã ghi xong cả batch. Nếu tiến offset trước khi ghi sink, một lần dừng đột ngột có thể khiến consumer bỏ qua thông điệp chưa ghi khi khởi động lại. Với thứ tự trong lab, rủi ro chuyển thành ghi lặp. Merge xử lý tình huống này bằng cách cập nhật theo mã vận đơn và kiểm tra LSN. Sau khi đọc lại bốn thông điệp, kết quả vẫn khớp lượt chuẩn cả về số dòng, tổng COD và checksum.

## 5. Khó khăn và cách xử lý

Một lỗi quan sát được ở starter là consumer trả về 0 khi batch chỉ có một tombstone. Tombstone có khóa nhưng giá trị bằng None. Consumer cần kiểm tra giá trị trước khi đọc trường op, bỏ qua thao tác ghi sink và vẫn tính thông điệp đó khi cập nhật offset. Có thể tái hiện phép kiểm bằng lệnh bên dưới. Sau khi sửa, phép kiểm này cùng các kiểm thử biên và toàn vẹn đều đạt. [Log kiểm tra](../../lab/results/pytest-edge.txt)

```powershell
python lab/tools/test_lab.py lab/tests/test_edge_cases.py -k tombstone_only -q
```

## 6. Tự đánh giá và sử dụng AI

Sử dụng Codex để hỗ trợ tìm hiểu yêu cầu, giải thích các khái niệm kỹ thuật, hướng dẫn triển khai các checkpoint, phân tích lỗi và hỗ trợ kiểm thử.

Qua bài lab, mình hiểu rõ hơn về CDC, Transactional Outbox, cơ chế commit offset, tính idempotent của consumer, quản lý replication slot và schema evolution. Kết quả kiểm thử đạt 10/10 core và 18/18 edge và frozen. Hạn chế của bài thực hành là các kết quả mới được kiểm chứng trên môi trường mô phỏng cục bộ, chưa đánh giá trên hệ thống thực tế.

## 7. Tài liệu tham khảo

- [Hướng dẫn thực hành Lab 18](../../docs/student_guide.md)
- [Yêu cầu CP0–CP5](../../docs/CHECKPOINTS.md)
- [Engine mô phỏng](../../lab/src/pipeline_engine.py)
