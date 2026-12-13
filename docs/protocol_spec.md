# ĐẶC TẢ GIAO THỨC TẦNG ỨNG DỤNG - HỆ THỐNG PUBLISH/SUBSCRIBE
**Học phần:** IT4062 - Lập trình mạng (Kỳ 20261)  
**Đề tài số 16:** Khung giao tiếp Publish/Subscribe  
**Nhóm sinh viên thực hiện (3 thành viên):**
1. **Sinh viên 1:** Kiến trúc Lõi Server epoll I/O Multiplexing, Non-blocking Socket & Vòng đời kết nối
2. **Sinh viên 2:** Giao thức ứng dụng, Đóng khung thông điệp dòng byte TCP & Bộ Client CLI
3. **Sinh viên 3:** Quản lý định tuyến Topic, Thuật toán chống nghẽn Slow Subscriber & Kịch bản kiểm thử tải

---

## 1. Giới thiệu tổng quan
Giao thức PubSub Protocol (PSP/1.0) là một giao thức tầng ứng dụng hoạt động trên nền giao thức truyền vận tin cậy **TCP (Transmission Control Protocol)**. Giao thức cung cấp cơ chế trao đổi thông điệp bất đồng bộ theo mô hình xuất bản/đăng ký (Publish/Subscribe), cho phép nhiều Publisher phát tán thông điệp đến nhiều Subscriber thông qua trung gian định tuyến (Broker Server) theo từng chủ đề (Topic) xác định.

Hệ thống được thiết kế hướng tới các tiêu chuẩn:
- **Đóng khung thông điệp chặt chẽ (Length-prefixed binary framing):** Loại bỏ hoàn toàn lỗi dồn gói (coalescing) hoặc chia nhỏ gói (fragmentation) vốn có của dòng byte TCP.
- **Tiêu chuẩn thứ tự byte mạng (Network Byte Order):** Tất cả các trường số nguyên 16-bit và 32-bit trong tiêu đề gói tin đều được chuẩn hóa theo chuẩn Big-Endian thông qua các hàm `htons()` và `htonl()`.
- **Kiểm soát dòng và chống nghẽn (Slow Consumer Flow Control):** Bảo vệ Broker Server khỏi tình trạng cạn kiệt bộ nhớ khi có Subscriber tiếp nhận chậm, đồng thời bảo đảm không làm suy giảm hiệu năng của các client bình thường.

---

## 2. Cấu trúc khuôn dạng gói tin (Packet Wire Format)

Mỗi bản tin trao đổi giữa Client và Broker bao gồm **Tiêu đề cố định (Fixed Header - 12 bytes)** và **Phần thân động (Dynamic Payload)**.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          Magic Number         |    Version    |  Message Type |
|             (0x5053)          |     (0x01)    |    (1 byte)   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          Topic Length         |          Status Code          |
|       (2 bytes, Big-Endian)   |     (2 bytes, Big-Endian)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         Payload Length                        |
|                     (4 bytes, Big-Endian)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       Topic String (Topic Length bytes, UTF-8, no NULL)       |
|                             ...                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                 Payload Body (Payload Length bytes)           |
|                             ...                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### Chi tiết các trường trong Tiêu đề (Fixed Header):
1. **Magic Number (2 bytes):** Giá trị cố định `0x5053` (ký tự ASCII `'P'`, `'S'`). Sử dụng để nhận diện ranh giới hợp lệ của gói tin, lọc bỏ rác mạng hoặc các kết nối tấn công sai giao thức.
2. **Version (1 byte):** Phiên bản giao thức, hiện tại là `0x01`.
3. **Message Type (1 byte):** Định danh loại thông điệp (xem Bảng 1).
4. **Topic Length (2 bytes, unsigned short):** Chiều dài của chuỗi chủ đề (tối đa 256 bytes). Nếu bản tin không mang chủ đề, giá trị này bằng `0`.
5. **Status Code (2 bytes, unsigned short):** Mã trạng thái hoặc mã lỗi nghiệp vụ (xem Bảng 2).
6. **Payload Length (4 bytes, unsigned int):** Kích thước dữ liệu phần thân (tối đa 1MB = 1,048,576 bytes).
7. **Topic String (Topic Length bytes):** Chuỗi định danh chủ đề (ví dụ `iot/temperature`, `news/world`).
8. **Payload Body (Payload Length bytes):** Dữ liệu thực tế gửi đi (chuỗi ký tự, JSON, hoặc mảng nhị phân tùy ý).

---

## 3. Bảng mã thông điệp & Mã trạng thái

### Bảng 1: Định danh Loại thông điệp (Message Types)
| Mã Type | Tên thông điệp | Chiều truyền | Ý nghĩa |
| :---: | :--- | :---: | :--- |
| `0x01` | `MSG_CONNECT` | Client -> Server | Khởi tạo phiên, đăng ký Client ID |
| `0x02` | `MSG_CONNACK` | Server -> Client | Xác nhận kết nối thành công |
| `0x03` | `MSG_SUBSCRIBE` | Client -> Server | Đăng ký nhận tin từ một Topic |
| `0x04` | `MSG_SUBACK` | Server -> Client | Xác nhận đăng ký topic thành công |
| `0x05` | `MSG_UNSUBSCRIBE` | Client -> Server | Hủy đăng ký một Topic |
| `0x06` | `MSG_UNSUBACK` | Server -> Client | Xác nhận hủy đăng ký topic |
| `0x07` | `MSG_PUBLISH` | Client -> Server | Publisher gửi bản tin tới một Topic |
| `0x08` | `MSG_DELIVER` | Server -> Client | Chuyển tiếp bản tin tới các Subscriber |
| `0x09` | `MSG_LIST_TOPICS` | Client -> Server | Yêu cầu lấy danh sách Topic hiện có |
| `0x0A` | `MSG_TOPIC_LIST` | Server -> Client | Trả về danh sách Topic và số subscriber |
| `0x0B` | `MSG_PING` | Client -> Server | Heartbeat ping kiểm tra kết nối sống |
| `0x0C` | `MSG_PONG` | Server -> Client | Heartbeat phản hồi từ Server |
| `0x0D` | `MSG_DISCONNECT` | Client -> Server | Thông báo đóng phiên kết nối êm đẹp |
| `0x0E` | `MSG_ERROR` | Server -> Client | Báo lỗi cú pháp gói tin hoặc vi phạm nghiệp vụ |

### Bảng 2: Mã trạng thái & Mã lỗi (Status Codes)
| Mã Code | Định danh | Mô tả |
| :---: | :--- | :--- |
| `200` | `STATUS_OK` | Thao tác thành công |
| `201` | `STATUS_CREATED` | Tạo mới Topic / Phiên làm việc thành công |
| `400` | `STATUS_BAD_REQUEST` | Cú pháp không hợp lệ, thiếu topic hoặc sai trường |
| `401` | `STATUS_INVALID_MAGIC`| Tiêu đề sai Magic number (dữ liệu rác) |
| `402` | `STATUS_INVALID_VERSION`| Phiên bản giao thức không được hỗ trợ |
| `404` | `STATUS_TOPIC_NOT_FOUND`| Topic yêu cầu không tồn tại |
| `413` | `STATUS_PAYLOAD_TOO_LARGE`| Payload vượt quá giới hạn 1MB |
| `429` | `STATUS_SLOW_CONSUMER` | Subscriber quá chậm, hàng đợi bị tràn và rớt gói |
| `500` | `STATUS_SERVER_ERROR` | Lỗi nội bộ server (hết bộ nhớ, tài nguyên hệ thống) |

---

## 4. Trình tự trao đổi thông điệp (Message Exchange Flows)

### 4.1 Khởi tạo kết nối & Xác thực phiên
```mermaid
sequenceDiagram
    autonumber
    actor Client as Publisher / Subscriber
    participant Server as Broker Server
    Client->>Server: TCP 3-Way Handshake (SYN, SYN-ACK, ACK)
    Client->>Server: MSG_CONNECT (Payload: Client_ID)
    Server-->>Client: MSG_CONNACK (Status: 200 OK, Payload: Welcome)
```

### 4.2 Đăng ký và Hủy đăng ký Topic
```mermaid
sequenceDiagram
    autonumber
    actor Sub as Subscriber
    participant Server as Broker Server
    Sub->>Server: MSG_SUBSCRIBE (Topic: "sensors/temp")
    Server->>Server: Thêm Subscriber vào danh sách Topic
    Server-->>Sub: MSG_SUBACK (Status: 200 OK, Topic: "sensors/temp")
    
    Note over Sub, Server: Sau một thời gian hoạt động...
    Sub->>Server: MSG_UNSUBSCRIBE (Topic: "sensors/temp")
    Server->>Server: Gỡ Subscriber khỏi danh sách Topic
    Server-->>Sub: MSG_UNSUBACK (Status: 200 OK, Topic: "sensors/temp")
```

### 4.3 Xuất bản tin & Định tuyến phân tán (Publish & Fan-out Delivery)
```mermaid
sequenceDiagram
    autonumber
    actor Pub as Publisher
    participant Server as Broker Server
    actor Sub1 as Fast Subscriber
    actor Sub2 as Slow Subscriber
    
    Pub->>Server: MSG_PUBLISH (Topic: "news", Payload: "Breaking News")
    Server->>Server: Duyệt danh sách Subscriber của Topic "news"
    Server-->>Pub: MSG_DELIVER ACK (Status: 200 OK, "Delivered to 2 subscribers")
    
    par Fan-out đồng thời
        Server->>Sub1: MSG_DELIVER (Topic: "news", Payload: "Breaking News")
    and
        Server->>Sub2: MSG_DELIVER (được đệm vào Egress Queue nếu socket đầy)
    end
```

---

## 5. Cơ chế xử lý vấn đề dòng byte TCP (TCP Stream Issues)

TCP là giao thức hướng dòng byte (byte-stream), không duy trì ranh giới thông điệp giữa các lần gọi hàm `send()` và `recv()`. Hệ thống giải quyết triệt để 2 hiện tượng kinh điển:

1. **Hiện tượng chia nhỏ gói (Fragmentation):**
   - Khi một gói tin có kích thước lớn hơn MSS (Maximum Segment Size) hoặc bị mạng phân mảnh, hàm `read()` ở Server hoặc Client chỉ nhận được một phần của Tiêu đề hoặc một phần của Payload.
   - **Giải pháp:** Sử dụng bộ đệm động tích lũy (`byte_buffer_t`). Server chỉ tiến hành giải mã khi số byte khả dụng trong buffer $\ge 12$ bytes (Fixed Header). Khi đọc được Header, Server kiểm tra tiếp nếu `buffer_readable_bytes >= 12 + topic_len + payload_len`, nếu chưa đủ thì tiếp tục chờ sự kiện `EPOLLIN` tiếp theo mà không làm gián đoạn kết nối.

2. **Hiện tượng dồn gói (Coalescing / Packet Sticking):**
   - Do thuật toán Nagle hoặc lưu lượng mạng cao, nhiều thông điệp liên tiếp có thể nằm trong cùng một buffer đọc của socket.
   - **Giải pháp:** Sau khi bóc tách một gói tin hoàn chỉnh, hàm giải mã gọi `buffer_consume(buf, total_packet_len)` và ngay lập tức tiếp tục vòng lặp kiểm tra buffer để bóc tách gói tiếp theo cho đến khi không còn gói hoàn chỉnh.

---

## 6. Cơ chế kiểm soát luồng & Xử lý Subscriber chậm (Slow Subscriber Guard)

### Vấn đề:
Trong mô hình Pub/Sub, nếu một Subscriber xử lý chậm hoặc đường truyền mạng của Subscriber đó bị nghẽn (TCP Receive Window thu hẹp về 0), việc gọi hàm `write()` ở Broker sẽ bị chặn hoặc trả về `EAGAIN`/`EWOULDBLOCK`. Nếu Broker tiếp tục chặn hoặc cấp phát bộ nhớ vô hạn cho client đó:
1. Broker sẽ bị nghẽn, làm chậm quá trình phát tin cho các Subscriber khác.
2. Hoặc Broker sẽ bị lỗi `Out-Of-Memory (OOM)` do tích lũy hàng triệu tin chưa gửi.

### Giải pháp kỹ thuật được cài đặt:
1. **Hàng đợi gửi ra riêng biệt cho từng Client (Per-client Egress Queue):**
   - Mỗi client duy trì danh sách liên kết các bản tin cần gửi (`egress_item_t`).
   - Khi Publisher gửi tin, Server cố gắng gửi ngay lập tức (`session_flush_egress`). Nếu socket đầy (`EAGAIN`), phần còn lại được lưu vào Egress Queue và đăng ký cờ `EPOLLOUT` với `epoll`.
2. **Ngưỡng kiểm soát ranh giới (High-Watermark Bounded Capacity):**
   - Giới hạn hàng đợi: Tối đa **500 bản tin** hoặc **2 MB** dữ liệu.
3. **Chính sách loại bỏ gói cũ nhất (Drop Oldest Policy):**
   - Khi hàng đợi đạt giới hạn trên và có bản tin mới đến, Broker đánh dấu cờ `is_slow_consumer = true`, loại bỏ và giải phóng bản tin cũ nhất ở đầu hàng đợi (`drop_oldest_item`), tăng bộ đếm `msgs_dropped`, và ghi log cảnh báo:
     `[FLOW CONTROL] Slow Subscriber 'sub_id': queue full. Dropping oldest message!`
   - Sau đó chèn bản tin mới nhất vào đuôi hàng đợi.
4. **Kết quả:**
   - **Subscriber nhanh** nhận 100% bản tin thời gian thực với độ trễ tối thiểu.
   - **Publisher** gửi tin ở tốc độ tối đa không bị chặn.
   - **Bộ nhớ Broker** luôn nằm trong giới hạn an toàn tuyệt đối.

---

## 7. Cơ chế dọn dẹp tài nguyên & Xử lý ngắt kết nối đột ngột
Khi một Client đóng ứng dụng bình thường (`MSG_DISCONNECT`), hoặc mất nguồn/rút dây mạng đột ngột (TCP RST / `EPOLLHUP` / `read()` trả về 0):
1. Broker gỡ bỏ socket descriptor khỏi epoll: `epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, NULL)`.
2. Broker duyệt danh sách Topic và tự động xóa mọi liên kết đăng ký của client đó (`topic_unsubscribe_all`), cập nhật lại số lượng subscriber của topic.
3. Giải phóng toàn bộ bộ đệm nhận (`rx_buffer`) và giải phóng toàn bộ hàng đợi gửi chưa thoát (`session_clear_egress`).
4. Đóng socket `close(client_fd)`.
5. Thu hồi cấu trúc phiên `session_free(client)`.
6. Đảm bảo **0 file descriptor bị rò rỉ** và **0 byte bộ nhớ bị thất thoát**.
