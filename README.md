# BÀI TẬP LỚN IT4062 - LẬP TRÌNH MẠNG (KỲ 20261)
## ĐỀ TÀI 16: KHUNG GIAO TIẾP PUBLISH/SUBSCRIBE (Nhóm 3 Sinh viên)

---

### Giảng viên hướng dẫn: Bộ môn Truyền thông và Mạng máy tính - SoICT, HUST
### Mã đề: Đề 16
### Yêu cầu cốt lõi:
- Xây dựng hệ thống phân phối thông điệp Broker theo mô hình Publish/Subscribe.
- Publisher gửi thông điệp vào một chủ đề, mọi Subscriber của chủ đề đó nhận được.
- Xử lý **Subscriber chậm (Slow Subscriber)** để tuyệt đối không làm nghẽn các client khác.
- Đóng khung thông điệp đúng chuẩn trên dòng byte TCP.
- Quản lý bộ nhớ và Socket an toàn, không rò rỉ File Descriptor, không rò rỉ RAM (Valgrind clean).

---

## 1. Cấu trúc thư mục dự án

```
BTL_IT4062_DeTai16_PubSub/
├── Makefile                        # Makefile chuẩn biên dịch không warning (-Wall -Wextra -Wpedantic)
├── README.md                       # Hướng dẫn chi tiết sử dụng và vận hành
├── run_valgrind_evidence.sh        # Script chạy toàn bộ kịch bản và sinh log bằng chứng
├── docs/
│   └── protocol_spec.md            # Tài liệu đặc tả giao thức tầng ứng dụng (Wire format, State diagram)
├── include/
│   ├── protocol.h                  # Cấu trúc gói tin nhị phân, Message Types, Status Codes
│   ├── buffer.h                    # Dynamic Byte Buffer giải quyết TCP fragmentation & coalescing
│   ├── network_utils.h             # Non-blocking socket helpers, TCP_NODELAY, bind, connect
│   ├── client_session.h            # Phiên client, Bounded Egress Queue cho Slow Consumer
│   ├── server_epoll.h              # Cấu trúc Server epoll I/O multiplexing
│   └── topic_manager.h             # Cấu trúc danh sách Topic và danh sách liên kết Subscribers
├── src/
│   ├── common/
│   │   ├── protocol.c              # Serialization/Deserialization header, network byte order (htons/htonl)
│   │   ├── buffer.c                # Cài đặt bộ đệm động tự động co giãn và thu hồi vùng nhớ
│   │   └── network_utils.c         # Cấu hình socket non-blocking
│   ├── server/
│   │   ├── main.c                  # Điểm khởi động server, bắt tín hiệu SIGINT/SIGTERM/SIGPIPE
│   │   ├── server_epoll.c          # Vòng lặp sự kiện epoll_wait, giải mã gói và điều phối tin
│   │   ├── client_session.c        # Quản lý hàng đợi gửi ra, thuật toán Drop Oldest khi quá tải
│   │   └── topic_manager.c         # Đăng ký, hủy đăng ký topic, phát tán fan-out
│   └── client/
│       ├── publisher.c             # CLI Publisher tương tác hoặc phát tự động tốc độ cao
│       └── subscriber.c            # CLI Subscriber thời gian thực, có cờ --delay-ms mô phỏng chạy chậm
├── tests/
│   ├── test_framing.c              # Unit test C kiểm tra tách gói và dồn gói TCP stream
│   ├── test_slow_subscriber.py     # Kịch bản kiểm thử chống nghẽn slow subscriber
│   ├── test_benchmark.py           # Kịch bản kiểm thử tải đa topic, đa subscriber
│   └── test_malformed.py           # Kịch bản kiểm thử chống sập server khi nhận gói rác/ngắt đột ngột
└── evidence/
    ├── valgrind_server.log         # Bằng chứng log Valgrind 0 leak memory & 0 leak FD
    └── ss_connection_report.txt    # Bằng chứng lệnh ss kiểm tra giải phóng socket sạch sẽ
```

---

## 2. Hướng dẫn Biên dịch & Thực thi

### 2.1 Biên dịch toàn bộ
Yêu cầu hệ điều hành Linux (Ubuntu 22.04 / 24.04 hoặc WSL2) có cài đặt `gcc`, `make`:
```bash
make clean
make all
```
*Kết quả:* Tạo ra các file thực thi trong thư mục `bin/`:
- `bin/server`
- `bin/publisher`
- `bin/subscriber`
- `bin/test_framing`

---

## 3. Chạy Server & Client

### 3.1 Khởi động Broker Server
```bash
./bin/server [port] [bind_ip]
# Mặc định lắng nghe cổng 9000 trên 0.0.0.0
./bin/server 9000
```

### 3.2 Khởi động Subscriber (Khách hàng nhận tin)
Cú pháp:
```bash
./bin/subscriber <host> <port> <client_id> [--delay-ms <N>] <topic1> [topic2 ...]
```

- **Ví dụ 1 (Subscriber bình thường nhận realtime):**
```bash
./bin/subscriber 127.0.0.1 9000 sub_alpha news/sports iot/temp
```

- **Ví dụ 2 (Subscriber chạy chậm - mô phỏng nghẽn mạng để test Flow Control):**
```bash
./bin/subscriber 127.0.0.1 9000 slow_sub --delay-ms 500 iot/temp
```

### 3.3 Khởi động Publisher (Khách hàng gửi tin)
Cú pháp tương tác:
```bash
./bin/publisher 127.0.0.1 9000 pub_alice
```
Trong giao diện lệnh `pubsub>`:
- `pub <topic> <message>`: Gửi tin nhắn lên topic.
- `list`: Xem danh sách tất cả các topic đang hoạt động trên server.
- `ping`: Gửi gói tin heartbeat kiểm tra kết nối server.
- `bench <topic> <count> <delay_ms>`: Tự động bắn `count` tin liên tiếp cách nhau `delay_ms`.
- `quit`: Ngắt kết nối êm đẹp.

### 3.4 Giao diện Đồ họa (GUI Control Studio — Windows / macOS / Linux)
Dự án cung cấp sẵn **bộ giao diện đồ họa không cần cài thư viện ngoài (`0 dependencies`)** trong thư mục `gui/`:

- **TelePubSub GUI (Giao diện giống Telegram — Light/Night Mode, Reply trích dẫn, Emoji, Tìm kiếm, Khám phá kênh, Đổi tên không ngắt kết nối):**
  ```bash
  # Trên Windows
  python gui\telegram_gui.py --broker-host 103.82.193.169 --broker-port 9000

  # Trên Linux / macOS hoặc host trực tiếp trên VPS:
  python3 gui/telegram_gui.py --host 0.0.0.0 --port 8081 --broker-host 127.0.0.1 --no-browser
  ```
- **Simple User GUI (Đơn giản cho người dùng cuối / đa người dùng qua trình duyệt, mở tại `http://127.0.0.1:8081`):**
  ```bash
  # Trên Windows
  python gui\simple_gui.py --broker-host 103.82.193.169 --broker-port 9000

  # Trên Linux / macOS
  python3 gui/simple_gui.py --broker-host 103.82.193.169 --broker-port 9000
  # Hoặc chạy trực tiếp trên VPS để chia sẻ link cho nhiều người dùng cùng lúc:
  python3 gui/simple_gui.py --host 0.0.0.0 --port 8081 --broker-host 127.0.0.1 --no-browser
  ```
- **Web Dashboard GUI (Đầy đủ tính năng kỹ thuật & kiểm thử, mở tại `http://127.0.0.1:8080`):**
  ```bash
  # Trên Linux / macOS / WSL
  python3 gui/web_gui.py
  # Hoặc: make gui-web

  # Trên Windows PowerShell / CMD
  python gui\web_gui.py
  ```
- **Desktop Window GUI (Tkinter bản địa):**
  ```bash
  # Trên Windows
  python gui\desktop_gui.py

  # Trên Linux / macOS (tự động chuyển sang Web GUI nếu thiếu python3-tk)
  python3 gui/desktop_gui.py
  # Hoặc: make gui
  ```
Các tính năng trên GUI:
- Kết nối trực tiếp tới Broker (`127.0.0.1`, IP LAN VirtualBox `10.159.84.165`, hoặc IP VPS công cộng).
- Mô phỏng song song **Fast Subscriber (0 ms)** vs **Slow Subscriber (Delay ms + `SO_RCVBUF 4KB`)** kèm thanh so sánh trực quan và phát hiện gói bị Drop qua sequence.
- **12-Byte Wire Frame Hex Inspector** hiển thị byte thực tế gửi qua TCP (`50 53 01 07 ...`).
- Bảng xem Topic đang hoạt động (`MSG_LIST_TOPICS`), đo độ trễ `PING/PONG`, Stress Test Multi-Bot và kiểm thử gói tin rác (`0xDEAD`, `50MB Header`, `TCP RST`).

---

## 4. Chạy kiểm thử tự động & Bằng chứng vận hành (Barem 10.0)

### 4.1 Chạy toàn bộ kịch bản và sinh log bằng chứng tự động
```bash
./run_valgrind_evidence.sh
```
Script này tự động:
1. Chạy Server dưới sự giám sát toàn diện của `valgrind --leak-check=full --track-fds=yes`.
2. Ghi nhận snapshot socket qua lệnh `ss -tulpn`.
3. Chạy kịch bản `test_slow_subscriber.py` chứng minh client nhanh không bị nghẽn (100% nhận đủ), client chậm được drop an toàn.
4. Chạy kịch bản `test_benchmark.py` chứng minh thông lượng đạt hàng ngàn tin/giây.
5. Chạy kịch bản `test_malformed.py` chứng minh server chống chịu dữ liệu rác, gói phân mảnh và ngắt kết nối đột ngột mà không crash.
6. Gửi `SIGINT` đóng server an toàn và xuất bản log ra `evidence/valgrind_server.log`.

### 4.2 Kết quả kiểm chứng đạt được
1. **Kiểm tra rò rỉ bộ nhớ (Valgrind):**
   ```
   HEAP SUMMARY:
       in use at exit: 0 bytes in 0 blocks
       total heap usage: 13,446 allocs, 13,446 frees, 1,123,648 bytes allocated
   All heap blocks were freed -- no leaks are possible
   ERROR SUMMARY: 0 errors from 0 contexts
   ```
2. **Kiểm tra rò rỉ Socket/File Descriptor:**
   ```
   FILE DESCRIPTORS: 3 open (3 std) at exit.
   ```
   (Chỉ còn lại stdin, stdout, stderr; 100% socket đều được đóng sạch).
3. **Kiểm tra Slow Subscriber:**
   ```
   Fast Subscriber received: 600 / 600 (100.0%)
   Slow Subscriber received: 25 / 600 (4.2%)
   ✓ Fast subscriber was completely unaffected by the slow subscriber.
   ✓ Server egress queue bounded buffer successfully dropped oldest messages for slow subscriber.
   ```

---

## 5. Phân công nhiệm vụ 3 Sinh viên (Bảo vệ & Vấn đáp)

| Thành viên | Trách nhiệm chính | Phần mã nguồn phụ trách | Nội dung vấn đáp cá nhân |
| :--- | :--- | :--- | :--- |
| **Sinh viên 1** | **Core Server epoll & Quản lý vòng đời kết nối** | `src/server/main.c`<br>`src/server/server_epoll.c`<br>`src/common/network_utils.c` | - Cơ chế `epoll_create1`, `epoll_ctl`, `epoll_wait`.<br>- Tại sao dùng Non-blocking socket và Level-Triggered mode.<br>- Xử lý `EAGAIN`, `EINTR`, `SIGPIPE`, đóng kết nối sạch sẽ khi client tắt bất ngờ. |
| **Sinh viên 2** | **Giao thức ứng dụng, Framing dòng byte & Bộ Client** | `include/protocol.h`<br>`src/common/protocol.c`<br>`src/common/buffer.c`<br>`src/client/publisher.c`<br>`src/client/subscriber.c`<br>`docs/protocol_spec.md` | - Cấu trúc 12 bytes Fixed Header, Big-Endian (`htons`, `htonl`).<br>- Giải quyết hiện tượng Packet Coalescing và Packet Fragmentation của TCP dòng byte bằng Dynamic Buffer.<br>- Giao diện dòng lệnh Publisher và Subscriber. |
| **Sinh viên 3** | **Quản lý Topic, Cơ chế chống nghẽn Slow Subscriber & Testing** | `include/topic_manager.h`<br>`src/server/topic_manager.c`<br>`include/client_session.h`<br>`src/server/client_session.c`<br>`tests/*` | - Cấu trúc dữ liệu Topic & Subscriber List.<br>- Thuật toán Per-client Egress Queue, ngưỡng Watermark và Drop Oldest Policy khi socket đầy.<br>- Giải thích kịch bản test tải, log Valgrind 0 leak và `ss` không rò FD. |
