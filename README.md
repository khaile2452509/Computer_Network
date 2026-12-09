## Kiến trúc

```
                                         ┌─► tracker #1 :9001 ─┐
peer (start_chatapp / client.py) ─HTTP─► proxy :8080 (round-robin) ├─► db/tracker.db (dùng chung)
  /login /submit-info /get-list /logout   └─► tracker #2 :9002 ─┘

peer alice ══ reliable UDP (heartbeat, discovery, tin nhắn, file) ══ peer bob   ← đi thẳng, không qua tracker
```

- **Proxy** (`start_proxy.py`) là load balancer của thầy: chia request theo `Host: tracker.local` cho các tracker.
- **Tracker** (`start_tracker.py`) giữ danh sách peer cùng IP:port. Các tracker không giữ gì trong RAM, mọi thứ nằm
  trong một file SQLite, nên request rơi vào tracker nào cũng trả lời được.
- **Peer** đăng ký với tracker (HTTP), lấy danh sách địa chỉ, rồi mọi thứ khác đi thẳng giữa các peer bằng reliable UDP:
  heartbeat 5 giây một lần (ai im lặng 15 giây là offline), discovery (người mới vào gửi heartbeat chào mọi người),
  tin nhắn và file.

## Cài đặt

Cần Python 3.11 trở lên. Phần web dùng raw socket nên cần Linux, `sudo` và `iptables`.

```bash
pip install -r requirements.txt
```

## Chạy: 1 máy server, các máy còn lại là client

Ví dụ máy server `192.168.56.103`, client `192.168.56.101` và `192.168.56.102`. Xem IP bằng `ip -br addr`.
Không dùng `127.0.0.1` cho web vì framework từ chối loopback.

**Máy server**: sửa IP trong khối `host "tracker.local"` của `CO3094_streaprous/config/proxy.conf`
thành IP máy server, rồi mở 3 terminal trong `CO3094_streaprous`:

```bash
sudo python3 start_tracker.py --server-ip 192.168.56.103 --server-port 9001
sudo python3 start_tracker.py --server-ip 192.168.56.103 --server-port 9002
python3 start_proxy.py --server-ip 192.168.56.103 --server-port 8080
```

**Mỗi máy client** (trong `CO3094_streaprous`, đổi `--server-ip` thành IP máy đó):

```bash
sudo python3 start_chatapp.py --server-ip 192.168.56.101 --server-port 8001 --tracker-host 192.168.56.103
```

Mở `http://192.168.56.101:8001/chat.html`, đăng nhập, rồi chat theo kênh, bấm tên người online để nhắn riêng,
hoặc nhập đường dẫn file trên máy để gửi. File nhận được lưu ở `downloads/<cổng>/`.

Log của proxy in xen kẽ `forwarded to …:9001` và `…:9002`: đó là load balancing.

## Chạy bằng dòng lệnh (không cần giao diện web)

```bash
python3 client.py alice alice123 --host 192.168.56.103 --port 8080
```

| Lệnh trong client | Tác dụng |
| --- | --- |
| `xin chào` | Gửi tin nhắn cho mọi người |
| `/msg bob xin chào` | Gửi tin nhắn riêng |
| `/send bob duong/dan/file.pdf` | Gửi file; đường dẫn có dấu cách thì đặt trong `"..."` |
| `/users` | Xem người đang online |
| `/quit` | Đăng xuất |

Tài khoản demo: `alice/alice123`, `bob/bob123`, `carol/carol123`, `user1/pass1` đến `user20/pass20`.

## API

| Tracker (qua proxy) | Peer webapp (`start_chatapp`) |
| --- | --- |
| `POST /login`: kiểm tra mật khẩu, đăng ký IP:port | `POST /login`, `POST /logout` |
| `POST /submit-info`: giữ đăng ký, lấy danh sách địa chỉ (15 giây một lần) | `GET /get-list`: người online, kênh, tin nhắn |
| `GET /get-list`: danh sách peer | `POST /add-list`: tham gia kênh |
| `POST /logout` | `POST /connect-peer`, `/send-peer`, `/broadcast-peer`, `/send-file` |

## Cấu trúc code

| File | Vai trò |
| --- | --- |
| `protocol.py` | Header, loại message, checksum, mã hóa và giải mã packet |
| `buffers.py` | Buffer và cửa sổ trượt của bên gửi, bên nhận |
| `control.py` | Flow control, CUBIC, ước lượng RTO |
| `reliable_udp.py` | Socket UDP, gửi, nhận, ACK, gửi lại |
| `file_transfer.py` | Metadata, chia chunk, file tạm, kiểm tra khi hoàn tất |
| `security.py` | Mã hóa AES-GCM, kiểm tra đăng nhập |
| `client.py` | Peer: đăng ký với tracker qua HTTP, chat và gửi file P2P, vòng lặp lệnh |
| `CO3094_streaprous/apps/trackerapp.py` | Tracker: API HTTP, lưu peer trong SQLite |
| `CO3094_streaprous/apps/chatapp.py` | Webapp của peer: API cho `www/chat.html`, gọi `CollaborationClient` |
| `CO3094_streaprous/start_tracker.py`, `start_chatapp.py` | Chạy tracker và webapp, giống `start_sampleapp.py` |
| `CO3094_streaprous/` | Framework của thầy: điền các TODO, thêm app tracker, app chat và trang `www/chat.html` |
