## Cài đặt

Cần Python 3.11 trở lên.

```bash
cd assignment_1
pip install -r requirements.txt
```

## Chạy với giao diện web

Gateway dùng raw socket nên cần `sudo`. Nó phải chạy trên IP của một card mạng thật, không
dùng `127.0.0.1` vì framework từ chối loopback. Xem IP bằng `ip -br addr`.

Mở 3 terminal trong thư mục `assignment_1`, thay `192.168.1.7` bằng IP của máy:

```bash
python3 server.py --port 9000
sudo env "PYTHONPATH=$PYTHONPATH" "$(command -v python3)" ui.py --http-ip 192.168.1.8 --http-port 8001
sudo env "PYTHONPATH=$PYTHONPATH" "$(command -v python3)" ui.py --http-ip 192.168.1.8 --http-port 8002
```

Mở `http://192.168.1.7:8001/chat.html` và `http://192.168.1.7:8002/chat.html`, đăng nhập
mỗi trang bằng một tài khoản, rồi nhập đường dẫn file trên máy để gửi. File nhận được lưu ở
`downloads/<cổng>/`. Nếu `server.py` ở máy khác, thêm `--server-host <IP server>` cho gateway.


## Chạy bằng dòng lệnh

Không cần `sudo`. Mở 3 terminal trong thư mục `assignment_1`:

```bash
python3 server.py --port 9000
python3 client.py alice alice123 --port 9000
python3 client.py bob bob123 --port 9000
```

Nếu client ở máy khác, thêm `--host <IP server>` và mở cổng UDP 9000 trên firewall.

| Lệnh trong client | Tác dụng |
| --- | --- |
| `xin chào` | Gửi tin nhắn cho mọi người |
| `/msg bob xin chào` | Gửi tin nhắn riêng |
| `/send bob duong/dan/file.pdf` | Gửi file; đường dẫn có dấu cách thì đặt trong `"..."` |
| `/users` | Xem người đang online |
| `/quit` | Đăng xuất |

File nhận được lưu ở `downloads/<username>/`.

Tài khoản demo: `alice/alice123`, `bob/bob123`, `carol/carol123`,
`user1/pass1` đến `user20/pass20`.

## Cấu trúc code

| File | Vai trò |
| --- | --- |
| `protocol.py` | Header, loại message, checksum, mã hóa và giải mã packet |
| `buffers.py` | Buffer và cửa sổ trượt của bên gửi, bên nhận |
| `control.py` | Flow control, CUBIC, ước lượng RTO |
| `reliable_udp.py` | Socket UDP, gửi, nhận, ACK, gửi lại |
| `file_transfer.py` | Metadata, chia chunk, file tạm, kiểm tra khi hoàn tất |
| `security.py` | Mã hóa AES-GCM, kiểm tra đăng nhập |
| `server.py` | Phiên đăng nhập, định tuyến chat, chuyển tiếp file |
| `client.py` | API của client và vòng lặp lệnh |
| `ui.py` | Gateway web: route HTTP, gọi `CollaborationClient`, chặn RST, hạ quyền |
| `CO3094_streaprous/` | Framework của thầy: không sửa dòng nào, chỉ thêm hàm mới cho gateway và trang `www/chat.html` |




