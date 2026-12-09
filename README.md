1. Cài đặt

````bash
sudo apt update && sudo apt install -y git python3-cryptography python3-netifaces iptables
git clone https://github.com/khaile2452509/Computer_Network.git ~/chat # nếu đã có ~/chat thì: cd ~/chat && git pull
``

2. vm3: server (192.168.56.103), chạy trước

Mở 3 terminal:

```bash
cd ~/chat/CO3094_streaprous && sudo python3 start_tracker.py --server-ip 192.168.56.103 --server-port 9001

cd ~/chat/CO3094_streaprous && sudo python3 start_tracker.py --server-ip 192.168.56.103 --server-port 9002

cd ~/chat/CO3094_streaprous && python3 start_proxy.py --server-ip 192.168.56.103 --server-port 8080
````

3. Các máy người dùng

```bash
# vm1 (alice)

cd ~/chat/CO3094_streaprous && sudo python3 start_chatapp.py --server-ip 192.168.56.101 --server-port 8001 --tracker-host 192.168.56.103

# vm2 (bob)

cd ~/chat/CO3094_streaprous && sudo python3 start_chatapp.py --server-ip 192.168.56.102 --server-port 8001 --tracker-host 192.168.56.103

# vm4 (carol): đổi IP nếu "ip -br addr" ra số khác

cd ~/chat/CO3094_streaprous && sudo python3 start_chatapp.py --server-ip 192.168.56.104 --server-port 8001 --tracker-host 192.168.56.103
```

4. Mở Firefox trên từng máy

vm1 http://192.168.56.101:8001/chat.html alice / alice123
vm2 http://192.168.56.102:8001/chat.html bob / bob123
vm4 http://192.168.56.104:8001/chat.html carol / carol123

5. Không dùng web (chạy bằng dòng lệnh, không cần sudo)

```bash
cd ~/chat && python3 client.py user1 pass1 --host 192.168.56.103 --port 8080
```

Lệnh trong client Tác dụng
xin chào Gửi tin nhắn cho mọi người
/msg bob xin chào Gửi tin nhắn riêng
/send bob duong/dan/file.pdf Gửi file; đường dẫn có dấu cách thì đặt trong "..."
/users Xem người đang online
/quit Đăng xuất

##Tài khoản demo: alice/alice123, bob/bob123, carol/carol123, user1/pass1 đến user20/pass20.
