import argparse
from pathlib import Path
import sys
import types

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
try:
    import netifaces
except ImportError:
    sys.modules["netifaces"] = types.ModuleType("netifaces")

from apps.chatapp import create_chatapp
from start_backend import setup_rst_block

PORT = 8001

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog='ChatApp', description='', epilog='Chat webapp daemon')
    parser.add_argument('--server-ip', required=True)
    parser.add_argument('--server-port', type=int, default=PORT)
    parser.add_argument('--chat-host', default='127.0.0.1')
    parser.add_argument('--chat-port', type=int, default=9000)
    args = parser.parse_args()

    setup_rst_block(args.server_ip, args.server_port)
    create_chatapp(args.server_ip, args.server_port, (args.chat_host, args.chat_port),
                   ROOT / "downloads" / str(args.server_port))
