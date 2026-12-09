import argparse
from pathlib import Path
import sys
import types

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
try:
    import netifaces
except ImportError:
    sys.modules["netifaces"] = types.ModuleType("netifaces")

from apps.trackerapp import create_trackerapp
from start_backend import setup_rst_block

PORT = 9001

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog='Tracker', description='', epilog='Tracker daemon')
    parser.add_argument('--server-ip', required=True)
    parser.add_argument('--server-port', type=int, default=PORT)
    args = parser.parse_args()

    setup_rst_block(args.server_ip, args.server_port)
    create_trackerapp(args.server_ip, args.server_port)
