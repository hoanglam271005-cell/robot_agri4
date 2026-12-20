#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Server tĩnh cho dashboard RobotAgri4.
Chạy: python run_server.py
Rồi mở: http://localhost:8080
(Trình duyệt sẽ tự mở, không cần bấm gì thêm)
"""

import http.server
import socketserver
import webbrowser
import os
import socket
import threading

PORT = 8080

# Luôn chạy trong đúng thư mục chứa file này (nơi có index.html, script.js, style.css)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)


def get_lan_ip():
    """Lấy IP LAN của máy (để truy cập từ điện thoại/máy khác cùng mạng)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"
    finally:
        s.close()
    return ip


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # tắt bớt log rác trong console


def main():
    lan_ip = get_lan_ip()
    local_url = f"http://localhost:{PORT}/"
    lan_url = f"http://{lan_ip}:{PORT}/"

    with socketserver.TCPServer(("0.0.0.0", PORT), QuietHandler) as httpd:
        print("=" * 60)
        print(" RobotAgri4 Dashboard - Server đang chạy")
        print("=" * 60)
        print(f" Trên chính máy này  : {local_url}")
        print(f" Từ máy/điện thoại khác cùng WiFi/LAN : {lan_url}")
        print(" (Nhấn Ctrl+C để dừng server)")
        print("=" * 60)

        threading.Timer(0.7, lambda: webbrowser.open(local_url)).start()

        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\nĐã dừng server.")


if __name__ == "__main__":
    main()