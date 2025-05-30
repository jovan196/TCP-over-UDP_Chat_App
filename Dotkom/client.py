import tkinter as tk
from tkinter import scrolledtext
import socket
import threading
import json
from datetime import datetime
import time
from features.better_udp_socket import BetterUDPSocket
from server import clients

# CLIENT_NAME = "Udin"
# SERVER_ADDR = ('127.0.0.1', 42234)
# SRC_PORT = 57000
CLIENT_NAME = ""
SERVER_ADDR = ("", 0)
SRC_PORT = 0
DEST_PORT = 42234

lock_socket = threading.Lock()

class ChatClientGUI:
    def __init__(self, root, name, address, port):
        self.CLIENT_NAME = name
        self.SERVER_ADDR = address
        self.SRC_PORT = port

        self.root = root
        self.root.title(f"Chat Client - {self.CLIENT_NAME}")
        self.sock = BetterUDPSocket()

        self.text_area = scrolledtext.ScrolledText(root, wrap=tk.WORD, height=20, state='disabled', font=('Courier', 10))
        self.text_area.pack(padx=10, pady=10, fill=tk.BOTH, expand=True)

        self.entry = tk.Entry(root, font=('Courier', 10))
        self.entry.pack(padx=10, pady=(0, 10), fill=tk.X)
        self.entry.bind("<Return>", self.send_message)

        self.append_message(f"> Connected to {self.SERVER_ADDR[0]}'s chat room ({len(clients)+1} Online Users)")
        
        # Networking
        try:
            self.sock.bind(('0.0.0.0', self.SRC_PORT))
            self.sock.connect(self.SERVER_ADDR, self.SRC_PORT, DEST_PORT)
            self.append_message("[SERVER] Handshake successful.", server=True)

            threading.Thread(target=self.listen_for_messages, daemon=True).start()
            threading.Thread(target=self.heartbeat_sender, daemon=True).start()
        except Exception as e:
            self.append_message(f"[ERROR] {e}", server=True)

    def append_message(self, message, server=False):
        self.text_area.configure(state='normal')
        
        try:
            data = json.loads(message)
            name = data.get("name", "UNKNOWN")
            timestamp = data.get("timestamp", "")
            payload = data.get("payload", "")

            if name == "SERVER":
                formatted = f"{name} [{timestamp}] - {payload}"
                self.text_area.insert(tk.END, formatted + "\n", 'server')
            else:
                formatted = f"{name} [{timestamp}]: {payload}"
                self.text_area.insert(tk.END, formatted + "\n")
        except json.JSONDecodeError:
            if server:
                self.text_area.insert(tk.END, f"-- {message}\n", 'server')
            else:
                self.text_area.insert(tk.END, f"{message}\n")

        self.text_area.configure(state='disabled')
        self.text_area.yview(tk.END)

        self.text_area.tag_config('server', foreground='gray')

    def heartbeat_sender(self):
        while True:
            time.sleep(1)
            payload = {
                "name": self.CLIENT_NAME,
                "timestamp": datetime.now().strftime("%I:%M %p"),
                "type": "heartbeat",
                "payload": "<heartbeat>",
            }
            try:
                self.sock.send(json.dumps(payload).encode())
            except TimeoutError:
                print("kena timeout")
                continue
            except Exception:
                continue

    def listen_for_messages(self):
        while True:
            try:
                msg = self.sock.receive()
                if msg:
                    decoded = msg.decode(errors="ignore").strip()
                    self.append_message(decoded)
            except TimeoutError:
                print("kena timeout")
                continue
            except Exception:
                continue

    def send_message(self, event=None):
        message_text = self.entry.get().strip()
        if not message_text:
            return
        self.entry.delete(0, tk.END)
        if message_text == "!disconnect":
            self.sock.close()
            self.root.quit()
            return
        payload = {
            "name": self.CLIENT_NAME,
            "timestamp": datetime.now().strftime("%I:%M %p"),
            "payload": message_text
        }
        try:
            self.sock.send(json.dumps(payload).encode())
        except Exception as e:
            self.append_message(f"[CLIENT] Error sending: {e}", server=True)

class Initialize:
    def __init__(self, master):
        self.master = master
        self.master.title("Connect to Chat Server")

        tk.Label(master, text="Your Name:").pack(pady=(10, 0))
        self.name_entry = tk.Entry(master)
        self.name_entry.pack(padx=10)

        tk.Label(master, text="Server IP:").pack(pady=(10, 0))
        self.ip_entry = tk.Entry(master)
        self.ip_entry.insert(0, "127.0.0.1")
        self.ip_entry.pack(padx=10)

        tk.Label(master, text="Source Port:").pack(pady=(10, 0))
        self.port_entry = tk.Entry(master)
        self.port_entry.insert(0, "57000")
        self.port_entry.pack(padx=10)

        tk.Button(master, text="Connect", command=self.connect).pack(pady=10)

    def connect(self):
        name = self.name_entry.get().strip() or "Anonymous"
        ip = self.ip_entry.get().strip() or "127.0.0.1"
        address = (ip, DEST_PORT)
        try:
            port = int(self.port_entry.get())
        except ValueError:
            port = 57000

        self.master.destroy()

        chat_root = tk.Tk()
        ChatClientGUI(chat_root, name, address, port)
        chat_root.mainloop()

def main():
    setup_root = tk.Tk()
    Initialize(setup_root)
    setup_root.mainloop()

if __name__ == '__main__':
    main()
