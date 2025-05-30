import tkinter as tk
from tkinter import ttk
from tkinter import messagebox, scrolledtext
import threading
import json
import time
from datetime import datetime
import os
from features.better_udp_socket import BetterUDPSocket
import speech_recognition as sr

DEST_PORT = 42234

class ChatClientGUI:
    def __init__(self, root, name, server_ip, client_port):
        self.root = root
        self.root.configure(bg='#1e1e1e') 
        self.root.title(f"Chatroom - {name}")
        self.CLIENT_NAME = name
        self.SERVER_ADDR = (server_ip, DEST_PORT)
        self.SRC_PORT = client_port
        self.sock = BetterUDPSocket()
        self.running = True

        self.placeholder = "Message here bro"
        self.setup_ui()

        try:
            self.sock.bind(("0.0.0.0", self.SRC_PORT))
            self.sock.connect(self.SERVER_ADDR, self.SRC_PORT, DEST_PORT)
            self.print_message(f"[CLIENT] Handshake successful. Connected as '{name}'.", server=True)
        except Exception as e:
            messagebox.showerror("Connection Failed", str(e))
            self.root.destroy()
            return

        threading.Thread(target=self.listen_for_messages, daemon=True).start()
        threading.Thread(target=self.heartbeat_sender, daemon=True).start()

        self.root.protocol("WM_DELETE_WINDOW", self.on_close)

    def setup_ui(self):
        self.chat_display = scrolledtext.ScrolledText(self.root, state='disabled', wrap=tk.WORD, height=20, bg='#212121', fg='#B0E0E6')
        self.chat_display.pack(padx=10, pady=10, fill=tk.BOTH, expand=True)

        entry_frame = tk.Frame(self.root, bg='#303030')
        entry_frame.pack(padx=10, pady=(0, 10), fill=tk.X)

        self.entry = tk.Entry(entry_frame, fg='#C0C0C0', bg='#303030', insertbackground='#B0E0E6')
        self.entry.insert(0, self.placeholder)
        self.entry.pack(side=tk.LEFT, fill=tk.X, expand=True)

        self.entry.bind("<FocusIn>", self.clear_placeholder)
        self.entry.bind("<FocusOut>", self.add_placeholder)
        self.entry.bind("<Return>", self.send_message)

        self.is_recording = False
        self.recognizer = sr.Recognizer()
        self.microphone = sr.Microphone()

        self.record_btn = tk.Button(entry_frame, text="🎤", width=3, command=self.toggle_recording)
        self.record_btn.pack(side=tk.RIGHT)

    def clear_placeholder(self, event):
        if self.entry.get() == self.placeholder:
            self.entry.delete(0, tk.END)
            self.entry.config(fg='#B0E0E6')

    def add_placeholder(self, event):
        if not self.entry.get():
            self.entry.insert(0, self.placeholder)
            self.entry.config(fg='#C0C0C0')


    def toggle_recording(self):
        if self.is_recording:
            self.is_recording = False
            self.record_btn.config(relief=tk.RAISED, text="🎤")
        else:
            self.is_recording = True
            self.record_btn.config(relief=tk.SUNKEN, text="⏹️")
            threading.Thread(target=self.record_voice, daemon=True).start()

    def record_voice(self):
        with self.microphone as source:
            self.print_message("[CLIENT] Listening...", server=True)
            self.recognizer.adjust_for_ambient_noise(source)
            try:
                audio = self.recognizer.listen(source, timeout=5)
                text = self.recognizer.recognize_google(audio)
                self.entry.delete(0, tk.END)
                self.entry.insert(0, text)
                self.clear_placeholder(None)
            except sr.WaitTimeoutError:
                self.print_message("[CLIENT] Listening timed out.", server=True)
            except sr.UnknownValueError:
                self.print_message("[CLIENT] Could not understand audio.", server=True)
            except sr.RequestError as e:
                self.print_message(f"[CLIENT] Speech service error: {e}", server=True)
            finally:
                self.is_recording = False
                self.record_btn.config(relief=tk.RAISED, text="🎤")

    def print_message(self, message, server=False):
        self.chat_display.configure(state='normal')
        self.chat_display.insert(tk.END, message + '\n')
        if server:
            self.chat_display.tag_add('server', 'end-2l', 'end-1l')
            self.chat_display.tag_config('server', foreground='gray')
        self.chat_display.configure(state='disabled')
        self.chat_display.yview(tk.END)

    def send_message(self, event=None):
        message = self.entry.get().strip()
        self.entry.delete(0, tk.END)

        if not message:
            return

        if message == "!disconnect":
            payload = self.create_json_payload(self.CLIENT_NAME, "disconnect", "")
            self.sock.send(payload.encode())
            self.sock.close()
            self.root.quit()
            os._exit(0)
            return

        if message.startswith("!change "):
            new_name = message.split(" ", 1)[1]
            if new_name:
                self.CLIENT_NAME = new_name
                self.print_message(f"[CLIENT] Changed name to {new_name}.", server=True)
            return

        if message.startswith("!kill "):
            password = message.split(" ", 1)[1]
            payload = self.create_json_payload(self.CLIENT_NAME, "kill_server", password)
            self.sock.send(payload.encode())
            return

        payload = self.create_json_payload(self.CLIENT_NAME, "message", message)
        self.sock.send(payload.encode())

    def create_json_payload(self, name, msg_type, payload):
        return json.dumps({
            "name": name,
            "type": msg_type,
            "payload": payload,
        })

    def heartbeat_sender(self):
        while self.running:
            time.sleep(1)
            payload = self.create_json_payload(self.CLIENT_NAME, "heartbeat", "")
            try:
                self.sock.send(payload.encode())
            except:
                continue

    def listen_for_messages(self):
        while self.running:
            time.sleep(0.1)

            try:
                msg = self.sock.receive()
                if not msg:
                    continue
                
                msg_json = json.loads(msg.decode().strip())
                name = msg_json.get("name")
                msg_type = msg_json.get("type")
                timestamp = msg_json.get("timestamp", datetime.now().strftime("%I:%M %p"))
                payload = msg_json.get("payload")

                if msg_type == "terminate_connection":
                    self.print_message("[CLIENT] Server disconnected you!", server=True)
                    self.sock.close()
                    self.root.quit()
                    time.sleep(3)
                    os._exit(0)
                    return

                elif msg_type == "terminate_afk":
                    self.print_message("[CLIENT] You were AFK too long!", server=True)
                    self.sock.close()
                    self.root.quit()
                    time.sleep(3)
                    os._exit(0)
                    return

                else:
                    formatted = f"{name} [{timestamp}]: {payload}"
                    self.print_message(formatted)

            except Exception as e:
                continue

    def on_close(self):
        try:
            payload = self.create_json_payload(self.CLIENT_NAME, "disconnect", "")
            self.sock.send(payload.encode())
        except:
            pass
        self.running = False
        self.sock.close()
        self.root.quit()


class InitWindow:
    def __init__(self):
        self.window = tk.Tk()
        self.window.title("Connect to Chat")

        tk.Label(self.window, text="Your Name:").pack()
        self.name_entry = tk.Entry(self.window)
        self.name_entry.pack()

        tk.Label(self.window, text="Server IP:").pack()
        self.ip_entry = tk.Entry(self.window)
        self.ip_entry.insert(0, "127.0.0.1")
        self.ip_entry.pack()

        tk.Label(self.window, text="Your Port:").pack()
        self.port_entry = tk.Entry(self.window)
        self.port_entry.insert(0, "50000")
        self.port_entry.pack()

        tk.Button(self.window, text="Connect", command=self.connect).pack(pady=10)
        self.window.mainloop()

    def connect(self):
        name = self.name_entry.get().strip()
        ip = self.ip_entry.get().strip() or "127.0.0.1"
        try:
            port = int(self.port_entry.get())
        except ValueError:
            messagebox.showerror("Invalid Port", "Port must be a number.")
            return

        if not name:
            messagebox.showerror("Missing Name", "Please enter your name.")
            return

        self.window.destroy()
        root = tk.Tk()
        ChatClientGUI(root, name, ip, port)
        root.mainloop()


if __name__ == "__main__":
    InitWindow()
