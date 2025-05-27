#!/usr/bin/env python3
"""
client.py  –  Simplified Chat Client with Sequential Consistency

A clean, simple chat interface that maintains message ordering.
"""

from __future__ import annotations
import argparse
import random
import sys
import threading
import time

from features.better_udp_socket import BetterUDPSocket

# Global lock for display coordination
display_lock = threading.Lock()

# --------------------------------------------------------------------------- #
#  CLI
# --------------------------------------------------------------------------- #
_cli = argparse.ArgumentParser(description="Simple UDP chat client")
_cli.add_argument("host", help="server IP / hostname")
_cli.add_argument("-p", "--port", type=int, default=41234, help="server port")
_cli.add_argument("-n", "--name", required=True, help="display name")
args = _cli.parse_args()

if args.name.upper() == "SERVER":
    print("Name 'SERVER' is not allowed.")
    sys.exit(1)

# --------------------------------------------------------------------------- #
#  Connection Setup
# --------------------------------------------------------------------------- #
sock = BetterUDPSocket(timeout=5.0, window_size=4)
# Use more specific port range to avoid conflicts
src_port = random.randint(25000, 35000)

print(f"Connecting to {args.host}:{args.port}...")
try:
    # Add retry mechanism for connection
    max_retries = 3
    for attempt in range(max_retries):
        try:
            sock.connect((args.host, args.port), src_port, args.port)
            print("✓ Connected successfully")
            break
        except Exception as e:
            if attempt == max_retries - 1:
                raise e
            print(f"Connection attempt {attempt + 1} failed, retrying...")
            src_port = random.randint(25000, 35000)  # Try different port
            time.sleep(1)
except Exception as e:
    print(f"Connection failed: {e}")
    sys.exit(1)

# Name exchange
try:
    prompt = sock.receive().decode()
    if prompt != "NAME?":
        print("Protocol error")
        sys.exit(1)
    
    from features.segment import Segment
    name_segment = Segment(src_port, args.port, payload=args.name.encode())
    sock.socket.sendto(name_segment.pack(), (args.host, args.port))
    print(f"✓ Joined as {args.name}")
    
except Exception as e:
    print(f"Failed to join: {e}")
    sys.exit(1)

# --------------------------------------------------------------------------- #
#  Chat Display Functions
# --------------------------------------------------------------------------- #
current_history = []
display_initialized = False
last_content_hash = ""
input_in_progress = False
pending_message = None

def format_message(message):
    """Clean message formatting"""
    if message.startswith("SERVER - "):
        return f"[SYSTEM] {message[9:]}"
    elif " - " in message:
        parts = message.split(" - ", 1)
        if len(parts) == 2:
            username, msg = parts
            return f"{username}: {msg}"
    elif ": " in message:
        parts = message.split(": ", 1)
        if len(parts) == 2:
            username, msg = parts
            return f"{username}: {msg}"
    return message

def display_chat():
    """Simple, clean chat display"""
    global pending_message
    
    if input_in_progress:
        return
    
    # Prepare messages for display
    messages = current_history.copy()
    if pending_message:
        messages.append(f"{args.name}: {pending_message} [sending...]")
    
    # Clear screen and show header
    print("\033[2J\033[H", end="")
    print("=" * 50)
    print(f"  Chat: {args.name} @ {args.host}:{args.port}")
    print(f"  Messages: {len(current_history)}")
    print("=" * 50)
    
    # Show recent messages
    recent = messages[-10:] if len(messages) > 10 else messages
    
    if not recent:
        print("  (No messages yet)\n")
    else:
        for msg in recent:
            formatted = format_message(msg)
            if len(formatted) > 45:
                print(f"  {formatted[:42]}...")
            else:
                print(f"  {formatted}")
        print()
    
    print("=" * 50)
    print("Commands: !refresh (!r) to update, !disconnect to quit")
    print("> ", end="", flush=True)

def heartbeat():
    """Background thread to fetch message history (silent updates)"""
    global current_history, display_initialized, last_content_hash
    
    time.sleep(1)  # Initial delay
    last_successful_fetch = time.time()
    consecutive_failures = 0
    
    while True:
        try:
            # Send heartbeat with error handling
            from features.segment import Segment
            heartbeat_segment = Segment(src_port, args.port, payload=b"<heartbeat>")
            sock.socket.sendto(heartbeat_segment.pack(), (args.host, args.port))
            
            # Get response with timeout handling
            hist_raw = sock.receive()
            last_successful_fetch = time.time()
            consecutive_failures = 0  # Reset failure counter
            
            # Process response
            response_text = hist_raw.decode().strip()
            if response_text:
                lines = [line.strip() for line in response_text.splitlines() 
                        if line.strip() and not line.strip().startswith('<')]
                
                # Update history silently (no automatic display refresh)
                content_hash = hash('\n'.join(lines))
                if content_hash != last_content_hash:
                    with display_lock:
                        current_history = lines.copy()
                        last_content_hash = content_hash
                        display_initialized = True
                        # No automatic display_chat() call - keeps interface static
            
            elif not display_initialized:
                # Initialize empty chat (one-time only)
                with display_lock:
                    current_history = []
                    display_initialized = True
                    display_chat()
                    
        except Exception as e:
            consecutive_failures += 1
            if time.time() - last_successful_fetch > 15 or consecutive_failures > 5:
                print(f"\nConnection lost: {e}")
                sys.exit(0)
        
        # Adaptive sleep based on connection health
        sleep_time = 2 if consecutive_failures == 0 else min(5, 2 + consecutive_failures)
        time.sleep(sleep_time)

# Start heartbeat thread
threading.Thread(target=heartbeat, daemon=True).start()

# --------------------------------------------------------------------------- #
#  Main Chat Loop
# --------------------------------------------------------------------------- #
print("Loading chat room...")
time.sleep(2)

# Wait for initialization
wait_start = time.time()
while not display_initialized and (time.time() - wait_start) < 8:
    time.sleep(0.1)

if not display_initialized:
    with display_lock:
        display_initialized = True
        current_history = []
        display_chat()

# Main input loop
while True:
    input_in_progress = True
    
    try:
        with display_lock:
            line = input().strip()
    except (KeyboardInterrupt, EOFError):
        line = "!disconnect"
    finally:
        input_in_progress = False
    
    if not line:
        print("> ", end="", flush=True)
        continue
    
    if line.startswith("!disconnect"):
        break
    
    # Add refresh command for static interface
    if line.startswith("!refresh") or line.startswith("!r"):
        try:
            # Fetch fresh history from server
            from features.segment import Segment
            hb_segment = Segment(src_port, args.port, payload=b"<heartbeat>")
            sock.socket.sendto(hb_segment.pack(), (args.host, args.port))
            
            # Get updated history
            hist_raw = sock.receive()
            response_text = hist_raw.decode().strip()
            
            if response_text:
                lines = [line.strip() for line in response_text.splitlines() 
                        if line.strip() and not line.strip().startswith('<')]
                with display_lock:
                    current_history = lines.copy()
                    last_content_hash = hash('\n'.join(lines))
                    display_chat()
            else:
                with display_lock:
                    display_chat()
        except Exception as e:
            print(f"Refresh failed: {e}")
            with display_lock:
                display_chat()
        continue
    
    # Show message being sent
    with display_lock:
        pending_message = line
        display_chat()
    
    try:
        # Send message
        from features.segment import Segment
        message_segment = Segment(src_port, args.port, payload=line.encode())
        sock.socket.sendto(message_segment.pack(), (args.host, args.port))
        
        # Get immediate update
        time.sleep(0.1)
        heartbeat_segment = Segment(src_port, args.port, payload=b"<heartbeat>")
        sock.socket.sendto(heartbeat_segment.pack(), (args.host, args.port))
        
        try:
            updated_hist = sock.receive()
            response_text = updated_hist.decode().strip()
            if response_text:
                lines = [line.strip() for line in response_text.splitlines() 
                        if line.strip() and not line.strip().startswith('<')]
                with display_lock:
                    pending_message = None
                    current_history = lines.copy()
                    display_chat()
            else:
                with display_lock:
                    pending_message = None
                    display_chat()
        except Exception:
            with display_lock:
                pending_message = None
                display_chat()
                
    except Exception as e:
        with display_lock:
            pending_message = None
            display_chat()
        print(f"\nFailed to send: {e}")
        print("Connection lost. Exiting...")
        break

sock.close()
print("Disconnected.")
