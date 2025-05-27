# import socket  # Added import for socket module
# import threading
# import sys
# import json
# from datetime import datetime
# from features.better_udp_socket import BetterUDPSocket

# CLIENT_NAME = "Teonardi"  
# SERVER_ADDR = ('127.0.0.1', 42234)
# SRC_PORT = 57000
# DEST_PORT = 42234

# def clear_last_input_line():
#     # Move cursor up and clear the line
#     sys.stdout.write('\x1b[1A')  # Move cursor up one line
#     sys.stdout.write('\x1b[2K')  # Clear the entire line
#     sys.stdout.flush()

# def listen_for_messages(sock):
#     while True:
#         try:
#             # Call receive() to get broadcast messages from the server
#             msg = sock.receive()
#             decoded = msg.decode()
#             if len(decoded) > 1:
#                 print(decoded)
#         except Exception as e:
#             print("[CLIENT] Listener error:", e)
#             break

# def main():
#     sock = BetterUDPSocket()
#     sock.bind(('0.0.0.0', SRC_PORT))
#     print("[CLIENT] Starting handshake...")
#     try:
#         initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
#         print("[CLIENT] Handshake success, seq:", initial_seq_num)
#     except RuntimeError as e:
#         print("[CLIENT] Handshake failed:", e)
#         return

#     listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
#     listener_thread.start()

#     while True:
#         try:
#             message_text = input()
#             clear_last_input_line()
            
#             # Create a structured payload as a JSON object
#             formatted_payload = {
#                 "name": CLIENT_NAME,
#                 "timestamp": datetime.now().strftime("%I:%M %p"),
#                 "payload": message_text
#             }
#             json_payload = json.dumps(formatted_payload)
#             sock.send(json_payload.encode())
#         except Exception as e:
#             print("[CLIENT] Error:", e)
#             break

#     sock.close()

# if __name__ == '__main__':
#     main()