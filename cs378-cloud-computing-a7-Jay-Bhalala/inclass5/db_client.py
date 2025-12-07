# client.py
import socket
import sys

def start_client(host='localhost', port=5001, message='Hello, Server!'):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client_socket:
        client_socket.connect((host, port))
        client_socket.sendall(message.encode())
        response = client_socket.recv(1024)
        print(f"Client received: {response.decode()}")

if __name__ == "__main__":
    start_client(sys.argv[1], int(sys.argv[2]), sys.argv[3])


    
