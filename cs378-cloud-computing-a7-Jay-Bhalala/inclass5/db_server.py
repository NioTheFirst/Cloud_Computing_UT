# server.py
import socket
import random
import sys

sibling_servers = []

def start_server(host='localhost', port=5001):

    mystorage ={}

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.bind((host, port))
        server_socket.listen(1)
        print(f"Server listening on {host}:{port}")

        flag = True 

        while(flag):
            conn, addr = server_socket.accept()
            with conn:
                print(f"Connected by {addr}")
                data = conn.recv(1024)
                if data:
                    response = f"Server received: {data.decode()}"
                    print(response)
                    # conn.sendall(response.encode())
                data_list = str(data.decode()).split(",")
                print(data_list)

                if data_list[1] == "down":
                    flag = False 
                
                if(data_list[0]=="put"):
                    # check for existing data and update if necessary
                    updated = False
                    """if data_list[1] in mystorage:
                        print(f"Updating data for key: {data_list[1]}")
                        updated = False
                    else:
                        updated = False
                        for server in sibling_servers:
                            host_port = server.split(":")
                            host = host_port[0]
                            port = int(host_port[1])
                            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sibling_socket:
                                try:
                                    print(f"Checking sibling server {server} for existing key..."   )
                                    sibling_socket.connect((host, port))
                                    get_request = f"_get,{data_list[1]}"
                                    sibling_socket.sendall(get_request.encode())
                                    response = sibling_socket.recv(1024)
                                    if response:
                                        #print(f"Key already exists on sibling server {server}. Aborting put operation.")
                                        #conn.sendall("Key already exists on sibling server. Put operation aborted.".encode())
                                        # Replace it
                                        put_request = f"_put,{data_list[1]},{data_list[2]}"
                                        sibling_socket.sendall(put_request.encode())
                                        response = sibling_socket.recv(1024)
                                        print(f"Updated data on sibling server {server}: {response.decode()}")
                                        updated = True
                                        conn.sendall("Data Updated!".encode())
                                        break
                                except Exception as e:
                                    print(f"Could not connect to sibling server {server}: {e}")
                    """
                    if not updated:
                        # Choose a random place to store the data
                        r = random.randint(0, len(sibling_servers))
                        if r == len(sibling_servers):
                            print("Storing data locally.")
                            mystorage[data_list[1]] = data_list[2]
                            #conn.sendall("Data Received!".encode())
                        else:
                            server = sibling_servers[r]
                            host_port = server.split(":")
                            host = host_port[0]
                            port = int(host_port[1])
                            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sibling_socket:
                                try:
                                    print(f"Storing data on sibling server {server}.")
                                    sibling_socket.connect((host, port))
                                    put_request = f"_put,{data_list[1]},{data_list[2]}"
                                    sibling_socket.sendall(put_request.encode())
                                    response = sibling_socket.recv(1024)
                                    print(f"Stored data on sibling server {server}: {response.decode()}")
                                    conn.sendall("Data Stored on Sibling Server!".encode())
                                except Exception as e:
                                    print(f"Could not connect to sibling server {server}: {e}")
                                    print("Storing data locally due to sibling server failure.")

                       # mystorage[data_list[1]] = data_list[2]
                        conn.sendall("Data Received!".encode())

                if(data_list[0]=="remove"):
                    if data_list[1] in mystorage:
                        del mystorage[data_list[1]]
                        conn.sendall("Data Removed!".encode())
                    else:
                        # if data not found locally, check sibling servers
                        print("data not found locally, checking sibling servers")
                        for server in sibling_servers:
                            host_port = server.split(":")
                            host = host_port[0]
                            port = int(host_port[1])
                            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sibling_socket:
                                try:
                                    sibling_socket.connect((host, port))
                                    remove_request = f"_remove,{data_list[1]}"
                                    sibling_socket.sendall(remove_request.encode())
                                    response = sibling_socket.recv(1024)
                                    if response.decode() == "Data Removed!":
                                        print(f"Removed data from sibling server {server}")
                                        conn.sendall("Data Removed!".encode())
                                        break
                                except Exception as e:
                                    print(f"Could not connect to sibling server {server}: {e}")

                if(data_list[0]=="get"):
                    # if data not found locally, check sibling servers
                    if data_list[1] not in mystorage:
                        print("data not found locally, checking sibling servers")
                        for server in sibling_servers:
                            host_port = server.split(":")
                            host = host_port[0]
                            port = int(host_port[1])
                            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sibling_socket:
                                try:
                                    sibling_socket.connect((host, port))
                                    get_request = f"_get,{data_list[1]}"
                                    sibling_socket.sendall(get_request.encode())
                                    response = sibling_socket.recv(1024)
                                    if response:
                                        print(f"Found data from sibling server {server}: {response.decode()}")
                                        conn.sendall(response)
                                        break
                                except Exception as e:
                                    print(f"Could not connect to sibling server {server}: {e}")
                    else:
                        print("found data: ", str(mystorage.get(data_list[1])))
                        conn.sendall(str(mystorage.get(data_list[1])).encode())

                # Server private commands
                if data_list[0] == "_get":
                    #Raw get, do not check sibling servers
                    key = data_list[1]
                    print("Performing raw get for key: ", key)
                    if key in mystorage:
                        conn.sendall(str(mystorage.get(key)).encode())
                    else:
                        conn.sendall("".encode())

                if data_list[0] == "_put":
                    key = data_list[1]
                    value = data_list[2]
                    mystorage[key] = value
                    conn.sendall("Data Received!".encode())

                if data_list[0] == "_remove":
                    key = data_list[1]
                    if key in mystorage:
                        del mystorage[key]
                        conn.sendall("Data Removed!".encode())
                    else:
                        conn.sendall("Key not found.".encode())

if __name__ == "__main__":
    print("Server is: ", sys.argv[1])
    print("Server port is: ", int(sys.argv[2]))
    # Variable number of sibling servers
    print("Num of sibling servers is: ", len(sys.argv) - 3)
    for i in range(3, len(sys.argv)):
        sibling_servers.append(sys.argv[1] + ":" + sys.argv[i])
    print("Sibling servers are: ", sibling_servers)
    start_server(sys.argv[1], int(sys.argv[2]))


    
