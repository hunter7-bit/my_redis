import socket  # noqa: F401
import selectors

#1 Initialize the best selector for the current OS
sel = selectors.DefaultSelector()

def accept_connection(server_socket):
    connection, address = server_socket.accept()
    print(f"Accepted connection from {address}")
    connection.setblocking(False)
    sel.register(connection, selectors.EVENT_READ, data="client")


def service_connection(key, mask):
    connection = key.fileobj
    try:
        data = connection.recv(1024)
        length = len(data)
        if data:
            connection.sendall(f"${length}\r\n".encode() + data + b"\r\n")
        else:
            sel.unregister(connection)
            connection.close()
    except Exception as e:
        print(f"Error servicing connection: {e}")
        sel.unregister(connection)
        connection.close()


def main():
    # You can use print statements as follows for debugging, they'll be visible when running tests.
    print("Logs from your program will appear here!")

    
    
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    server_socket.setblocking(False)
    sel.register(server_socket, selectors.EVENT_READ, data=None)

    try:
        while True:
            events = sel.select(timeout=None)
            for key, mask in events:
                if key.data is None:
                    accept_connection(key.fileobj)
                else:
                    service_connection(key, mask)
    finally:
        sel.close()


if __name__ == "__main__":
    main()
