import socket  # noqa: F401
import selectors

#1 Initialize the best selector for the current OS
sel = selectors.DefaultSelector()

def parse_resp(data: bytes) -> list[bytes]:
    args = []
    i = data.find(b"\r\n")+2
    while i <len(data):
        if data[i : i + 1] == b"$":
            crlf = data.find(b"\r\n", i)
            str_len = int(data[i + 1 : crlf])
            start = crlf + 2
            args.append(data[start : start + str_len])
            i = start + str_len + 2
        else:
            break
    return args

def accept_connection(server_socket):
    connection, address = server_socket.accept()
    print(f"Accepted connection from {address}")
    connection.setblocking(False)
    sel.register(connection, selectors.EVENT_READ, data="client")


def service_connection(key, mask):
    connection = key.fileobj
    try:
        data = connection.recv(1024)
        
        if data:
            args = parse_resp(data)
            if not args:
                connection.sendall(b"-Error: No command received\r\n")
                return
            command = args[0].upper()
            if command == b"PING":
                connection.sendall(b"+PONG\r\n")
            elif command == b"ECHO" and len(args) > 1:
                msg = args[1]
                connection.sendall(f"${len(msg)}\r\n".encode() + msg + b"\r\n")
            elif command == b"SET" and len(args) > 2:
                # Here you would normally store the key-value pair in a database or in-memory store
                connection.sendall(b"+OK\r\n")
            elif command == b"GET" and len(args) > 1:
                if len(args) <=2 :
                    # Here you would normally retrieve the value from a database or in-memory store
                    connection.sendall(b"$-1\r\n")  # Simulating a key not found
                else:
                    connection.sendall(f"${len(args[2])}\r\n".encode() + args[2] + b"\r\n")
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
