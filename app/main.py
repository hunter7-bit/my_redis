"""Lightweight, single-threaded Redis server implementation.

Handles concurrent client connections using OS-level I/O multiplexing
(`selectors`) with non-blocking TCP sockets. Implements a subset of the
RESP2 (REdis Serialization Protocol) wire format and supports `PING`,
`ECHO`, `SET` (with `EX`/`PX` TTL options), and `GET`.

Architecture notes:
    - Concurrency: Single-threaded event loop; all command handlers run
      synchronously and must remain fast to avoid stalling other clients.
    - Storage: In-memory dictionaries for key-value pairs and per-key
      expiration deadlines (stored in Unix epoch milliseconds).
    - Expiration: Enforced lazily on read (`GET`); expired keys that are
      never read again are not actively evicted yet.
"""

import socket  # noqa: F401
import selectors
import time

# OS-optimal I/O multiplexer (e.g., epoll on Linux, kqueue on macOS).
sel = selectors.DefaultSelector()

# Primary in-memory keyspace mapping raw byte keys to raw byte values.
store: dict[bytes, bytes] = {}

# Expiration table mapping keys to absolute deadlines in Unix epoch milliseconds.
# Keys without an explicit TTL default to `float("inf")` (never expires).
exp: dict[bytes, float] = {}


def parse_resp(data: bytes) -> list[bytes]:
    """Parse a RESP2 array of bulk strings into a list of byte arguments.

    Expected wire format:
        *<num_elements>\r\n$<len_1>\r\n<arg_1>\r\n$<len_2>\r\n<arg_2>\r\n...

    Uses length-prefixed slicing rather than splitting on CRLF so payloads
    containing embedded `\r\n` sequences remain binary-safe.

    Args:
        data: Raw bytes received from a client socket.

    Returns:
        Ordered list of decoded command arguments as raw `bytes`
        (e.g., `[b"SET", b"foo", b"bar"]`).

    Note:
        Assumes a single, complete RESP command per `recv()` buffer.
        Pipelined commands and fragmented TCP reads are not buffered yet.
    """
    args = []

    # Skip the leading array header (*<count>\r\n); +2 advances past CRLF.
    i = data.find(b"\r\n") + 2

    while i < len(data):
        # Slice a 1-byte range instead of indexing (`data[i]` yields an int).
        if data[i : i + 1] == b"$":
            crlf = data.find(b"\r\n", i)
            str_len = int(data[i + 1 : crlf])

            start = crlf + 2
            args.append(data[start : start + str_len])

            # Advance cursor past the payload and its trailing CRLF delimiter.
            i = start + str_len + 2
        else:
            break

    return args


def accept_connection(server_socket: socket.socket) -> None:
    """Accept an incoming client TCP connection and register it for read events.

    Configures the accepted socket as non-blocking so `service_connection`
    never stalls the main event loop waiting on a slow client.

    Args:
        server_socket: The listening server socket that triggered a read event.
    """
    connection, address = server_socket.accept()
    print(f"Accepted connection from {address}")
    connection.setblocking(False)

    # Tag client sockets with `data="client"` to distinguish them from the
    # listening socket (`data=None`) during event dispatch.
    sel.register(connection, selectors.EVENT_READ, data="client")


def service_connection(key: selectors.SelectorKey, mask: int) -> None:
    """Read, dispatch, and respond to a single command on a ready client socket.

    Unregisters and closes the socket cleanly when the client disconnects
    (EOF) or raises an unexpected socket/parsing error.

    Args:
        key: SelectorKey associated with the ready client socket.
        mask: Bitmask of I/O events currently ready on the socket.
    """
    connection = key.fileobj
    try:
        data = connection.recv(1024)

        if data:
            args = parse_resp(data)
            if not args:
                connection.sendall(b"-Error: No command received\r\n")
                return

            # Redis commands are case-insensitive; normalise before dispatch.
            command = args[0].upper()

            if command == b"PING":
                connection.sendall(b"+PONG\r\n")

            elif command == b"ECHO" and len(args) > 1:
                msg = args[1]
                connection.sendall(f"${len(msg)}\r\n".encode() + msg + b"\r\n")

            elif command == b"SET" and len(args) > 2:
                store[args[1]] = args[2]

                # Parse optional trailing TTL flags: EX (seconds) or PX (milliseconds).
                if len(args) > 3 and args[-2].upper() == b"EX":
                    exp[args[1]] = int(time.time() * 1000) + int(args[-1]) * 1000
                elif len(args) > 3 and args[-2].upper() == b"PX":
                    exp[args[1]] = int(time.time() * 1000) + int(args[-1])

                # Ensure every stored key has a numeric deadline for GET comparisons.
                exp[args[1]] = exp.get(args[1], float("inf"))
                connection.sendall(b"+OK\r\n")

            elif command == b"GET" and len(args) > 1:
                # Lazy expiration: return the value only if the key exists and
                # its deadline has not elapsed; otherwise evict and return nil.
                if args[1] in store and (args[1] not in exp or time.time() * 1000 < exp[args[1]]):
                    connection.sendall(
                        f"${len(store[args[1]])}\r\n".encode() + store[args[1]] + b"\r\n"
                    )
                else:
                    store.pop(args[1], None)
                    exp.pop(args[1], None)
                    connection.sendall(b"$-1\r\n")

        else:
            # Empty read signals TCP EOF (client closed the connection).
            sel.unregister(connection)
            connection.close()

    except Exception as e:
        print(f"Error servicing connection: {e}")
        sel.unregister(connection)
        connection.close()


def main() -> None:
    """Bind the server socket and run the main I/O event loop indefinitely.

    Listens on `localhost:6379` with `SO_REUSEPORT` enabled for quick restarts.
    Guarantees selector cleanup on exit.
    """
    print("Logs from your program will appear here!")

    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    server_socket.setblocking(False)

    # `data=None` acts as a sentinel identifying the listening socket.
    sel.register(server_socket, selectors.EVENT_READ, data=None)

    try:
        while True:
            # Block until at least one registered socket is ready for I/O.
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