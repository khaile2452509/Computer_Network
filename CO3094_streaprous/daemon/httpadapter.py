#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
daemon.httpadapter
~~~~~~~~~~~~~~~~~

This module provides a http adapter object to manage and persist 
http settings (headers, bodies). The adapter supports both
raw URL paths and RESTful route definitions, and integrates with
Request and Response objects to handle client-server communication.
"""

from .request import Request
from .response import Response
from .dictionary import CaseInsensitiveDict

import asyncio
import inspect
import time

# Import streaprous raw connection functions
from streaprous_socket.streaprous_raw_connection import (
    run_conn_recv,
    run_conn_send,
    close_connection
)

# Additions for the chat gateway
from streaprous_socket.streaprous_raw_connection import (
    run_conn_recv_ordered,
    run_conn_send_all,
    close_connection_graceful,
    log_tcp
)

MAX_REQUEST_SIZE = 64 * 1024
READ_TIMEOUT = 30.0
KEEP_ALIVE_TIMEOUT = 15.0  # Must match "Keep-Alive: timeout=" in Response.build_hook_response.

class HttpAdapter:
    """
    A mutable :class:`HTTP adapter <HTTP adapter>` for managing client connections
    and routing requests.

    The `HttpAdapter` class encapsulates the logic for receiving HTTP requests,
    dispatching them to appropriate route handlers, and constructing responses.
    It supports RESTful routing via hooks and integrates with :class:`Request <Request>` 
    and :class:`Response <Response>` objects for full request lifecycle management.

    Attributes:
        ip (str): IP address of the client.
        port (int): Port number of the client.
        conn (socket): Active socket connection.
        connaddr (tuple): Address of the connected client.
        routes (dict): Mapping of route paths to handler functions.
        request (Request): Request object for parsing incoming data.
        response (Response): Response object for building and sending replies.
        conn_info (conn_struct): streaprous connection info for raw socket.
        raw_socket (socket): Raw socket for streaprous communication.
    """

    __attrs__ = [
        "ip",
        "port",
        "conn",
        "connaddr",
        "routes",
        "request",
        "response",
        "conn_info",
        "raw_socket",
    ]

    def __init__(self, ip, port, conn, connaddr, routes):
        """
        Initialize a new HttpAdapter instance.

        :param ip (str): IP address of the client.
        :param port (int): Port number of the client.
        :param conn (socket): Active socket connection.
        :param connaddr (tuple): Address of the connected client.
        :param routes (dict): Mapping of route paths to handler functions.
        """

        #: IP address.
        self.ip = ip
        #: Port.
        self.port = port
        #: Connection
        self.conn = conn
        #: Conndection address
        self.connaddr = connaddr
        #: Routes
        self.routes = routes
        #: Request
        self.request = Request()
        #: Response
        self.response = Response()
        #: streaprous connection info
        self.conn_info = None
        #: raw socket for streaprous communication
        self.raw_socket = None

    def handle_client(self, conn, addr, routes):
        """
        Handle an incoming client connection.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.

        :param conn (socket): The client socket connection.
        :param addr (tuple): The client's address.
        :param routes (dict): The route mapping for dispatching requests.
        """

        # Connection handler.
        self.conn = conn
        # Connection address.
        self.connaddr = addr
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        # Handle the request
        msg = conn.recv(1024).decode()
        req.prepare(msg, routes)
        print("[HttpAdapter] Invoke handle_client connection {}".format(addr))

        # Handle request hook
        response = b""
        try:
            if req.hook:
                result = req.hook(headers=req.headers, body=req.body)
                if inspect.iscoroutine(result):
                    result = asyncio.run(result)
                response = resp.build_hook_response(result)
            else:
                # Build response
                response = resp.build_response(req)
        except Exception as e:
            print("[HttpAdapter] Error building response: {}".format(e))
            response = b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"

        #print("[HttpAdapter] Response content {}".format(response))
        conn.sendall(response)
        conn.close()

    def handle_client_raw(self, raw_socket, conn_info, routes):
        """
        Handle an incoming client connection using streaprous raw connection.

        This method reads the request from the raw socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client using raw sockets.

        :param raw_socket (socket): The raw socket for communication.
        :param conn_info (conn_struct): The connection info for the client.
        :param routes (dict): The route mapping for dispatching requests.
        """
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        print("[HttpAdapter] Invoke handle_client_raw for {}:{}".format(conn_info.client_ip, conn_info.client_port))

        # Receive data using streaprous raw connection
        data = run_conn_recv(raw_socket, conn_info)
        
        if not data:
            print("[HttpAdapter] No data received or connection closed")
            return

        # Prepare request
        msg = data.decode("utf-8")
        req.prepare(msg, routes)
        
        # Handle request hook
        if req.hook:
            result = req.hook(headers=req.headers, body=req.body)
            if inspect.iscoroutine(result):
                result = asyncio.run(result)
            response = resp.build_hook_response(result)
        else:
            # Build response - returns bytes
            response = resp.build_response(req)

        # Send response using streaprous raw connection
        response = response if isinstance(response, bytes) else response.encode("utf-8")
        print(f"[HttpAdapter] HTTP Response ({len(response)} bytes): {response[:200]}")
        run_conn_send_all(raw_socket, conn_info, response)

        # Wait longer to ensure response is transmitted, client processes it, and sends ACK
        import time
        time.sleep(5.0)

        # Close connection with FIN packet
        close_connection_graceful(raw_socket, conn_info)

    def handle_client_raw_reliable(self, raw_socket, conn_info, routes):
        """
        Handle HTTP requests over one raw connection, for the chat gateway.

        Unlike handle_client_raw, it reads a request that spans several segments, sends
        the response reliably in segments, answers routes with a status code and cookies,
        and keeps the connection open (HTTP/1.1 keep-alive) for the next request, so the
        page's polling does not need a new 3-way handshake every time. The connection is
        closed when the client closes it, asks for "Connection: close", gets a static file,
        or stays idle for KEEP_ALIVE_TIMEOUT.

        :param raw_socket (socket): The raw socket for communication.
        :param conn_info (conn_struct): The connection info for the client.
        :param routes (dict): The route mapping for dispatching requests.
        """
        leftover = b""
        timeout = READ_TIMEOUT
        served = 0
        try:
            while True:
                data, leftover = self.read_request_raw(raw_socket, conn_info, leftover, timeout)
                if not data:
                    log_tcp(conn_info, "HTTP close", f"after {served} requests: client closed or idle {timeout:.0f}s")
                    break
                reply, keep_alive = self.build_reply(data, routes)
                served += 1
                log_tcp(conn_info, "HTTP request", "#{} {} -> {} ({})".format(
                    served, data.split(b"\r\n", 1)[0].decode("utf-8", errors="replace"),
                    reply.split(b"\r\n", 1)[0].decode("utf-8", errors="replace"),
                    "keep-alive" if keep_alive else "close"))
                if run_conn_send_all(raw_socket, conn_info, reply) < 0 or not keep_alive:
                    break
                timeout = KEEP_ALIVE_TIMEOUT
        except Exception as e:
            print("[HttpAdapter] {}:{} failed: {}".format(conn_info.client_ip, conn_info.client_port, e))
        finally:
            close_connection_graceful(raw_socket, conn_info)

    def read_request_raw(self, raw_socket, conn_info, data=b"", timeout=READ_TIMEOUT):
        """
        Read a whole HTTP request, which may span several TCP segments.

        :param data (bytes): bytes already received after the previous request.
        :param timeout (float): seconds to wait for each segment.
        :rtype tuple: (request, leftover bytes of the next request); the request is empty
                      bytes if the client closed, went silent or sent too much.
        """
        while len(data) <= MAX_REQUEST_SIZE:
            header_end = data.find(b"\r\n\r\n")
            if header_end >= 0:
                headers = self.request.prepare_headers(data[:header_end].decode("utf-8", errors="replace"))
                try:
                    end = header_end + 4 + int(headers.get("content-length", 0))
                except ValueError:
                    return b"", b""
                if len(data) >= end:
                    return data[:end], data[end:]

            segment = run_conn_recv_ordered(raw_socket, conn_info, timeout=timeout)
            if not segment:
                return b"", b""
            data += segment
        return b"", b""

    def build_reply(self, data, routes):
        """
        Parse the request with the Request helpers, then run the route or serve a file.
        Request.prepare is not used because it prints the whole request, passwords included.

        :rtype tuple: (complete HTTP response, whether to keep the connection open).
        """
        req = Request()
        resp = Response()
        text = data.decode("utf-8", errors="replace")
        request_line = req.extract_request_line(text)
        if len(request_line) != 3:  # extract_request_line returns (None, None) on a bad line.
            return resp.build_hook_response((400, "Bad Request", b"", {})), False
        req.method, path, req.version = request_line
        req.path = path.split("?", 1)[0] or "/"  # Routes and files are matched without the query.
        if req.path == "/":
            req.path = "/index.html"
        raw_headers, req.body = req.fetch_headers_body(text)
        req.headers = req.prepare_headers(raw_headers)

        hook = routes.get((req.method, req.path))
        if hook is not None:
            result = hook(headers=req.headers, body=req.body)
            if inspect.iscoroutine(result):
                result = asyncio.run(result)
            # HTTP/1.1 keeps the connection unless the client asks to close it.
            keep_alive = (req.version == "HTTP/1.1"
                          and req.headers.get("connection", "").lower() != "close")
            return resp.build_hook_response(result, keep_alive), keep_alive

        # Static files use the framework's Response, which always sends "Connection: close".
        if ".." in req.path.split("/"):  # Block path traversal such as GET /../../etc/passwd.
            return resp.build_notfound(), False
        return resp.build_response(req), False

    async def handle_client_coroutine(self, reader, writer):
        """
        Handle an incoming client connection using stream reader writer asynchronously.

        This method reads the request from the socket, prepares the request object,
        invokes the appropriate route handler if available, builds the response,
        and sends it back to the client.

        :param conn (socket): The client socket connection.
        :param addr (tuple): The client's address.
        :param routes (dict): The route mapping for dispatching requests.
        """
        # Request handler
        req = self.request
        # Response handler
        resp = self.response

        print("[HttpAdapter] Invoke handle_client_coroutine connection {})".format(addr))
        addr = writer.get_extra_info("peername")

        # TODO Handle the request asynchronously
        msg = await reader.read(1024)


        req.prepare(msg.decode("utf-8"), routes={})

        # Handle request hook
        if req.hook:
            #
            # TODO: handle for App hook here
            #
            response = ""

        # Build response
        #print("[HttpAdapter] Start **ASYNC** build_response with type {}".format(type(req)))
        response = resp.build_response(req)

        # Send all the response asynchronously
        writer.write(response)
        await writer.drain()

    @property
    def extract_cookies(self, req, resp):
        """
        Build cookies from the :class:`Request <Request>` headers.

        :param req:(Request) The :class:`Request <Request>` object.
        :param resp: (Response) The res:class:`Response <Response>` object.
        :rtype: cookies - A dictionary of cookie key-value pairs.
        """
        cookies = {}
        for header in headers:
            if header.startswith("Cookie:"):
                cookie_str = header.split(":", 1)[1].strip()
                for pair in cookie_str.split(";"):
                    key, value = pair.strip().split("=")
                    cookies[key] = value
        return cookies

    def build_response(self, req, resp):
        """Builds a :class:`Response <Response>` object 

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The  response object.
        :rtype: Response
        """
        response = Response()

        # Set encoding.
        response.encoding = get_encoding_from_headers(response.headers)
        response.raw = resp
        response.reason = response.raw.reason

        if isinstance(req.url, bytes):
            response.url = req.url.decode("utf-8")
        else:
            response.url = req.url

        # Add new cookies from the server.
        response.cookies = extract_cookies(req)

        # Give the Response some context.
        response.request = req
        response.connection = self

        return response

    def build_json_response(self, req, resp):
        """Builds a :class:`Response <Response>` object from JSON data

        :param req: The :class:`Request <Request>` used to generate the response.
        :param resp: The  response object.
        :rtype: Response
        """
        response = Response(req)

        # Set encoding.
        response.raw = resp

        if isinstance(req.url, bytes):
            response.url = req.url.decode("utf-8")
        else:
            response.url = req.url

        # Give the Response some context.
        response.request = req
        response.connection = self

        return response


    # def get_connection(self, url, proxies=None):
        # """Returns a url connection for the given URL. 

        # :param url: The URL to connect to.
        # :param proxies: (optional) A Requests-style dictionary of proxies used on this request.
        # :rtype: int
        # """

        # proxy = select_proxy(url, proxies)

        # if proxy:
            # proxy = prepend_scheme_if_needed(proxy, "http")
            # proxy_url = parse_url(proxy)
            # if not proxy_url.host:
                # raise InvalidProxyURL(
                    # "Please check proxy URL. It is malformed "
                    # "and could be missing the host."
                # )
            # proxy_manager = self.proxy_manager_for(proxy)
            # conn = proxy_manager.connection_from_url(url)
        # else:
            # # Only scheme should be lower case
            # parsed = urlparse(url)
            # url = parsed.geturl()
            # conn = self.poolmanager.connection_from_url(url)

        # return conn


    def add_headers(self, request):
        """
        Add headers to the request.

        This method is intended to be overridden by subclasses to inject
        custom headers. It does nothing by default.

        
        :param request: :class:`Request <Request>` to add headers to.
        """
        pass

    def build_proxy_headers(self, proxy):
        """Returns a dictionary of the headers to add to any request sent
        through a proxy. 

        :class:`HttpAdapter <HttpAdapter>`.

        :param proxy: The url of the proxy being used for this request.
        :rtype: dict
        """
        headers = {}
        # Credentials come from the proxy URL itself: http://user:password@host:port
        import base64
        from urllib.parse import urlparse
        parsed = urlparse(proxy)
        username, password = parsed.username, parsed.password or ""

        if username:
            token = base64.b64encode("{}:{}".format(username, password).encode("utf-8")).decode("ascii")
            headers["Proxy-Authorization"] = "Basic {}".format(token)

        return headers
