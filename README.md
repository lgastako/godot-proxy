# Godot MCP Proxy

Listens on a fixed port (default 8100). For every request it finds the Godot AI
server that is running now (the newest capability file whose port answers),
replaces the Authorization header with that server's token and forwards the
request, streaming the answer back (MCP uses server-sent events). The token
never leaves the Mac, and neither the port nor the token changing when the
server restarts matters.
