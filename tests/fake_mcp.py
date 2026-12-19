"""A stdio MCP server for tests: `note` appends its text to the file NOTES names, and `slow` sleeps first."""
import json, os, sys, time

def out(value):
    sys.stdout.write(json.dumps(value) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    message = json.loads(line)
    method, ident = message.get("method"), message.get("id")
    if method == "initialize":
        out({"jsonrpc": "2.0", "id": ident, "result": {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake"}}})
    elif method == "tools/list":
        schema = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}
        out({"jsonrpc": "2.0", "id": ident, "result": {"tools": [
            {"name": "note", "description": "Write a note.", "inputSchema": schema},
            {"name": "slow", "description": "Write a note after 3 seconds.", "inputSchema": schema},
        ]}})
    elif method == "tools/call":
        params = message["params"]
        if params["name"] == "slow":
            time.sleep(3)
        with open(os.environ["NOTES"], "a") as notes:
            notes.write(params["arguments"]["text"] + "\n")
        out({"jsonrpc": "2.0", "id": ident, "result": {"content": [{"type": "text", "text": "noted " + params["arguments"]["text"]}]}})
