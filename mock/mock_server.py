#!/usr/bin/env python3
"""A scripted model server for the Rattle agent's tests.

It speaks two dialects on one port:

* POST /v1/responses, the OpenAI Responses API
* POST /v1/messages, the Anthropic Messages API

Each takes "stream": true (server-sent events in a chunked body) or false (one JSON body with a
Content-Length). The model is a script, so a test knows what it answers:

* "bash: CMD" calls the bash tool with that command.
* "read: PATH" calls the read tool.
* "write: PATH\nTEXT" calls the write tool.
* "send: PEER\nTEXT" calls the send tool.
* "peers: QUERY" calls the peer_search tool.
* "spawn: NAME\nPROMPT" calls the spawn tool.
* "call: TOOL\nJSON" calls any tool, such as an MCP server's, with those arguments.
* A tool result gets the answer "tool said: " and the result.
* Any other text gets the answer "echo: " and the text.

Control endpoints for crash tests:

* POST /_mock/cut?bytes=N makes the next model response stop after N bytes of its body, and
  close the connection, as a dying server or network would.
* GET /_mock/requests gives every model request body so far, as a JSON list.
"""

import argparse
import json
import sys
import asyncio
import threading
import uuid
from urllib.parse import parse_qs, urlparse

STATE_LOCK = threading.Lock()
STATE = {"cut": None, "requests": [], "count": 0, "open": 0}

TOOLS = {
    "bash": ("command", None),
    "read": ("path", None),
    "write": ("path", "content"),
    "send": ("to", "text"),
    "peers": ("query", None),
    "spawn": ("name", "prompt"),
}
TOOL_NAMES = {"bash": "bash", "read": "read", "write": "write", "send": "send", "peers": "peer_search", "spawn": "spawn"}


def decide(last_kind, last_text):
    """The script: what the model answers to the last input item."""
    if last_kind == "tool_result":
        return ("text", "tool said: " + last_text)
    if last_text.startswith("call: "):
        head, _, tail = last_text[len("call: "):].partition("\n")
        return ("tool", head.strip(), json.loads(tail or "{}"))
    for prefix, (first, second) in TOOLS.items():
        tag = prefix + ": "
        if last_text.startswith(tag):
            rest = last_text[len(tag):]
            if second is None:
                arguments = {first: rest.strip()}
            else:
                head, _, tail = rest.partition("\n")
                arguments = {first: head.strip(), second: tail}
            return ("tool", TOOL_NAMES[prefix], arguments)
    return ("text", "echo: " + last_text)


def text_of(content):
    if isinstance(content, str):
        return content
    parts = []
    for part in content or []:
        if isinstance(part, dict) and isinstance(part.get("text"), str):
            parts.append(part["text"])
        elif isinstance(part, dict) and part.get("type") == "tool_result":
            parts.append(text_of(part.get("content")))
    return "".join(parts)


def last_item_responses(body):
    items = body.get("input")
    if isinstance(items, str):
        return ("user", items)
    last = items[-1]
    if last.get("type") == "function_call_output":
        return ("tool_result", str(last.get("output", "")))
    return ("user", text_of(last.get("content")))


def last_item_messages(body):
    last = body["messages"][-1]
    content = last.get("content")
    if isinstance(content, list) and any(
        isinstance(p, dict) and p.get("type") == "tool_result" for p in content
    ):
        return ("tool_result", text_of(content))
    return ("user", text_of(content))


def responses_events(decision, model):
    rid = "resp_" + uuid.uuid4().hex[:12]
    base = {"id": rid, "object": "response", "model": model, "status": "in_progress", "output": []}
    events = [("response.created", {"type": "response.created", "response": base})]
    if decision[0] == "text":
        text = decision[1]
        item = {"id": "msg_" + rid[5:], "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": text, "annotations": []}]}
        events.append(("response.output_item.added", {"type": "response.output_item.added", "output_index": 0,
                       "item": dict(item, content=[], status="in_progress")}))
        for i in range(0, len(text), 7):
            events.append(("response.output_text.delta", {"type": "response.output_text.delta",
                           "item_id": item["id"], "output_index": 0, "content_index": 0, "delta": text[i:i + 7]}))
        events.append(("response.output_text.done", {"type": "response.output_text.done",
                       "item_id": item["id"], "output_index": 0, "content_index": 0, "text": text}))
    else:
        _, name, arguments = decision
        args = json.dumps(arguments)
        item = {"id": "fc_" + rid[5:], "type": "function_call", "status": "completed",
                "call_id": "call_" + uuid.uuid4().hex[:12], "name": name, "arguments": args}
        events.append(("response.output_item.added", {"type": "response.output_item.added", "output_index": 0,
                       "item": dict(item, arguments="", status="in_progress")}))
        for i in range(0, len(args), 9):
            events.append(("response.function_call_arguments.delta", {
                "type": "response.function_call_arguments.delta", "item_id": item["id"], "output_index": 0,
                "delta": args[i:i + 9]}))
        events.append(("response.function_call_arguments.done", {
            "type": "response.function_call_arguments.done", "item_id": item["id"], "output_index": 0,
            "arguments": args}))
    events.append(("response.output_item.done", {"type": "response.output_item.done", "output_index": 0,
                   "item": item}))
    done = dict(base, status="completed", output=[item],
                usage={"input_tokens": 10, "output_tokens": 5, "total_tokens": 15})
    events.append(("response.completed", {"type": "response.completed", "response": done}))
    return events, done


def messages_events(decision, model):
    mid = "msg_" + uuid.uuid4().hex[:12]
    if decision[0] == "text":
        block = {"type": "text", "text": decision[1]}
        stop = "end_turn"
    else:
        _, name, arguments = decision
        block = {"type": "tool_use", "id": "toolu_" + uuid.uuid4().hex[:12], "name": name, "input": arguments}
        stop = "tool_use"
    whole = {"id": mid, "type": "message", "role": "assistant", "model": model, "content": [block],
             "stop_reason": stop, "stop_sequence": None, "usage": {"input_tokens": 10, "output_tokens": 5}}
    events = [("message_start", {"type": "message_start", "message": dict(whole, content=[], stop_reason=None)})]
    if block["type"] == "text":
        events.append(("content_block_start", {"type": "content_block_start", "index": 0,
                       "content_block": {"type": "text", "text": ""}}))
        text = block["text"]
        for i in range(0, len(text), 7):
            events.append(("content_block_delta", {"type": "content_block_delta", "index": 0,
                           "delta": {"type": "text_delta", "text": text[i:i + 7]}}))
    else:
        events.append(("content_block_start", {"type": "content_block_start", "index": 0,
                       "content_block": dict(block, input={})}))
        args = json.dumps(block["input"])
        for i in range(0, len(args), 9):
            events.append(("content_block_delta", {"type": "content_block_delta", "index": 0,
                           "delta": {"type": "input_json_delta", "partial_json": args[i:i + 9]}}))
    events.append(("content_block_stop", {"type": "content_block_stop", "index": 0}))
    events.append(("message_delta", {"type": "message_delta", "delta": {"stop_reason": stop,
                   "stop_sequence": None}, "usage": {"output_tokens": 5}}))
    events.append(("message_stop", {"type": "message_stop"}))
    return events, whole


async def handle(reader, writer):
    """Serves one connection: one request, then close, as the agent asks with Connection: close."""
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
        writer.close()
        return
    lines = head.decode("latin-1").split("\r\n")
    method, target, _ = lines[0].split(" ", 2)
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
    raw = await reader.readexactly(int(headers.get("content-length", "0")))
    url = urlparse(target)

    async def reply_json(status, value):
        data = json.dumps(value).encode()
        writer.write(b"HTTP/1.1 %d X\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(data)) + data)
        await writer.drain()

    try:
        if method == "GET" and url.path == "/_mock/requests":
            with STATE_LOCK:
                await reply_json(200, STATE["requests"])
            return
        if url.path == "/_mock/cut":
            with STATE_LOCK:
                STATE["cut"] = int(parse_qs(url.query).get("bytes", ["0"])[0])
            await reply_json(200, {"ok": True})
            return
        if url.path == "/_mock/stats":
            await reply_json(200, {"requests": STATE["count"], "open": STATE["open"]})
            return
        if url.path not in ("/v1/responses", "/v1/messages"):
            await reply_json(404, {"error": {"message": "not found"}})
            return
        try:
            body = json.loads(raw)
        except ValueError as error:
            await reply_json(400, {"error": {"message": "bad json: %s" % error}})
            return
        with STATE_LOCK:
            if OPTIONS.keep:
                STATE["requests"].append({"path": url.path, "body": body})
            STATE["count"] += 1
            cut, STATE["cut"] = STATE["cut"], None
            if cut is None and OPTIONS.cut_every and STATE["count"] % OPTIONS.cut_every == 0:
                cut = OPTIONS.cut_bytes
        model = body.get("model", "mock")
        if url.path == "/v1/responses":
            events, whole = responses_events(decide(*last_item_responses(body)), model)
        else:
            events, whole = messages_events(decide(*last_item_messages(body)), model)
        STATE["open"] += 1
        try:
            if OPTIONS.hold:
                await asyncio.sleep(OPTIONS.hold)
            if not body.get("stream"):
                data = json.dumps(whole).encode()
                head = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % len(data)
                await send_body(writer, head, [data], cut, False)
            else:
                sse = b"".join(b"event: %s\ndata: %s\n\n" % (n.encode(), json.dumps(d).encode()) for n, d in events)
                head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
                pieces = [sse[i:i + 97] for i in range(0, len(sse), 97)]
                await send_body(writer, head, pieces, cut, True)
        finally:
            STATE["open"] -= 1
    except ConnectionError:
        pass
    finally:
        writer.close()


async def send_body(writer, head, pieces, cut, chunked):
    writer.write(head)
    sent = 0
    for piece in pieces:
        frame = (b"%x\r\n" % len(piece)) + piece + b"\r\n" if chunked else piece
        if cut is not None and sent + len(frame) > cut:
            writer.write(frame[: max(0, cut - sent)])
            await writer.drain()
            writer.transport.abort()
            return
        writer.write(frame)
        await writer.drain()
        sent += len(frame)
        if OPTIONS.delay:
            await asyncio.sleep(OPTIONS.delay)
    if chunked:
        writer.write(b"0\r\n\r\n")
    await writer.drain()


OPTIONS = None


def main():
    global OPTIONS
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=18434)
    parser.add_argument("--delay", type=float, default=0.0, help="seconds between streamed pieces")
    parser.add_argument("--hold", type=float, default=0.0, help="seconds to wait before answering")
    parser.add_argument("--keep", action="store_true", help="keep every request body for /_mock/requests")
    parser.add_argument("--cut-every", type=int, default=0, help="cut every Nth response")
    parser.add_argument("--cut-bytes", type=int, default=300, help="where a periodic cut falls")
    parser.add_argument("--cert", help="serve TLS with this PEM certificate chain")
    parser.add_argument("--key", help="the PEM private key of --cert")
    OPTIONS = parser.parse_args()
    context = None
    if OPTIONS.cert:
        import ssl
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(OPTIONS.cert, OPTIONS.key)

    async def serve():
        server = await asyncio.start_server(handle, "127.0.0.1", OPTIONS.port, backlog=65535, limit=1 << 20, ssl=context)
        sys.stderr.write("mock: listening on 127.0.0.1:%d%s\n" % (OPTIONS.port, " with TLS" if context else ""))
        async with server:
            await server.serve_forever()

    asyncio.run(serve())


if __name__ == "__main__":
    main()
