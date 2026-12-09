#!/usr/bin/env python3
import json
import os
import pathlib
import subprocess
import sys
import threading
import time

if sys.argv[1:] == ["--version"]:
    print("agy 1.5.25 (mock)")
    sys.exit()

assert sys.argv[1] == "acp"
if os.environ.get("MOCK_BOOT_FAILURE"):
    sys.stderr.write("discarded-prefix:" + "x" * 8192 + "\nmock startup failure\n")
    sys.exit(1)

log = pathlib.Path(sys.argv[sys.argv.index("--log-file") + 1])
gemini_dir = (pathlib.Path(sys.argv[sys.argv.index("--gemini-dir") + 1])
              if "--gemini-dir" in sys.argv else None)
gemini_home = gemini_dir if gemini_dir is not None else pathlib.Path.home() / ".gemini"
assert gemini_dir is None or gemini_home.is_dir(), "missing --gemini-dir"
conversations = gemini_home / "mock-conversations"
conversations.mkdir(parents=True, exist_ok=True)
trace_file = os.environ["MOCK_TRACE"]
pid = os.getpid()
lock = threading.Lock()
nc_in_lock = threading.Lock()
pending_lock = threading.Lock()
pending = {}
tools_changed = threading.Event()
turn_lock = threading.Lock()
turns = set()
known = set()
seed_cancels = {}
serial = 0


def trace(value):
    with open(trace_file, "a", encoding="utf-8") as out:
        out.write(value + "\n")


def send(value):
    with lock:
        print(json.dumps(value), flush=True)


def result(rpc_id, value):
    send({"jsonrpc": "2.0", "id": rpc_id, "result": value})


def update(session, kind, text):
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": session, "update": {"sessionUpdate": kind, "content": {"text": text}}
    }})


def nc_read():
    for line in nc.stdout:
        data = json.loads(line)
        if data.get("method") == "notifications/tools/list_changed":
            trace("TOOLS_CHANGED")
            tools_changed.set()
        with pending_lock:
            waiter = pending.pop(data.get("id"), None)
        if waiter:
            waiter[0].append(data)
            waiter[1].set()


def nc_begin(rpc_id, method, params=None):
    waiter = ([], threading.Event())
    with pending_lock:
        pending[rpc_id] = waiter
    with nc_in_lock:
        nc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": rpc_id,
                                   "method": method, "params": params or {}}) + "\n")
        nc.stdin.flush()
    return waiter


def nc_finish(waiter):
    assert waiter[1].wait(6), "nc timed out"
    return waiter[0][0]


def get_tools(session, label, include_meta=True):
    calls = []
    names = ("read", "read") if label == "duplicates" else ("read", "write")
    for index, name in enumerate(names):
        rpc_id = session + str(index)
        params = {"name": name, "arguments": {"path": label + " /\u2060plan"}}
        if include_meta:
            params["_meta"] = {"antigravity.google/conversation_id": session}
        calls.append([rpc_id, params, nc_begin(rpc_id, "tools/call", params)])
    outputs = []
    while calls:
        replies = []
        for rpc_id, params, waiter in calls:
            reply = nc_finish(waiter)
            value = reply.get("result", reply)
            text = json.dumps(value)
            if "still running" in text.lower():
                trace("STILL " + session)
                replies.append([rpc_id, params, nc_begin(rpc_id, "tools/call", params)])
            else:
                outputs.append(value)
        calls = replies
    return outputs


def prompt(rpc_id, params):
    session = params["sessionId"]
    content = params["prompt"]
    text = "\n".join(item.get("text", "") for item in content)
    trace("PROMPT " + session + " " + json.dumps(text))
    for item in content:
        if item["type"] == "image":
            trace("IMAGE " + item["data"])
    if os.environ.get("MOCK_CANCEL_SEEDS") and "LATEST_ONLY" not in text:
        seed_cancel = threading.Event()
        seed_cancels[session] = seed_cancel
        update(session, "agent_message_chunk", "must not leak seed output")
        if not seed_cancel.wait(2):
            trace("UNCANCELLED_SEED")
        del seed_cancels[session]
        result(rpc_id, {"stopReason": "cancelled"})
        return
    with turn_lock:
        turns.add(session)
        if len(turns) > 1:
            trace("PARALLEL")
    try:
        if "RATE_LIMIT" in text:
            if "RATE_LIMIT_LATE" in text:
                update(session, "agent_message_chunk", "partial answer")
                time.sleep(0.15)
            if "RATE_LIMIT_PARALLEL" in text:
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    with turn_lock:
                        if len(turns) > 1:
                            break
                    time.sleep(0.005)
            with log.open("a", encoding="utf-8") as out:
                out.write("Monitor sir_flash_lite FINISHED: " + session + " (code 429) retry after 2.1s\n")
            return
        time.sleep(0.12)
        if "TOOLS " in text:
            label = text.split("TOOLS ", 1)[1].strip()
            if label == "grow":
                assert tools_changed.wait(3), "initial tool notification missing"
                tools_changed.clear()
            if label == "no-meta":
                wrong = nc_finish(nc_begin("wrong-session", "tools/call", {
                    "name": "read", "arguments": {}, "_meta": {
                        "antigravity.google/conversation_id": "unknown-session"
                    }
                }))
                assert wrong["result"]["isError"]
                trace("REJECTED_UNKNOWN_SESSION")
            outputs = get_tools(session, label, label != "no-meta")
            if label == "peer":
                reply = nc_finish(nc_begin("peer-new-tool", "tools/call", {
                    "name": "search_extra", "arguments": {},
                    "_meta": {"antigravity.google/conversation_id": session}
                }))
                assert reply["result"]["isError"], reply
                trace("REJECTED_PEER_TOOL")
            if label == "grow":
                assert tools_changed.wait(3), "catalog change notification missing"
                tools_changed.clear()
                listed = nc_finish(nc_begin("grown-list", "tools/list"))["result"]["tools"]
                assert [tool["name"] for tool in listed] == ["read", "search_extra", "write"], listed
                outputs.append(nc_finish(nc_begin("new-tool", "tools/call", {
                    "name": "search_extra", "arguments": {},
                    "_meta": {"antigravity.google/conversation_id": session}
                }))["result"])
                assert tools_changed.wait(3), "catalog removal notification missing"
                listed = nc_finish(nc_begin("shrunk-list", "tools/list"))["result"]["tools"]
                assert [tool["name"] for tool in listed] == ["read", "search_extra"], listed
                trace("TOOLS_SHRANK")
            update(session, "agent_message_chunk", json.dumps(outputs))
        else:
            update(session, "agent_thought_chunk", "thinking ")
            update(session, "agent_thought_chunk", "through")
            update(session, "agent_message_chunk", "answer")
        usage = {"inputTokens": 20, "outputTokens": 8, "thoughtTokens": 5,
                 "cachedReadTokens": 3, "totalTokens": 28}
        if os.environ.get("MOCK_MODERN_USAGE"):
            usage = {"inputTokens": 2131, "outputTokens": 4, "cachedReadTokens": 15914,
                     "cachedWriteTokens": 0, "thoughtTokens": 0, "totalTokens": 18049}
        result(rpc_id, {"stopReason": "end_turn", "usage": usage})
    finally:
        with turn_lock:
            turns.discard(session)


trace("BOOT " + str(pid))
trace("GEMINI_DIR " + (str(gemini_dir) if gemini_dir is not None else "default"))
if os.environ.get("MOCK_BOOT_RATE_LIMIT"):
    log.write_text("Monitor sir_flash_lite FINISHED: warmup (code 429)\n", encoding="utf-8")
nc = subprocess.Popen(["nc", "127.0.0.1", os.environ["AGY_GW_CONTROL_PORT"]],
                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
threading.Thread(target=nc_read, daemon=True).start()
assert nc_finish(nc_begin("discover", "server/discover"))["result"] == {}
assert nc_finish(nc_begin("init", "initialize"))["result"]["capabilities"]["tools"]["listChanged"]
with nc_in_lock:
    nc.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
    nc.stdin.flush()
tools = nc_finish(nc_begin("list", "tools/list"))["result"]["tools"]
assert all(tool["_meta"]["antigravity/alwaysLoad"] for tool in tools)
models = {"availableModels": [{"modelId": "gemini-4-hydrogen-high", "name": "High"},
                              {"modelId": "gemini-4-hydrogen-low", "name": "Low"}],
          "currentModelId": "gemini-4-hydrogen-high"}
for line in sys.stdin:
    message = json.loads(line)
    rpc_id = message.get("id")
    params = message.get("params", {})
    method = message.get("method")
    if method == "initialize":
        result(rpc_id, {"protocolVersion": 1})
    elif method == "session/new":
        serial += 1
        session = f"s-{pid}-{serial}"
        known.add(session)
        trace("NEW " + session)
        (conversations / session).write_text(os.getcwd(), encoding="utf-8")
        result(rpc_id, {"sessionId": session, "models": models})
    elif method == "session/resume":
        session = params["sessionId"]
        assert (conversations / session).read_text(encoding="utf-8") == os.getcwd()
        known.add(session)
        trace("RESUME " + session)
        result(rpc_id, {"models": models})
    elif method == "session/set_model":
        assert params["sessionId"] in known
        trace("MODEL " + params["modelId"])
        result(rpc_id, {})
    elif method == "session/prompt":
        assert params["sessionId"] in known
        threading.Thread(target=prompt, args=(rpc_id, params), daemon=True).start()
    elif method == "session/cancel":
        session = params["sessionId"]
        trace("CANCEL " + session)
        if session in seed_cancels:
            seed_cancels[session].set()
