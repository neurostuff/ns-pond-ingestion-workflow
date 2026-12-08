"""Drive agent.run_item with a scripted model: one parsed tool call, one text-form tool call, a bad submit, a fix."""
import importlib.util
import json
import sqlite3
import sys
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("agent", sys.argv[1])
A = importlib.util.module_from_spec(spec)
spec.loader.exec_module(A)
item = json.loads(open(sys.argv[2]).readline())
gold = json.loads(open("/data2/james/normalize-v2-20261126/gate/labels/g-0.jsonl").readline())
bad = dict(gold, task="not_a_task")

script = [
    {"tool_calls": [{"id": "c1", "function": {"name": "grep_paper", "arguments": json.dumps({"pattern": "sham"})}}]},
    {"content": "<tool_call>\n<function=read_paper>\n<parameter=sid>\n5\n</parameter>\n</function>\n</tool_call>"},
    {"content": "<tool_call>\n<function=search_literature>\n<parameter=query>\ndirect electrical stimulation "
                "SEEG sham</parameter>\n</function>\n</tool_call>"},
    {"tool_calls": [{"id": "c4", "function": {"name": "submit", "arguments": json.dumps({"label": bad})}}]},
    {"tool_calls": [{"id": "c5", "function": {"name": "submit", "arguments": json.dumps({"label": gold})}}]},
]
seen = []


def fake_chat(url, model, messages, tools, max_tokens, temperature):
    seen.append(messages[-1])
    return {"choices": [{"message": script[len(seen) - 1], "finish_reason": "stop"}], "usage": {}}


A.chat = fake_chat
db = {"records": A.connect(A.INDEX, "", "")}
args = SimpleNamespace(no_tools=False, max_calls=10, url="", model="", max_tokens=10, temperature=0)
label, finish, trace = A.run_item(item, args, db)
print("finish:", finish, "| label task:", label.get("task"))
for t in trace:
    print("turn", t["turn"], t["calls"], "->", [r[:160].replace("\n", " / ") for r in t.get("results", [])])
