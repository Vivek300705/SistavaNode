import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { after, before, beforeEach, test } from "node:test";
import { Sistava } from "./index.js";

let calls, answers, server, sistava, sarah;
before(async () => {
  server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    calls.push({ method: req.method, url: req.url, headers: req.headers, body: Buffer.concat(chunks).toString() });
    const next = answers.shift() ?? [200, {}];
    if (next === "lost") return req.socket.destroy();
    if (typeof next === "function") return next(res);
    const [status, answer, headers] = next;
    res.writeHead(status, headers).end(typeof answer === "object" ? JSON.stringify(answer) : answer);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  sistava = new Sistava({ apiKey: "sk-1", baseUrl: `http://127.0.0.1:${server.address().port}`, timeout: 2000 });
  sarah = sistava.employee("e1");
});
after(() => server.close());
beforeEach(() => {
  calls = [];
  answers = [];
});

const stream = (...pieces) => async (res) => {
  res.writeHead(200, { "content-type": "text/event-stream" });
  for (const piece of pieces) {
    res.write(piece);
    await new Promise((done) => setTimeout(done, 20));
  }
  res.end();
};
const step = (state, text) => `data: ${JSON.stringify({ jsonrpc: "2.0", id: "1", result: { id: "t", status: { state, ...(text && { message: { role: "agent", parts: [{ type: "text", text }] } }) } } })}\n\n`;
const collect = async (steps) => {
  const all = [];
  for await (const s of steps) all.push(s);
  return all;
};

test("sendMessage() returns the answer", async () => {
  answers = [[200, { message_id: "m1", employee_id: "e1", content: "Hello" }]];
  assert.deepEqual(await sarah.sendMessage("Hi"), { messageId: "m1", content: "Hello" });
  assert.equal(calls[0].url, "/api/v1/chat");
  assert.equal(calls[0].headers.authorization, "Bearer sk-1");
  assert.deepEqual(JSON.parse(calls[0].body), { employee_id: "e1", prompt: "Hi" });
});

test("a message is never sent twice, but a full limit is waited out", async () => {
  answers = ["lost", [502, {}], [504, { error: "timed out" }]];
  await assert.rejects(sarah.sendMessage("Pay the invoice"), { code: "no_answer" });
  await assert.rejects(sarah.sendMessage("Pay the invoice"), { status: 502, code: "unreachable" });
  await assert.rejects(sarah.sendMessage("Pay the invoice"), { status: 504, code: "timed_out" });
  assert.equal(calls.length, 3);
  answers = [[429, { error: "Rate limit exceeded" }, { "retry-after": "1" }], [200, { message_id: "m1", content: "ok" }]];
  assert.equal((await sarah.sendMessage("Hi")).content, "ok");
});

test("an event is repeated with the same key, and a duplicate counts as delivered", async () => {
  answers = ["lost", [502, {}], [200, { status: "duplicate" }]];
  assert.deepEqual(await sarah.notify("Order 1 paid", { event: "order.completed" }), { status: "duplicate", messageId: undefined });
  assert.equal(calls.length, 3);
  assert.equal(new Set(calls.map((c) => c.headers["idempotency-key"] + c.body)).size, 1);
  assert.match(calls[0].headers["idempotency-key"], /^[\w-]{36}$/);
  answers = [[202, { status: "accepted", message_id: "m2", employee_id: "e1" }]];
  assert.deepEqual(await sarah.notify("Order 2 paid", { idempotencyKey: "order-2" }), { status: "accepted", messageId: "m2" });
  assert.equal(calls[3].headers["idempotency-key"], "order-2");
});

test("an event is not repeated when its key may have run out by then", async () => {
  const slow = new Sistava({ apiKey: "sk-1", baseUrl: `http://127.0.0.1:${server.address().port}`, timeout: 4 * 60_000 });
  answers = ["lost"];
  await assert.rejects(slow.employee("e1").notify("Order 1 paid", { idempotencyKey: "order-1" }), { code: "no_answer", idempotencyKey: "order-1" });
  assert.equal(calls.length, 1);
});

test("stream() reads events that arrive in pieces, also inside a letter", async () => {
  const bytes = Buffer.from(step("completed", "Café ☕"));
  const cut = bytes.indexOf(0xe2) + 1;
  answers = [stream(step("submitted") + step("working").slice(0, 30), step("working").slice(30), bytes.subarray(0, cut), bytes.subarray(cut))];
  assert.deepEqual(await collect(sarah.stream("Hi")), [
    { state: "submitted", text: "" },
    { state: "working", text: "" },
    { state: "completed", text: "Café ☕" },
  ]);
  const { method, params } = JSON.parse(calls[0].body);
  assert.equal(method, "tasks/sendSubscribe");
  assert.deepEqual(params, { message: { role: "user", parts: [{ type: "text", text: "Hi" }] }, metadata: { employee_id: "e1" } });
});

test("a stream that fails, breaks off or never starts is an error", async () => {
  answers = [
    stream(step("working"), step("failed", "Out of credits")),
    stream(step("working")),
    [200, { jsonrpc: "2.0", id: "1", error: { code: -32010, message: "A2A channel not enabled" } }, { "content-type": "application/json" }],
    (res) => {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(step("working"), () => setTimeout(() => res.destroy(), 20));
    },
  ];
  await assert.rejects(collect(sarah.stream("Hi")), { code: "failed", message: "Out of credits" });
  await assert.rejects(collect(sarah.stream("Hi")), { code: "no_answer" });
  await assert.rejects(collect(sarah.stream("Hi")), { code: "channel_off", message: "A2A channel not enabled" });
  await assert.rejects(collect(sarah.stream("Hi")), { code: "no_answer" });
  assert.equal(calls.length, 4);
});

test("employees() lists the people on the agent card", async () => {
  answers = ["lost", [200, { name: "x", skills: [{ id: "e1", name: "Sarah", description: "Senior Content Writer", tags: ["employee"] }] }]];
  assert.deepEqual(await sistava.employees(), [{ id: "e1", name: "Sarah", description: "Senior Content Writer" }]);
  answers = [[403, { error: "Channel not enabled" }]];
  await assert.rejects(sistava.employees(), { status: 403, code: "channel_off", message: "Channel not enabled" });
});

test("a key with a line break is refused without showing it", async () => {
  const hidden = (error) => error instanceof TypeError && !`${error.message}${error.stack}`.includes("SECRET");
  assert.throws(() => new Sistava({ apiKey: "SECRET\nX=1" }), hidden);
  await assert.rejects(sarah.notify("Hi", { idempotencyKey: "order 1" }), TypeError);
  assert.equal(calls.length, 0);
});
