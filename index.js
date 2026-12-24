import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

const MAX_WAIT_MS = 65_000; // Sistava asks for 60 seconds when the limit is reached
const KEY_LIFE_MS = 4 * 60_000; // Sistava remembers an event's key for 5 minutes

export class SistavaError extends Error {
  constructor(message, { status, code, idempotencyKey, body, retryAfter, cause } = {}) {
    super(message, { cause });
    this.name = "SistavaError";
    this.status = status; // undefined when there was no answer
    this.code = code;
    this.idempotencyKey = idempotencyKey; // of an event, good for 5 minutes
    this.body = body; // the whole error answer
    this.retryAfter = retryAfter; // seconds
  }
}

/** Refused here, because fetch would print the whole key in its error. */
const usable = (name, value) => {
  if (typeof value !== "string" || !/^[\x21-\x7e]+$/.test(value)) throw new TypeError(`The ${name} has a space, line break or other character that cannot be sent`);
  return value;
};

export class Sistava {
  #apiKey;
  #options;

  constructor({ apiKey, ...options } = {}) {
    if (!apiKey) throw new TypeError("Sistava needs an apiKey");
    this.#apiKey = usable("apiKey", apiKey);
    this.#options = { baseUrl: "https://api.sistava.com", replyTimeout: 310_000, timeout: 30_000, maxRetries: 3, ...options };
  }

  /** Your active employees. Needs the "Other AI agents" (A2A) channel. */
  async employees() {
    const card = await this.#json("GET", "/.well-known/agent.json", { repeatable: true });
    return card.skills.map(({ id, name, description }) => ({ id, name, description }));
  }

  employee(id) {
    if (!id) throw new TypeError("employee() needs an id");
    return {
      id,

      /** Waits for the whole answer, up to 5 minutes. Needs the "Your own app" (API) channel. */
      sendMessage: async (prompt) => {
        // Never sent again after a lost answer: the employee may have done the work, and it costs credits.
        const answer = await this.#json("POST", "/api/v1/chat", { body: { employee_id: id, prompt }, timeout: this.#options.replyTimeout });
        return { messageId: answer.message_id, content: answer.content };
      },

      /** Each step of the work as it happens, ending with the answer. Needs the "Other AI agents" (A2A) channel. */
      stream: (prompt) => this.#stream(id, prompt),

      /** Tells the employee that something happened. Does not wait for the work. Needs the "Webhooks" channel. */
      notify: async (payload, { event, idempotencyKey = randomUUID() } = {}) => {
        const answer = await this.#json("POST", "/api/webhook/", { body: { employee_id: id, event, payload }, idempotencyKey, repeatable: true });
        return { status: answer.status, messageId: answer.message_id };
      },
    };
  }

  async *#stream(id, prompt) {
    const body = {
      jsonrpc: "2.0",
      id: "1",
      method: "tasks/sendSubscribe",
      params: { message: { role: "user", parts: [{ type: "text", text: prompt }] }, metadata: { employee_id: id } },
    };
    const response = await this.#send("POST", "/api/a2a/", { body, accept: "text/event-stream", timeout: this.#options.replyTimeout });
    if (!response.headers.get("content-type")?.includes("text/event-stream")) {
      const answer = await read(response);
      throw rpcError(answer?.error, answer);
    }
    for await (const { error, result } of events(response)) {
      if (error) throw rpcError(error, error);
      const { state, message } = result.status;
      const text = (message?.parts ?? []).map((part) => part.text ?? "").join("");
      if (state === "failed") throw new SistavaError(text || "The employee could not finish", { code: "failed", body: result });
      yield { state, text };
      if (state === "completed") return;
    }
    throw new SistavaError("The stream ended before the answer was complete", { code: "no_answer" });
  }

  async #json(method, path, options) {
    return read(await this.#send(method, path, options));
  }

  async #send(method, path, { body, accept = "application/json", timeout = this.#options.timeout, idempotencyKey, repeatable } = {}) {
    const headers = { accept, authorization: `Bearer ${this.#apiKey}` };
    if (body) headers["content-type"] = "application/json";
    if (idempotencyKey) headers["idempotency-key"] = usable("idempotencyKey", idempotencyKey);
    const start = Date.now();
    for (let attempt = 0; ; attempt++) {
      try {
        let response;
        try {
          response = await fetch(this.#options.baseUrl + path, { method, headers, body: body && JSON.stringify(body), signal: AbortSignal.timeout(timeout) });
          if (repeatable) response = new Response(await response.arrayBuffer(), response); // so an answer that breaks off can be repeated
        } catch (cause) {
          throw lost(cause);
        }
        if (response.ok) return response;
        const text = await response.text().catch(() => "");
        let answer;
        try {
          answer = JSON.parse(text);
        } catch {}
        const { status } = response;
        throw new SistavaError(typeof answer?.error === "string" ? answer.error : `Sistava answered ${status}`, {
          status,
          code: { 401: "unauthorized", 403: "channel_off", 413: "too_large", 429: "rate_limited", 502: "unreachable", 504: "timed_out" }[status],
          body: answer ?? text,
          retryAfter: Number(response.headers.get("retry-after")) || undefined,
        });
      } catch (error) {
        const { status } = error;
        error.idempotencyKey = idempotencyKey;
        const retryable = status === 429 || (repeatable && (!status || status >= 500));
        const backoff = 1000 * 2 ** attempt * (0.5 + Math.random() / 2);
        const wait = Math.max(backoff, (error.retryAfter ?? 0) * 1000);
        const late = idempotencyKey && Date.now() - start + wait + timeout > KEY_LIFE_MS;
        if (!retryable || late || attempt >= this.#options.maxRetries || wait > MAX_WAIT_MS) throw error;
        await sleep(wait);
      }
    }
  }
}

const lost = (cause) => new SistavaError(`No answer from Sistava: ${cause.message}`, { code: "no_answer", cause });

const RPC_CODES = { [-32602]: "invalid_params", [-32010]: "channel_off", [-32011]: "email_not_verified", [-32012]: "rate_limited" };
const rpcError = (error, body) => new SistavaError(error?.message ?? "Sistava sent an answer that is not a stream", { code: RPC_CODES[error?.code] ?? "rpc_error", body });

async function read(response) {
  let text;
  try {
    text = await response.text();
  } catch (cause) {
    throw lost(cause);
  }
  try {
    return JSON.parse(text);
  } catch (cause) {
    throw new SistavaError("Sistava answered with something that is not JSON", { status: response.status, code: "not_json", body: text, cause });
  }
}

/** The data of each server-sent event. */
async function* events(response) {
  const decoder = new TextDecoder();
  let rest = "";
  const chunks = response.body[Symbol.asyncIterator]();
  for (;;) {
    let chunk;
    try {
      chunk = await chunks.next();
    } catch (cause) {
      throw lost(cause);
    }
    if (chunk.done) return;
    const blocks = (rest + decoder.decode(chunk.value, { stream: true })).split(/\r?\n\r?\n/);
    rest = blocks.pop();
    for (const block of blocks) {
      const data = block
        .split(/\r?\n/)
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5))
        .join("\n");
      if (data) yield JSON.parse(data);
    }
  }
}
