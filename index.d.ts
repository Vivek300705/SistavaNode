export class SistavaError extends Error {
  /** HTTP status. Undefined when there was no answer. */
  status?: number;
  code?:
    | "no_answer"
    | "not_json"
    | "unauthorized"
    | "channel_off"
    | "email_not_verified"
    | "too_large"
    | "rate_limited"
    | "unreachable"
    | "timed_out"
    | "invalid_params"
    | "failed"
    | "rpc_error";
  /** The key of an event. Sistava remembers it for 5 minutes. */
  idempotencyKey?: string;
  /** The whole error answer. */
  body?: any;
  /** Seconds. */
  retryAfter?: number;
}

export interface Step {
  state: "submitted" | "working" | "completed";
  /** The answer when the state is "completed", otherwise usually empty. */
  text: string;
}

export interface Employee {
  id: string;
  /** Waits for the whole answer, up to 5 minutes. Needs the "Your own app" (API) channel. */
  sendMessage(prompt: string): Promise<{ messageId: string; content: string }>;
  /** Each step of the work as it happens, ending with the answer. Needs the "Other AI agents" (A2A) channel. */
  stream(prompt: string): AsyncGenerator<Step, void, void>;
  /** Tells the employee that something happened. Does not wait for the work. Needs the "Webhooks" channel. */
  notify(
    payload: string,
    options?: { event?: string; idempotencyKey?: string },
  ): Promise<{ status: "accepted" | "duplicate"; /** Missing for a duplicate. */ messageId?: string }>;
}

export interface ClientOptions {
  apiKey: string;
  baseUrl?: string;
  /** Milliseconds for employees() and notify(). Default 30 seconds. */
  timeout?: number;
  /** Milliseconds for an answer. Default a little over Sistava's own 5 minutes. */
  replyTimeout?: number;
  maxRetries?: number;
}

export class Sistava {
  constructor(options: ClientOptions);
  /** Your active employees. Needs the "Other AI agents" (A2A) channel. */
  employees(): Promise<{ id: string; name: string; description: string }[]>;
  employee(id: string): Employee;
}
