# Sistava for Node (unofficial sample)

A small typed client for [Sistava](https://sistava.com/en/guide/channels/api), whose AI employees can be reached from your own code. One file, no dependencies, Node 18 or later. Built from the public docs by Vivek Kumar Sulaniya. Not affiliated with Sistava.

```
npm install github:Vivek300705/SistavaNode
```

```js
import { Sistava } from "sistava-node";

const sistava = new Sistava({ apiKey: process.env.SISTAVA_API_KEY });

const [first] = await sistava.employees();
const employee = sistava.employee(first.id);

// Ask and wait for the answer
const { content } = await employee.sendMessage("Research this topic: heat pumps");
console.log(content);

// Watch the work
for await (const { state, text } of employee.stream("Draft a blog post about it")) console.log(state, text);

// Say that something happened, without waiting
await employee.notify("Customer John placed order #1234 for $99.", { event: "order.completed", idempotencyKey: "order-1234" });
```

Each way in is a channel that has to be switched on under Settings > Technical > Channels: "Your own app" for `sendMessage()`, "Other AI agents" for `employees()` and `stream()`, "Webhooks" for `notify()`. If one is off, the error has the code `channel_off`. Keep the key on your server, not in a web page.

## What it handles for you

- **Work is not done twice.** A message is never sent again after a lost answer, because the employee may already have acted on it and used credits.
- **Events that arrive.** `notify()` is sent again after a lost answer, with the same Idempotency-Key. Sistava remembers a key for 5 minutes, so no try starts that could end later than 4 minutes after the first.
- **Streaming.** `stream()` turns Sistava's A2A events into simple steps, and reports a failed task or a broken connection as an error.
- **Limits.** A 429 is waited out for as long as `Retry-After` says, up to about a minute.

## Tests

`npm test` runs against a local stand-in server, so it needs no key. The real server was only asked whether it knows the four addresses. Nothing has been run with a real key yet.
