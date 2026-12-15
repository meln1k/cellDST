import { WorkflowEntrypoint } from "cloudflare:workers";

// One Workflow class whose `mode` parameter selects a step feature.
export class Flow extends WorkflowEntrypoint {
  async run(event, step) {
    const { mode, url } = event.payload;
    switch (mode) {
      case "sleep": {
        const before = await step.do("before", async () => Date.now());
        await step.sleep("nap", "2 seconds");
        const after = await step.do("after", async () => Date.now());
        return { slept: after - before };
      }
      case "until": {
        // The deadline is a step's result, so a replay sleeps until the
        // same moment.
        const at = await step.do("plan", async () => Date.now() + 2000);
        await step.sleepUntil("alarm clock", new Date(at));
        const woke = await step.do("woke", async () => Date.now());
        return { late: woke - at };
      }
      case "timeout":
        try {
          await step.waitForEvent("silence", { type: "never", timeout: "1 second" });
          return "delivered";
        } catch (error) {
          return { timedOut: error.message };
        }
      case "event": {
        const event = await step.waitForEvent("approval", {
          type: "approve",
          timeout: "1 hour",
        });
        return { type: event.type, payload: event.payload };
      }
      case "retry":
        // The source fails its first two answers.
        return await step.do(
          "flaky",
          { retries: { limit: 3, delay: "1 second", backoff: "constant" } },
          async () => {
            const response = await fetch(url);
            if (!response.ok) throw new Error(`source answered ${response.status}`);
            return await response.text();
          },
        );
      case "fail":
        await step.do("doomed", { retries: { limit: 0, delay: 0 } }, async () => {
          throw new Error("no luck");
        });
        return "unreachable";
      case "long":
        await step.sleep("forever", "1 hour");
        return "woke";
      case "echo":
        return await step.do("echo", async () => event.payload.value);
    }
    throw new Error(`unknown mode ${mode}`);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const q = (name) => url.searchParams.get(name);
    const answer = (value) => Response.json(value ?? null);
    switch (url.pathname) {
      case "/create": {
        const options = { params: JSON.parse(q("params")) };
        if (q("id")) options.id = q("id");
        return answer({ id: (await env.FLOW.create(options)).id });
      }
      case "/batch": {
        const created = await env.FLOW.createBatch(
          q("ids").split(",").map((id, index) => ({
            id,
            params: { mode: "echo", value: index },
          })),
        );
        return answer(created.map((instance) => instance.id));
      }
    }
    const instance = await env.FLOW.get(q("id"));
    switch (url.pathname) {
      case "/status":
        return answer(await instance.status());
      case "/event":
        await instance.sendEvent({ type: q("type"), payload: JSON.parse(q("payload")) });
        return answer(true);
      case "/pause":
        await instance.pause();
        return answer(true);
      case "/resume":
        await instance.resume();
        return answer(true);
      case "/terminate":
        await instance.terminate();
        return answer(true);
      case "/restart":
        await instance.restart();
        return answer(true);
    }
    return new Response("unknown route", { status: 404 });
  },
};
