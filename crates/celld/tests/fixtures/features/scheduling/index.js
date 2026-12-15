import { DurableObject } from "cloudflare:workers";

// An alarm that fails its first run, so celld retries it.
export class Clock extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/arm") {
      // A Date works as well as a number.
      await this.ctx.storage.setAlarm(new Date(Date.now() + 1000));
      return Response.json(true);
    }
    return Response.json((await this.ctx.storage.get("runs")) ?? []);
  }

  async alarm(info) {
    const runs = (await this.ctx.storage.get("runs")) ?? [];
    runs.push({ retryCount: info.retryCount, isRetry: info.isRetry });
    await this.ctx.storage.put("runs", runs);
    if (runs.length === 1) throw new Error("first run fails");
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/id") {
      return Response.json(env.CLOCK.idFromName("clock").toString());
    }
    if (url.pathname === "/cron") {
      return Response.json(JSON.parse((await env.KV.get("cron")) ?? "null"));
    }
    return env.CLOCK.getByName("clock").fetch(request);
  },

  async scheduled(controller, env, ctx) {
    // The work runs in waitUntil, after the handler returns.
    ctx.waitUntil(env.KV.put("cron", JSON.stringify({
      cron: controller.cron,
      scheduledTime: controller.scheduledTime,
    })));
  },
};
