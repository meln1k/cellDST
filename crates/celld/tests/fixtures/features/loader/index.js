import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

// Modules with a relative import and a named entrypoint that reads props.
const MODULES = {
  "src/main.js": `
    import { shout } from "./lib/text.js";
    import { WorkerEntrypoint } from "cloudflare:workers";
    export class Greeter extends WorkerEntrypoint {
      greet(name) { return shout(this.ctx.props.greeting + ", " + name); }
    }
    export default {
      async fetch(request, env) {
        const url = new URL(request.url);
        if (url.pathname.startsWith("/outbound")) {
          try {
            const answer = await fetch(url.searchParams.get("target"));
            return new Response("fetched " + answer.status);
          } catch (error) {
            return new Response("blocked");
          }
        }
        return new Response(shout("loaded " + env.LABEL));
      }
    };
  `,
  "src/lib/text.js": "export const shout = (text) => text.toUpperCase();",
};

// Code without network access, unless `open`.
const code = (label, open = false) => ({
  compatibilityDate: "2026-01-01",
  mainModule: "src/main.js",
  modules: MODULES,
  env: { LABEL: label },
  ...(open ? {} : { globalOutbound: null }),
});

// A facet class from this Worker, not from the loader. `calls` lives in
// memory, so it counts the requests since this instance started.
export class Notebook extends DurableObject {
  calls = 0;

  async fetch(request) {
    const url = new URL(request.url);
    const n = (this.ctx.storage.kv.get("n") ?? 0) + (url.pathname === "/add" ? 1 : 0);
    this.ctx.storage.kv.put("n", n);
    this.calls += 1;
    return Response.json({ n, owner: this.ctx.props.owner ?? null, calls: this.calls });
  }
}

export class Host extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    const name = url.searchParams.get("facet");
    switch (url.pathname) {
      case "/abort":
        this.ctx.facets.abort(name, new Error("stopped by test"));
        return Response.json(true);
      case "/delete":
        this.ctx.facets.delete(name);
        return Response.json(true);
    }
    const facet = this.ctx.facets.get(name, () => ({
      class: this.ctx.exports.Notebook({ props: { owner: name } }),
    }));
    return facet.fetch(request);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/anonymous":
        return env.LOADER.load(code("anonymous")).getEntrypoint().fetch(request);
      case "/named":
        return env.LOADER.get("named-v1", () => code("named")).getEntrypoint().fetch(request);
      case "/outbound":
        return env.LOADER.get("named-v1", () => code("named")).getEntrypoint().fetch(request);
      case "/outbound-open":
        return env.LOADER.get("open-v1", () => code("open", true)).getEntrypoint().fetch(request);
      case "/greet": {
        const greeter = env.LOADER.get("named-v1", () => code("named"))
          .getEntrypoint("Greeter", { props: { greeting: "hej" } });
        return new Response(await greeter.greet("facet"));
      }
      case "/dispose": {
        const stub = env.LOADER.get("disposable", () => code("disposable"));
        const before = await (await stub.getEntrypoint().fetch(request)).text();
        stub.dispose();
        let after;
        try {
          await stub.getEntrypoint().fetch(request);
          after = "still answers";
        } catch {
          after = "disposed";
        }
        // A new get() for the id loads it again.
        const again = await (await env.LOADER.get("disposable", () => code("again"))
          .getEntrypoint().fetch(request)).text();
        return Response.json({ before, after, again });
      }
    }
    return env.HOST.getByName("host").fetch(request);
  },
};
