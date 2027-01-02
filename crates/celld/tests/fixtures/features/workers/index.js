import { WorkerEntrypoint, RpcTarget, env as importedEnv } from "cloudflare:workers";
import { connect } from "cloudflare:sockets";
// `(module (func (export "add") (param i32 i32) (result i32)
//   local.get 0 local.get 1 i32.add))`, compiled.
import adder from "./add.wasm";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import path from "node:path";
import { EventEmitter } from "node:events";

class Tally extends RpcTarget {
  constructor() {
    super();
    this.total = 0;
  }
  add(n) {
    this.total += n;
    return this.total;
  }
}

// A named entrypoint the Worker reaches through its own service binding.
export class MathService extends WorkerEntrypoint {
  add(a, b) {
    return a + b;
  }
  tally() {
    return new Tally();
  }
  async fetch(request) {
    return new Response(`math saw ${new URL(request.url).pathname}`);
  }
}

// Bindings read at module scope, where workerd already holds them.
const atLoad = {
  greeting: importedEnv.GREETING,
  kv: importedEnv.KV,
  math: importedEnv.MATH,
};

const hex = (buffer) =>
  [...new Uint8Array(buffer)].map((b) => b.toString(16).padStart(2, "0")).join("");

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const q = (name) => url.searchParams.get(name);
    const answer = (value) => Response.json(value ?? null);
    switch (url.pathname) {
      case "/vars":
        return answer({ greeting: env.GREETING, empty: env.EMPTY });
      case "/service": {
        const viaFetch = await env.SELF.fetch("http://internal/inner?x=1");
        const tally = await env.MATH.tally();
        await tally.add(2);
        return answer({
          fetch: await viaFetch.text(),
          entrypointFetch: await (await env.MATH.fetch("http://internal/m")).text(),
          add: await env.MATH.add(2, 3),
          tally: await tally.add(5),
        });
      }
      case "/module-env": {
        await atLoad.kv.put(q("key"), atLoad.greeting);
        return answer({
          same: atLoad.kv === env.KV && atLoad.math === env.MATH,
          add: await atLoad.math.add(2, 3),
          stored: await env.KV.get(q("key")),
        });
      }
      case "/inner":
        return new Response(`inner ${url.search}`);
      case "/wait-until": {
        // The response goes out first; the write lands afterwards.
        const key = q("key");
        ctx.waitUntil(
          new Promise((resolve) => setTimeout(resolve, 500)).then(() =>
            env.KV.put(key, "done")
          ),
        );
        return answer({ immediate: await env.KV.get(key) });
      }
      case "/kv":
        return answer(await env.KV.get(q("key")));
      case "/crypto": {
        const data = new TextEncoder().encode("cells");
        const digest = hex(await crypto.subtle.digest("SHA-256", data));
        const key = await crypto.subtle.importKey(
          "raw",
          new TextEncoder().encode("secret"),
          { name: "HMAC", hash: "SHA-256" },
          false,
          ["sign", "verify"],
        );
        const mac = await crypto.subtle.sign("HMAC", key, data);
        const pair = await crypto.subtle.generateKey("Ed25519", false, ["sign", "verify"]);
        const signature = await crypto.subtle.sign("Ed25519", pair.privateKey, data);
        const aes = await crypto.subtle.generateKey(
          { name: "AES-GCM", length: 256 },
          false,
          ["encrypt", "decrypt"],
        );
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, aes, data);
        const opened = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, aes, sealed);
        return answer({
          digest,
          hmac: hex(mac),
          hmacVerifies: await crypto.subtle.verify("HMAC", key, mac, data),
          ed25519Verifies: await crypto.subtle.verify(
            "Ed25519",
            pair.publicKey,
            signature,
            data,
          ),
          aesRoundTrip: new TextDecoder().decode(opened),
          uuid: /^[0-9a-f-]{36}$/.test(crypto.randomUUID()),
        });
      }
      case "/stream": {
        // A response streamed through a TransformStream that uppercases each
        // chunk as the Worker writes it; the client reads the whole body.
        const { readable, writable } = new TransformStream({
          transform(chunk, controller) {
            controller.enqueue(chunk.toUpperCase());
          },
        });
        const writer = writable.getWriter();
        ctx.waitUntil((async () => {
          for (const part of ["one ", "two ", "three"]) {
            await writer.write(part);
            await new Promise((resolve) => setTimeout(resolve, 50));
          }
          await writer.close();
        })());
        return new Response(readable.pipeThrough(new TextEncoderStream()));
      }
      case "/compress": {
        const body = request.body.pipeThrough(new DecompressionStream("gzip"));
        return new Response(await new Response(body).text());
      }
      case "/rewrite":
        return new HTMLRewriter()
          .on("h1", {
            element(element) {
              element.setInnerContent("Rewritten");
              element.setAttribute("data-by", "celld");
            },
          })
          .on("a[href]", {
            element(element) {
              element.setAttribute("href", element.getAttribute("href").replace("http:", "https:"));
            },
          })
          .transform(
            new Response('<h1>Old</h1><a href="http://example.com/x">link</a>', {
              headers: { "content-type": "text/html" },
            }),
          );
      case "/cache": {
        const cache = caches.default;
        const key = new Request("http://cache.test/item");
        await cache.put(key, new Response("cached"));
        return answer({
          missed: (await cache.match(key)) === undefined,
          deleted: await cache.delete(key),
        });
      }
      case "/node": {
        const emitter = new EventEmitter();
        let heard = null;
        emitter.on("ping", (value) => (heard = value));
        emitter.emit("ping", 42);
        return answer({
          base64: Buffer.from("cells").toString("base64"),
          sha1: createHash("sha1").update("cells").digest("hex"),
          join: path.join("/a/b", "../c", "d.txt"),
          heard,
        });
      }
      case "/form": {
        const form = await request.formData();
        return answer({ name: form.get("name"), tags: form.getAll("tag") });
      }
      case "/redirect":
        return Response.redirect(new URL("/vars", url).toString(), 302);
      case "/tcp": {
        // One line to a TCP server and its one-line answer.
        const socket = connect({ hostname: "127.0.0.1", port: Number(q("port")) });
        const writer = socket.writable.getWriter();
        await writer.write(new TextEncoder().encode("ping\n"));
        const reply = await new Response(socket.readable).text();
        return answer({ reply });
      }
      case "/events": {
        // Server-sent events until the named one arrives.
        const source = new EventSource(q("url"));
        const seen = [];
        await new Promise((resolve) => {
          source.onmessage = (event) => seen.push(["message", event.data]);
          source.addEventListener("done", (event) => {
            seen.push(["done", event.data]);
            resolve();
          });
        });
        source.close();
        return answer(seen);
      }
      case "/channel": {
        const { port1, port2 } = new MessageChannel();
        const received = new Promise((resolve) => {
          port2.onmessage = (event) => resolve(event.data);
        });
        port1.postMessage({ list: [1, 2], when: new Date(0) });
        const data = await received;
        port1.close();
        port2.close();
        return answer({ list: data.list, cloned: data.when instanceof Date });
      }
      case "/wasm": {
        const instance = await WebAssembly.instantiate(adder);
        return answer(instance.exports.add(40, 2));
      }
      case "/timers": {
        const order = [];
        const cancelled = setTimeout(() => order.push("cancelled"), 10);
        clearTimeout(cancelled);
        await new Promise((resolve) => {
          let ticks = 0;
          const interval = setInterval(() => {
            ticks += 1;
            order.push(`tick ${ticks}`);
            if (ticks === 3) {
              clearInterval(interval);
              resolve();
            }
          }, 20);
        });
        await scheduler.wait(30);
        order.push("waited");
        return answer(order);
      }
      case "/decode": {
        // Multi-byte characters split across chunks decode whole.
        const bytes = new TextEncoder().encode("žluť kůň");
        const chunks = [bytes.slice(0, 1), bytes.slice(1, 5), bytes.slice(5)];
        const reader = new ReadableStream({
          start(controller) {
            for (const chunk of chunks) controller.enqueue(chunk);
            controller.close();
          },
        })
          .pipeThrough(new TextDecoderStream())
          .getReader();
        const parts = [];
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          parts.push(value);
        }
        return answer(parts.join(""));
      }
      case "/headers": {
        const response = new Response("cookies");
        response.headers.append("set-cookie", "a=1; Path=/");
        response.headers.append("set-cookie", "b=2; Path=/");
        response.headers.set("x-echo", request.headers.get("x-in") ?? "");
        return response;
      }
    }
    return new Response("unknown route", { status: 404 });
  },
};
