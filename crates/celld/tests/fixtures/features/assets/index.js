// The Worker answers /api/*, rewrites one page through env.ASSETS, and
// answers any miss that is not a navigation.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/api/")) {
      return Response.json({ worker: url.pathname, method: request.method });
    }
    if (url.pathname === "/shout") {
      const page = await env.ASSETS.fetch(new URL("/docs/guide", url));
      return new Response((await page.text()).toUpperCase(), page);
    }
    return new Response(`worker miss ${url.pathname}`, { status: 404 });
  },
};
