#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#295 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/aes_kw_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary without AES-KW too.
Moto supplies HTTP S3, not a real cloud service. celld uses its normal deploy,
startup storage probes, peer routing, and bucket durability paths. No dev mode
or test-only celld hooks are used. All processes and data are disposable.
"""

import contextlib
import json

from celld_s3 import durable, main, request


# The issue's reproduction, as workerd and Node answer it.
EXPECTED = {
    'wrap 4.1': '1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5',
    'unwrap 4.1': '00112233445566778899aabbccddeeff',
    'wrap 4.6': '28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21',
    'unwrap 4.6': '00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f',
    'oauth-provider round trip': 'wrapped 40 bytes, unwrapped key matches: true',
    'generateKey AES-KW': '{"kty":"oct","alg":"A256KW","key_ops":["wrapKey","unwrapKey"]}',
    'unwrap with wrong KEK': 'OperationError: AES-KW key unwrapping failed.',
}
WORKER = """
import { DurableObject } from 'cloudflare:workers';
const s = crypto.subtle;
const hex = (h) => Uint8Array.from(h.match(/../g), (b) => parseInt(b, 16));
const toHex = (buf) =>
  [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
const KW = { name: 'AES-KW' };
const vectors = {
  '4.1': {
    kek: '000102030405060708090a0b0c0d0e0f',
    key: '00112233445566778899aabbccddeeff',
    wrapped: '1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5',
  },
  '4.6': {
    kek: '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f',
    key: '00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f',
    wrapped: '28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21',
  },
};
async function step(fn) {
  try { return await fn(); } catch (e) { return `${e.name}: ${e.message}`; }
}
async function issue() {
  const out = {};
  for (const [name, v] of Object.entries(vectors)) {
    out[`wrap ${name}`] = await step(async () => {
      const kek = await s.importKey('raw', hex(v.kek), KW, false, ['wrapKey']);
      const key = await s.importKey('raw', hex(v.key), { name: 'AES-GCM' }, true, ['encrypt']);
      return toHex(await s.wrapKey('raw', key, kek, KW));
    });
    out[`unwrap ${name}`] = await step(async () => {
      const kek = await s.importKey('raw', hex(v.kek), KW, false, ['unwrapKey']);
      const key = await s.unwrapKey('raw', hex(v.wrapped), kek, KW,
        { name: 'AES-GCM' }, true, ['decrypt']);
      return toHex(await s.exportKey('raw', key));
    });
  }
  out['oauth-provider round trip'] = await step(async () => {
    const kek = await tokenKek('token');
    const grantKey = await s.generateKey({ name: 'AES-GCM', length: 256 }, true, ['encrypt', 'decrypt']);
    const wrapped = await s.wrapKey('raw', grantKey, kek, KW);
    const unwrapped = await s.unwrapKey('raw', wrapped, kek, KW,
      { name: 'AES-GCM' }, true, ['encrypt', 'decrypt']);
    const same = toHex(await s.exportKey('raw', unwrapped)) === toHex(await s.exportKey('raw', grantKey));
    return `wrapped ${wrapped.byteLength} bytes, unwrapped key matches: ${same}`;
  });
  out['generateKey AES-KW'] = await step(async () => {
    const k = await s.generateKey({ name: 'AES-KW', length: 256 }, true, ['wrapKey', 'unwrapKey']);
    return JSON.stringify(await s.exportKey('jwk', k), ['kty', 'alg', 'key_ops']);
  });
  out['unwrap with wrong KEK'] = await step(async () => {
    const kek = await s.importKey('raw', new Uint8Array(16), KW, false, ['unwrapKey']);
    await s.unwrapKey('raw', hex(vectors['4.1'].wrapped), kek, KW,
      { name: 'AES-GCM' }, true, ['decrypt']);
    return 'unwrapped (unexpected)';
  });
  return out;
}
// What @cloudflare/workers-oauth-provider 0.8.1 does: an HMAC of the token
// is the KEK for the grant's AES-GCM key.
async function tokenKek(token) {
  const hmacKey = await s.importKey('raw', new Uint8Array(32).fill(7),
    { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const derived = await s.sign('HMAC', hmacKey, new TextEncoder().encode(token));
  return s.importKey('raw', derived, KW, false, ['wrapKey', 'unwrapKey']);
}
// A grant as the provider stores it: the props encrypted under a fresh key,
// and only that key's AES-KW wrapping beside them.
export class Grants extends DurableObject {
  async fetch(request) {
    const kek = await tokenKek('token');
    if (new URL(request.url).pathname === '/grant') {
      const grantKey = await s.generateKey({ name: 'AES-GCM', length: 256 }, true, ['encrypt']);
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const props = await s.encrypt({ name: 'AES-GCM', iv }, grantKey,
        new TextEncoder().encode('user=alice'));
      const wrapped = await s.wrapKey('raw', grantKey, kek, KW);
      await this.ctx.storage.put('grant',
        { wrapped: toHex(wrapped), iv: toHex(iv), props: toHex(props) });
      return new Response(`stored ${wrapped.byteLength}`);
    }
    const grant = await this.ctx.storage.get('grant');
    const grantKey = await s.unwrapKey('raw', hex(grant.wrapped), kek, KW,
      { name: 'AES-GCM' }, false, ['decrypt']);
    const props = await s.decrypt({ name: 'AES-GCM', iv: hex(grant.iv) }, grantKey,
      hex(grant.props));
    return new Response(new TextDecoder().decode(props));
  }
}
export default {
  async fetch(request, env) {
    try {
      const path = new URL(request.url).pathname;
      if (path === '/grant' || path === '/redeem') {
        return await env.GRANTS.getByName('one').fetch(request);
      }
      return Response.json(await issue());
    } catch (e) {
      return new Response(`${e.code ?? e.name}: ${e.message}`,
        { status: e.code === 'owner_unreachable' ? 503 : 500 });
    }
  }
};
"""


def run(fleet, fixed):
    fleet.deploy(WORKER, {
        'name': 'aes-kw-s3', 'main': 'worker.js', 'compatibility_date': '2026-08-01',
        'durable_objects': {'bindings': [{'name': 'GRANTS', 'class_name': 'Grants'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Grants']}],
    })
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'first')
        for index, url in enumerate(urls):
            status, body = request(url + '/')
            assert status == 200, (status, body)
            answers = json.loads(body)
            if fixed:
                assert answers == EXPECTED, answers
            else:
                # The issue's answers: every import refused, and generateKey
                # with its own message.
                assert all(value.startswith('NotSupportedError: unsupported key ')
                           for value in answers.values()), answers
            print(f'{fleet.bucket}: node {index}: {json.dumps(answers)}', flush=True)
        status, body = durable(urls[0] + '/grant')
        if not fixed:
            assert status == 500 and 'NotSupportedError: unsupported key import' in body, (status, body)
            print(f'{fleet.bucket}: grant through node 0: HTTP {status} {body}', flush=True)
            return
        assert (status, body) == (200, 'stored 40'), (status, body)
        print('fixed: grant key wrapped and stored through node 0', flush=True)
        status, body = durable(urls[1] + '/redeem')
        assert (status, body) == (200, 'user=alice'), (status, body)
        print('fixed: grant key unwrapped through node 1: user=alice', flush=True)
        fleet.assert_durable_ltx()
    # Both nodes have been killed, not drained. New paths hold no local state.
    with contextlib.ExitStack() as stack:
        urls = fleet.nodes(stack, 'fresh')
        status, body = durable(urls[1] + '/redeem')
        assert (status, body) == (200, 'user=alice'), (status, body)
        print('fixed: both nodes lost; fresh local state unwrapped the grant from S3', flush=True)


if __name__ == '__main__':
    main(__doc__, run)
    print('PASS: normal celld servers, HTTP S3, RFC 3394 vectors, two-node wrap and unwrap, cold recovery')
