// The test starts the built binary on a generated Worker and talks to it over
// a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! `crypto.subtle` wraps and unwraps keys with AES-KW (RFC 3394). Import and
//! generate threw `NotSupportedError`, so `wrapKey` and `unwrapKey` could not
//! run, which broke every OAuth grant `@cloudflare/workers-oauth-provider`
//! issues: denoland/celld#295. The wrapped bytes below are the RFC's own
//! test vectors; the error names are what Node 26 and workerd answer.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test webcrypto_aes_kw
//! ```

mod common;

use common::DevServer;

const WRANGLER: &str =
    r#"{ "name": "aes-kw", "main": "worker.js", "compatibility_date": "2026-08-01" }"#;

/// Answers one `name=value` or `name=ErrorName` line per case.
const WORKER: &str = r#"
const s = crypto.subtle;
const hex = (h) => Uint8Array.from(h.match(/../g), (b) => parseInt(b, 16));
const toHex = (buf) =>
  [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
const KW = { name: "AES-KW" };
// RFC 3394 sections 4.1, 4.2 and 4.6: 128-, 192- and 256-bit KEKs.
const kek128 = "000102030405060708090a0b0c0d0e0f";
const kek192 = kek128 + "1011121314151617";
const kek256 = kek128 + "101112131415161718191a1b1c1d1e1f";
const data128 = "00112233445566778899aabbccddeeff";
const data256 = data128 + "000102030405060708090a0b0c0d0e0f";
const wrap = async (kek, data) => toHex(await s.wrapKey("raw",
  await s.importKey("raw", hex(data), { name: "AES-GCM" }, true, ["encrypt"]),
  await s.importKey("raw", hex(kek), KW, false, ["wrapKey"]), KW));
const unwrap = async (kek, wrapped) => toHex(await s.exportKey("raw",
  await s.unwrapKey("raw", hex(wrapped),
    await s.importKey("raw", hex(kek), KW, false, ["unwrapKey"]), KW,
    { name: "AES-GCM" }, true, ["decrypt"])));
const cases = {
  wrap128: () => wrap(kek128, data128),
  unwrap128: () => unwrap(kek128, "1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5"),
  wrap192: () => wrap(kek192, data128),
  wrap256: () => wrap(kek256, data256),
  unwrap256: () => unwrap(kek256,
    "28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21"),
  // The round trip @cloudflare/workers-oauth-provider 0.8.1 does per grant:
  // an HMAC output imported as the KEK, and a generated AES-GCM key.
  oauthProvider: async () => {
    const hmac = await s.importKey("raw", new Uint8Array(32).fill(7),
      { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const kek = await s.importKey("raw",
      await s.sign("HMAC", hmac, new TextEncoder().encode("token")),
      KW, false, ["wrapKey", "unwrapKey"]);
    const grant = await s.generateKey({ name: "AES-GCM", length: 256 }, true,
      ["encrypt", "decrypt"]);
    const wrapped = await s.wrapKey("raw", grant, kek, KW);
    const back = await s.unwrapKey("raw", wrapped, kek, KW, { name: "AES-GCM" },
      true, ["encrypt", "decrypt"]);
    const same = toHex(await s.exportKey("raw", back)) ===
      toHex(await s.exportKey("raw", grant));
    return `${wrapped.byteLength} ${same}`;
  },
  generate: async () => {
    const kek = await s.generateKey({ name: "AES-KW", length: 128 }, true,
      ["wrapKey", "unwrapKey"]);
    const key = await s.importKey("raw", hex(data256), { name: "AES-GCM" }, true,
      ["encrypt"]);
    const back = await s.unwrapKey("raw", await s.wrapKey("raw", key, kek, KW),
      kek, KW, { name: "AES-GCM" }, true, ["encrypt"]);
    return `${JSON.stringify(kek.algorithm)} ` +
      `${(await s.exportKey("raw", kek)).byteLength} ` +
      `${toHex(await s.exportKey("raw", back)) === data256}`;
  },
  wrongKek: () => unwrap("00".repeat(16), "1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5"),
  // RFC 3394 needs two 64-bit blocks; one would still wrap without the check.
  wrapOneBlock: async () => toHex(await s.wrapKey("raw",
    await s.importKey("raw", hex("0011223344556677"),
      { name: "HMAC", hash: "SHA-256" }, true, ["sign"]),
    await s.importKey("raw", hex(kek128), KW, false, ["wrapKey"]), KW)),
  // AES-KW wraps keys only.
  encrypt: async () => s.encrypt(KW,
    await s.importKey("raw", hex(kek128), KW, false, ["wrapKey"]), hex(data128)),
};
export default {
  async fetch() {
    const lines = [];
    for (const [name, run] of Object.entries(cases)) {
      try {
        lines.push(`${name}=${await run()}`);
      } catch (error) {
        lines.push(`${name}=${error.name}`);
      }
    }
    return new Response(lines.join("\n") + "\n");
  },
};
"#;

#[test]
fn aes_kw_wraps_and_unwraps_keys() {
    let project = tempfile::tempdir().expect("a project directory");
    std::fs::write(project.path().join("wrangler.jsonc"), WRANGLER).expect("wrangler.jsonc");
    std::fs::write(project.path().join("worker.js"), WORKER).expect("worker.js");
    let server = DevServer::start(project.path(), 128);
    let response = server
        .request("/", b"Connection: close\r\n")
        .expect("celld still listens");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body = response.split_once("\r\n\r\n").expect("a body").1;
    let expected = [
        "wrap128=1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5",
        "unwrap128=00112233445566778899aabbccddeeff",
        "wrap192=96778b25ae6ca435f92b5b97c050aed2468ab8a17ad84e5d",
        "wrap256=28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43b\
         fb988b9b7a02dd21",
        "unwrap256=00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f",
        "oauthProvider=40 true",
        r#"generate={"name":"AES-KW","length":128} 16 true"#,
        "wrongKek=OperationError",
        "wrapOneBlock=OperationError",
        "encrypt=NotSupportedError",
    ];
    assert_eq!(body.lines().collect::<Vec<_>>(), expected);
}
