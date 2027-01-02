// The test starts the built binary on a generated Worker and talks to it over
// a plain socket, outside the execution boundary.
#![allow(clippy::disallowed_methods)]

//! `crypto.subtle`'s secret keys: AES-KW (RFC 3394) wraps and unwraps keys,
//! and HMAC and AES keys import and export as `oct` JWKs. Import and generate threw
//! `NotSupportedError`, so `wrapKey` and `unwrapKey` could not run, which
//! broke every OAuth grant `@cloudflare/workers-oauth-provider` issues:
//! denoland/celld#295. The wrapped bytes below are the RFC's own
//! test vectors; the error names, the 192-bit AES ciphertexts and the JWK
//! members are what Node 26 answers.
//!
//! `celld dev` bundles with esbuild, found on `PATH` or in `CELLD_ESBUILD`:
//!
//! ```sh
//! cargo test -p celld --test webcrypto_secret_keys
//! ```

mod common;

use common::DevServer;

const WRANGLER: &str =
    r#"{ "name": "secret-keys", "main": "worker.js", "compatibility_date": "2026-08-01" }"#;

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
const HS256 = { name: "HMAC", hash: "SHA-256" };
// kek128 as a JWK, with `members` over it.
const oct = (members) => ({ kty: "oct", k: "AAECAwQFBgcICQoLDA0ODw", ...members });
// What `kek` wraps the RFC 3394 section 4.1 key data to.
const wrapWith = async (kek) => toHex(await s.wrapKey("raw",
  await s.importKey("raw", hex(data128), { name: "AES-GCM" }, true, ["encrypt"]),
  kek, KW));
async function aes192(algorithm) {
  const key = await s.importKey("raw", hex(kek192), algorithm.name, false,
    ["encrypt", "decrypt"]);
  const sealed = await s.encrypt(algorithm, key, hex(data128));
  const opened = toHex(await s.decrypt(algorithm, key, sealed));
  return `${toHex(sealed)} ${opened === data128}`;
}
// A JWK's members by name, so the order a runtime writes them in does not
// matter.
const jwkOf = async (key) => JSON.stringify(await s.exportKey("jwk", key),
  ["kty", "alg", "k", "key_ops", "ext"]);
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
  // An AES key of any other size is refused when it is imported, not later.
  import160: () => s.importKey("raw", new Uint8Array(20), KW, false, ["wrapKey"]),
  generate160: () => s.generateKey({ name: "AES-KW", length: 160 }, true, ["wrapKey"]),
  // Every AES mode takes a 192-bit key, as workerd's and Node's do.
  generate192: async () => JSON.stringify((await s.generateKey(
    { name: "AES-CBC", length: 192 }, true, ["encrypt"])).algorithm),
  gcm192: () => aes192({ name: "AES-GCM", iv: new Uint8Array(12) }),
  cbc192: () => aes192({ name: "AES-CBC", iv: new Uint8Array(16) }),
  ctr192: () => aes192({ name: "AES-CTR", counter: new Uint8Array(16), length: 64 }),
  // A wrapping key must be a key for the algorithm asked for, whatever its
  // usages say: only an AES-KW key wraps with AES-KW, and an AES-KW key
  // does not wrap with AES-GCM.
  kekIsGcm: async () => s.wrapKey("raw",
    await s.importKey("raw", hex(data128), { name: "AES-GCM" }, true, ["encrypt"]),
    await s.importKey("raw", hex(kek128), { name: "AES-GCM" }, false, ["wrapKey"]), KW),
  kekIsHmac: async () => s.unwrapKey("raw",
    hex("1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5"),
    await s.importKey("raw", hex(kek128), HS256, false, ["sign"]), KW,
    { name: "AES-GCM" }, true, ["encrypt"]),
  kekIsKw: async () => s.wrapKey("raw",
    await s.importKey("raw", hex(data128), { name: "AES-GCM" }, true, ["encrypt"]),
    await s.importKey("raw", hex(kek128), KW, false, ["wrapKey"]),
    { name: "AES-GCM", iv: new Uint8Array(12) }),
  // Secret keys cross as `oct` JWKs, with the JOSE `alg` of their
  // algorithm and length, or of their hash.
  jwkKw: async () => jwkOf(
    await s.importKey("raw", hex(kek128), KW, true, ["wrapKey", "unwrapKey"])),
  jwkGcm192: async () => jwkOf(
    await s.importKey("raw", hex(kek192), { name: "AES-GCM" }, true, ["encrypt"])),
  jwkHmac: async () => jwkOf(
    await s.importKey("raw", hex(data128), { name: "HMAC", hash: "SHA-1" }, true,
      ["sign"])),
  jwkImport: async () => {
    const kek = await s.importKey("jwk", oct({ alg: "A128KW" }), KW, false, ["wrapKey"]);
    return wrapWith(kek);
  },
  // A 150 KiB HMAC key: one spread call to String.fromCharCode would pass
  // the engine's argument limit.
  jwkLargeHmac: async () => {
    const raw = new Uint8Array(150 * 1024).map((_, i) => i * 7);
    const jwk = await s.exportKey("jwk",
      await s.importKey("raw", raw, HS256, true, ["sign"]));
    const back = await s.importKey("jwk", jwk, HS256, true, ["sign"]);
    const same = new Uint8Array(await s.exportKey("raw", back))
      .every((b, i) => b === raw[i]);
    return `${jwk.k.length} ${same}`;
  },
  // wrapKey and unwrapKey carry a JWK as its JSON bytes.
  jwkWrapped: async () => {
    const kek = await s.importKey("raw", hex(kek256), { name: "AES-GCM" }, false,
      ["wrapKey", "unwrapKey"]);
    const gcm = { name: "AES-GCM", iv: new Uint8Array(12) };
    const wrapped = await s.wrapKey("jwk",
      await s.importKey("raw", hex(kek128), KW, true, ["wrapKey"]), kek, gcm);
    return wrapWith(await s.unwrapKey("jwk", wrapped, kek, gcm, KW, false,
      ["wrapKey"]));
  },
  // AES-KW wraps a JWK too, its JSON padded with spaces to whole 64-bit
  // blocks, so 86 bytes of JSON wrap to 96.
  jwkWrappedKw: async () => {
    const kek = await s.importKey("raw", hex(kek128), KW, false, ["wrapKey", "unwrapKey"]);
    const wrapped = await s.wrapKey("jwk",
      await s.importKey("raw", hex(data128), HS256, true, ["sign"]), kek, KW);
    const back = await s.unwrapKey("jwk", wrapped, kek, KW, HS256, true, ["sign"]);
    return `${wrapped.byteLength} ${toHex(await s.exportKey("raw", back))}`;
  },
  // Each member that disagrees with the import is a DataError.
  jwkNoKty: () => s.importKey("jwk", { k: oct().k }, KW, false, ["wrapKey"]),
  jwkAesLength: () => s.importKey("jwk", oct({ k: "AAECAwQFBgcICQoLDA0ODxAREhM" }),
    KW, false, ["wrapKey"]),
  jwkAlgMode: () => s.importKey("jwk", oct({ alg: "A128GCM" }), KW, false, ["wrapKey"]),
  jwkAlgLength: () => s.importKey("jwk", oct({ alg: "A256KW" }), KW, false, ["wrapKey"]),
  jwkHmacAlg: () => s.importKey("jwk", oct({ alg: "HS512" }), HS256, false, ["sign"]),
  jwkKeyOpsTwice: () => s.importKey("jwk", oct({ key_ops: ["wrapKey", "wrapKey"] }),
    KW, false, ["wrapKey"]),
  jwkUse: () => s.importKey("jwk", oct({ use: "sig" }), KW, false, ["wrapKey"]),
  jwkHmacUse: () => s.importKey("jwk", oct({ use: "enc" }), HS256, false, ["sign"]),
  jwkKeyOps: () => s.importKey("jwk", oct({ key_ops: ["unwrapKey"] }), KW, false,
    ["wrapKey"]),
  jwkExt: () => s.importKey("jwk", oct({ ext: false }), KW, true, ["wrapKey"]),
  // An HMAC `length` may leave off up to 7 bits of the key's last byte, in
  // either format, and the key reports it; anything else is a DataError, as
  // is an empty key.
  hmacLength: async () => (await Promise.all([
    s.importKey("raw", hex("000102"), { ...HS256, length: 17 }, false, ["sign"]),
    s.importKey("jwk", oct({ k: "AAEC" }), { ...HS256, length: 24 }, false, ["sign"]),
  ])).map((key) => key.algorithm.length).join(" "),
  hmacLengthShort: () => s.importKey("raw", hex("000102"), { ...HS256, length: 16 },
    false, ["sign"]),
  hmacLengthLong: () => s.importKey("jwk", oct({ k: "AAEC" }), { ...HS256, length: 25 },
    false, ["sign"]),
  hmacEmpty: () => s.importKey("raw", new Uint8Array(), HS256, false, ["sign"]),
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
fn secret_keys_wrap_import_and_export() {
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
        "wrap256=28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21",
        "unwrap256=00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f",
        "oauthProvider=40 true",
        r#"generate={"name":"AES-KW","length":128} 16 true"#,
        "wrongKek=OperationError",
        "wrapOneBlock=OperationError",
        "encrypt=NotSupportedError",
        "import160=DataError",
        "generate160=OperationError",
        r#"generate192={"name":"AES-CBC","length":192}"#,
        "gcm192=db1230b8f318425b0bdbe89d3b17cb396c864f0e916e6fe66995849303e16991 true",
        "cbc192=dda97ca4864cdfe06eaf70a0ec0d71911e399f35ba12a271545e8839d804120c true",
        "ctr192=917373b15826c3554b0f7c9cf4dc78f8 true",
        "kekIsGcm=InvalidAccessError",
        "kekIsHmac=InvalidAccessError",
        "kekIsKw=InvalidAccessError",
        r#"jwkKw={"kty":"oct","alg":"A128KW","k":"AAECAwQFBgcICQoLDA0ODw","key_ops":["wrapKey","unwrapKey"],"ext":true}"#,
        r#"jwkGcm192={"kty":"oct","alg":"A192GCM","k":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYX","key_ops":["encrypt"],"ext":true}"#,
        r#"jwkHmac={"kty":"oct","alg":"HS1","k":"ABEiM0RVZneImaq7zN3u_w","key_ops":["sign"],"ext":true}"#,
        "jwkImport=1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5",
        "jwkLargeHmac=204800 true",
        "jwkWrapped=1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5",
        "jwkWrappedKw=96 00112233445566778899aabbccddeeff",
        "jwkNoKty=DataError",
        "jwkAesLength=DataError",
        "jwkAlgMode=DataError",
        "jwkAlgLength=DataError",
        "jwkHmacAlg=DataError",
        "jwkKeyOpsTwice=DataError",
        "jwkUse=DataError",
        "jwkHmacUse=DataError",
        "jwkKeyOps=DataError",
        "jwkExt=DataError",
        "hmacLength=17 24",
        "hmacLengthShort=DataError",
        "hmacLengthLong=DataError",
        "hmacEmpty=DataError",
    ];
    assert_eq!(body.lines().collect::<Vec<_>>(), expected);
}
