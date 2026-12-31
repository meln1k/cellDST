// Web Crypto implementation for the embedded runtime.
//
// The common WebCrypto paths use typed-array host ops.
// Cells keeps a second, JSON-shaped op for Workers-compatible algorithms that
// require structured arguments (RSA-OAEP, ECDSA, and Ed25519).
(function () {
  const _randomValues = $$randomValues;
  const _digest = $$digest;
  const _hmacSign = $$hmacSign;
  const _hmacVerify = $$hmacVerify;
  const _aesEncrypt = $$aesEncrypt;
  const _aesDecrypt = $$aesDecrypt;
  // atob_btoa.js runs first. Captured now, so a Worker that replaces the
  // globals cannot change what a JWK's `k` decodes to.
  const _atob = atob;
  const _btoa = btoa;

  // MD5 is not in the Web Crypto spec; Cloudflare accepts it for `digest`,
  // and the host op has always implemented it.
  const _DIGEST_ALGS = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512", "MD5",
  ]);
  // The AES modes `encrypt` and `decrypt` accept. Both test against this one
  // set, so neither can grow a mode the other refuses. AES-KW is an AES key
  // too, but Web Crypto lets it only wrap and unwrap.
  const _AES_MODES = new Set(["AES-GCM", "AES-CBC", "AES-CTR"]);
  const _AES_KEY_ALGS = new Set([..._AES_MODES, "AES-KW"]);
  // Every AES key is 128, 192 or 256 bits, whichever mode it is for.
  const _AES_KEY_BYTES = new Set([16, 24, 32]);
  const _SECRET_KEY_ALGS = new Set(["HMAC", ..._AES_KEY_ALGS]);
  // Cloudflare accepts its own pre-standard curve spellings beside the
  // standard ones.
  const _curveName = (curve) =>
    curve === "NODE-ED25519" ? "Ed25519" : String(curve ?? "");
  // The curves celld carries, under every spelling Web Crypto and Node use.
  const _EC_CURVES = {
    "P-256": "P-256", "prime256v1": "P-256", "secp256r1": "P-256",
    "P-384": "P-384", "secp384r1": "P-384",
    "P-521": "P-521", "secp521r1": "P-521",
  };
  const _canonicalEcCurve = (curve) => _EC_CURVES[_curveName(curve)];
  // The asymmetric algorithms, as the uppercased name `_algorithmName`
  // produces mapped to the spelling `key.algorithm.name` reports. The
  // uppercased form is for lookup only: echoing it back names an algorithm
  // no library recognizes, because `RSASSA-PKCS1-V1_5` is not the Web
  // Crypto spelling of `RSASSA-PKCS1-v1_5`.
  const _ASYM_NAMES = {
    "RSASSA-PKCS1-V1_5": "RSASSA-PKCS1-v1_5",
    "RSA-OAEP": "RSA-OAEP",
    "RSA-PSS": "RSA-PSS",
    "ECDSA": "ECDSA",
    "ECDH": "ECDH",
    "ED25519": "Ed25519",
    // Cloudflare's pre-standard spelling reports itself back, because a
    // caller that asked with it matches on what it asked for -- which is
    // what the upstream `eddsa_test` group pins.
    "NODE-ED25519": "NODE-ED25519",
    "X25519": "X25519",
  };
  // The one signature algorithm over Curve25519, under both spellings. Its
  // two names share every host op, so sign, verify and generate look the
  // algorithm up here rather than testing two strings each.
  const _ED25519_ALGS = new Set(["ED25519", "NODE-ED25519"]);
  // The Secure Curves, whose `raw` Web Crypto form is the bare 32-byte
  // public point rather than a DER document.
  const _OKP_CURVES = { "ED25519": "Ed25519", "NODE-ED25519": "Ed25519",
    "X25519": "X25519" };
  // Algorithms whose keys are asymmetric, whatever celld can then *do* with
  // them: import validates the key, and an unsupported operation throws
  // later at sign/verify/encrypt rather than here. Derived from the table
  // above, not written twice: an algorithm that imports but has no reported
  // spelling would report the uppercased lookup key.
  const _ASYM_ALGS = new Set(Object.keys(_ASYM_NAMES));

  function _toBuf(data) {
    if (data instanceof ArrayBuffer) return new Uint8Array(data);
    if (ArrayBuffer.isView(data)) {
      return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    }
    throw new TypeError("expected an ArrayBuffer or ArrayBufferView");
  }

  function _algorithmName(algorithm) {
    return String(
      typeof algorithm === "string" ? algorithm : algorithm?.name || "",
    ).toUpperCase();
  }

  function _hashName(hash) {
    return _algorithmName(
      typeof hash === "string" ? hash : hash?.name || "SHA-256",
    );
  }

  function _notSupported(message) {
    return new DOMException(message, "NotSupportedError");
  }

  function _operationError(message) {
    return new DOMException(message, "OperationError");
  }

  function _rsaOaepLabel(algorithm) {
    const label = _toBuf(algorithm?.label ?? new Uint8Array());
    try {
      new TextDecoder("utf-8", { fatal: true }).decode(label);
    } catch {
      throw _notSupported("RSA-OAEP labels must contain UTF-8 bytes");
    }
    return Array.from(label);
  }

  class CryptoKey {
    constructor(type, algorithm, extractable, usages, material) {
      Object.defineProperties(this, {
        type: { value: type, enumerable: true },
        algorithm: { value: algorithm, enumerable: true },
        extractable: { value: Boolean(extractable), enumerable: true },
        usages: { value: Object.freeze(Array.from(usages || [])), enumerable: true },
        __celldMaterial: { value: material },
      });
    }
    get [Symbol.toStringTag]() { return "CryptoKey"; }
  }

  function _makeKey(type, algorithm, extractable, usages, material) {
    return new CryptoKey(type, algorithm, extractable, usages, material);
  }

  // Web Crypto reports a key's algorithm as its *KeyAlgorithm dictionary,
  // built from the parsed key, not as the request the caller passed. An
  // RSA key carries RsaHashedKeyAlgorithm: the modulus length, the public
  // exponent as bytes, and the hash as `{ name }`. An EC key carries its
  // curve. A JOSE library reads `algorithm.hash.name` and `modulusLength`
  // to validate an RS256 key before it ever calls verify(), so a key that
  // echoes the request's hash string fails with a TypeError. The host
  // parses every asymmetric key, so its details are the source here.
  //
  // `algorithm` is the caller's request, or null when there is none -- a
  // node:crypto KeyObject crossing to Web Crypto has only the parsed key.
  // RSA is the one algorithm whose hash the key itself does not carry, so
  // the request is the only source for it and a missing one means SHA-256.
  function _keyAlgorithm(name, algorithm, keyType, details) {
    const reported = { name: _ASYM_NAMES[_algorithmName(name)] ?? name };
    if (keyType === "rsa") {
      // The exponent is reported as a Uint8Array, which is what
      // `crypto_preserve_public_exponent` fixed upstream -- an ArrayBuffer
      // here is the bug that flag names. The host sends a decimal string,
      // because JSON cannot carry the BigInt the exponent can reach.
      const exponent = [];
      for (let n = BigInt(details.publicExponent); n; n >>= 8n) {
        exponent.unshift(Number(n & 255n));
      }
      reported.modulusLength = details.modulusLength;
      reported.publicExponent = Uint8Array.from(exponent);
      reported.hash = { name: _hashName(algorithm?.hash) };
    } else if (keyType === "ec") {
      // The host names the curve as node:crypto does; Web Crypto spells it
      // as the caller did, so map it back.
      reported.namedCurve =
        _canonicalEcCurve(details.namedCurve) ?? details.namedCurve;
    } else if (algorithm?.namedCurve !== undefined) {
      // Ed25519 and X25519 have one curve each, so the parsed key carries
      // no curve to report. Cloudflare still puts `namedCurve` on such a
      // key, and a caller that asked with `NODE-ED25519` matches on the
      // spelling it used, so the request's curve passes through.
      reported.namedCurve = algorithm.namedCurve;
    }
    return reported;
  }

  function _extra(operation, input) {
    return JSON.parse(__crypto_operation(operation, JSON.stringify(input)));
  }

  const _AES_GCM_TAG_LENGTHS = new Set([96, 104, 112, 120, 128]);
  const _RSA_OAEP_HASHES = new Set([
    "SHA-1", "SHA-256", "SHA-384", "SHA-512",
  ]);

  // All three modes take the same typed-array host ops: the key, the IV or
  // counter block, and the data are all bytes, so nothing here crosses as
  // JSON. CBC is PKCS#7-padded and CTR is its own inverse, so `encrypting`
  // only matters for CBC.
  //
  // AES-CTR names its IV `counter`, and that block belongs to the caller.
  // The host copies every view it is given, so nothing on this path can
  // increment the caller's block in place.
  //
  // AES-GCM reports a failure by returning nothing, and this turns that into
  // the `OperationError` the Web Crypto specification names. The block modes
  // throw from the host with the cause, so they never reach that branch.
  function _aes(name, algorithm, key, data, encrypting) {
    if (name === "AES-GCM" && _toBuf(algorithm.iv).byteLength === 0) {
      throw new DOMException("AES-GCM IV must not be empty.", "OperationError");
    }
    const tagLength = name === "AES-GCM"
      ? Number(algorithm.tagLength ?? 128)
      : 128;
    if (name === "AES-GCM" && !_AES_GCM_TAG_LENGTHS.has(tagLength)) {
      throw _operationError("unsupported AES-GCM tagLength: " + tagLength);
    }
    const run = encrypting ? _aesEncrypt : _aesDecrypt;
    const out = run(
      name,
      key.__celldMaterial.bytes,
      _toBuf(name === "AES-CTR" ? algorithm.counter : algorithm.iv),
      _toBuf(data),
      name === "AES-GCM"
        ? _toBuf(algorithm.additionalData ?? new Uint8Array())
        : new Uint8Array(),
      tagLength / 8,
    );
    if (!out) {
      throw _operationError(
        name + (encrypting ? " encrypt failed" : " decrypt failed"),
      );
    }
    return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
  }

  // AES-KW (RFC 3394) works in 64-bit blocks and needs at least two of them,
  // and a wrapped key carries one more for the integrity check, so the
  // lengths are checked here, by name. It rides the AES host ops, where
  // encrypting wraps and decrypting unwraps, and reports a failed integrity
  // check by returning nothing, as AES-GCM does.
  function _aesKw(key, data, wrapping) {
    const bytes = _toBuf(data);
    const min = wrapping ? 16 : 24;
    if (bytes.byteLength % 8 !== 0 || bytes.byteLength < min) {
      throw _operationError(
        (wrapping ? "AES-KW input" : "AES-KW wrapped key") +
          ` must be a multiple of 8 bytes and at least ${min} bytes`,
      );
    }
    const empty = new Uint8Array();
    const out = (wrapping ? _aesEncrypt : _aesDecrypt)(
      "AES-KW", key.__celldMaterial.bytes, empty, bytes, empty, 0);
    if (!out) {
      throw _operationError(
        wrapping ? "AES-KW key wrapping failed." : "AES-KW key unwrapping failed.");
    }
    return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
  }

  // The algorithms that wrap keys some other way than with `encrypt` and
  // unwrap them some other way than with `decrypt`. AES-KW has no encrypt
  // or decrypt at all. It wraps whole 64-bit blocks, so a JWK's JSON is
  // padded with spaces to the next one, as Node does; JSON.parse skips them
  // on unwrap.
  const _KEY_WRAPPERS = {
    "AES-KW": {
      wrap: (key, data) => _aesKw(key, data, true),
      unwrap: (key, data) => _aesKw(key, data, false),
      jsonBlockBytes: 8,
    },
  };

  function _dataError(message) {
    return new DOMException(message, "DataError");
  }

  // A secret key from its bytes, whichever format they came in. An AES key
  // is 128, 192 or 256 bits. An HMAC key is not empty, and a stated
  // `length` may leave off up to 7 bits of its last byte, which the key
  // then reports, as the spec's HMAC import says.
  function _secretKey(name, raw, algorithm, extractable, usages) {
    let length = raw.byteLength * 8;
    if (_AES_KEY_ALGS.has(name) && !_AES_KEY_BYTES.has(raw.byteLength)) {
      throw _dataError(
        "Imported AES key length must be 128, 192, or 256 bits but " +
          `provided ${length}.`);
    }
    if (name === "HMAC") {
      if (length === 0) throw _dataError("HMAC key is empty");
      if (algorithm?.length !== undefined) {
        const requested = Number(algorithm.length);
        if (!(requested <= length && requested > length - 8)) {
          throw _dataError(
            `HMAC length ${requested} does not fit a ${length}-bit key`);
        }
        length = requested;
      }
    }
    const normalized = name === "HMAC"
      ? { name, hash: { name: _hashName(algorithm?.hash) }, length }
      : { name, length };
    return _makeKey("secret", normalized, extractable, usages, { bytes: raw });
  }

  // A secret key's JWK, both ways. `k` is base64url without padding; `alg`
  // is the JOSE name of an HMAC key's hash or an AES key's mode and length,
  // and a key with no JOSE name, such as HMAC over MD5, has none.
  const _SECRET_JWK_ALGS = {
    "HMAC": { "SHA-1": "HS1", "SHA-256": "HS256", "SHA-384": "HS384",
      "SHA-512": "HS512" },
    "AES-GCM": { 16: "A128GCM", 24: "A192GCM", 32: "A256GCM" },
    "AES-CBC": { 16: "A128CBC", 24: "A192CBC", 32: "A256CBC" },
    "AES-CTR": { 16: "A128CTR", 24: "A192CTR", 32: "A256CTR" },
    "AES-KW": { 16: "A128KW", 24: "A192KW", 32: "A256KW" },
  };
  function _secretJwkAlg(name, byteLength, hash) {
    return _SECRET_JWK_ALGS[name][name === "HMAC" ? hash : byteLength];
  }

  // The binary string builds in 32 KiB chunks, because spreading a large
  // HMAC key into one call would pass the engine's argument limit.
  function _secretKeyToJwk(key) {
    const bytes = key.__celldMaterial.bytes;
    let binary = "";
    for (let i = 0; i < bytes.length; i += 0x8000) {
      binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
    }
    // Members in the order workerd writes them.
    const jwk = {
      kty: "oct",
      key_ops: Array.from(key.usages),
      alg: _secretJwkAlg(key.algorithm.name, bytes.byteLength,
        _hashName(key.algorithm.hash)),
      ext: true,
      k: _btoa(binary).replace(/\+/g, "-").replace(/\//g, "_")
        .replace(/=+$/, ""),
    };
    if (jwk.alg === undefined) delete jwk.alg;
    return jwk;
  }

  // The bytes of a secret key's JWK, once its members agree with the
  // import: an `oct` key, a `use` for this kind of key, distinct `key_ops`
  // that cover the usages asked for, no `ext: false` behind an extractable
  // import, and the `alg` this algorithm, hash and length name. Each is the
  // DataError Web Crypto names. `k` decodes through the forgiving `atob`,
  // so, as in Node, a padded or standard-alphabet `k` still imports.
  function _secretJwkBytes(name, jwk, algorithm, extractable, usages) {
    if (jwk?.kty !== "oct") throw _dataError("JWK kty must be \"oct\"");
    if (typeof jwk.k !== "string") throw _dataError("JWK k must be base64url");
    let raw;
    try {
      const binary = _atob(jwk.k.replace(/-/g, "+").replace(/_/g, "/"));
      raw = Uint8Array.from(binary, (char) => char.charCodeAt(0));
    } catch {
      throw _dataError("JWK k must be base64url");
    }
    if (jwk.use !== undefined && jwk.use !== (name === "HMAC" ? "sig" : "enc")) {
      throw _dataError("JWK use does not fit " + name);
    }
    if (jwk.key_ops !== undefined && (!Array.isArray(jwk.key_ops) ||
        new Set(jwk.key_ops).size !== jwk.key_ops.length ||
        !Array.from(usages || []).every((u) => jwk.key_ops.includes(u)))) {
      throw _dataError("JWK key_ops must be distinct and cover the usages");
    }
    if (jwk.ext === false && extractable) {
      throw _dataError("JWK ext is false but the key is extractable");
    }
    if (jwk.alg !== undefined &&
        jwk.alg !== _secretJwkAlg(name, raw.byteLength,
          _hashName(algorithm?.hash))) {
      throw _dataError("JWK alg does not match " + name);
    }
    return raw;
  }

  function _requireKeyFor(algorithm, key, role) {
    const name = _algorithmName(algorithm);
    if (_algorithmName(key?.algorithm) !== name) {
      throw new DOMException(
        `${name} ${role} key must be an ${name} key`, "InvalidAccessError");
    }
  }

  class SubtleCrypto {
    get [Symbol.toStringTag]() { return "SubtleCrypto"; }

    async digest(algorithm, data) {
      const name = _algorithmName(algorithm);
      if (!_DIGEST_ALGS.has(name)) {
        throw _notSupported("unsupported digest algorithm: " + name);
      }
      const out = _digest(name, _toBuf(data));
      return out.buffer.slice(out.byteOffset, out.byteOffset + out.byteLength);
    }

    async importKey(format, keyData, algorithm, extractable, usages) {
      const name = _algorithmName(algorithm);
      if (format === "raw" && (name === "HKDF" || name === "PBKDF2")) {
        // The spec makes KDF secrets non-extractable, so the password
        // material cannot come back out through exportKey.
        if (extractable) {
          throw new DOMException(
            name + " keys must not be extractable", "SyntaxError");
        }
        return _makeKey(
          "secret", { name }, false, usages,
          { bytes: _toBuf(keyData).slice() },
        );
      }
      if (format === "raw" && _SECRET_KEY_ALGS.has(name)) {
        return _secretKey(
          name, _toBuf(keyData).slice(), algorithm, extractable, usages);
      }
      if (format === "jwk" && _SECRET_KEY_ALGS.has(name)) {
        const raw = _secretJwkBytes(
          name, keyData, algorithm, extractable, usages);
        return _secretKey(name, raw, algorithm, extractable, usages);
      }
      // A Secure Curves public key has a `raw` form: the 32-byte point on
      // its own. It is checked before the asymmetric block below, because
      // that block reads `raw` bytes as a DER document and can only report a
      // parse failure for them.
      if (format === "raw" && _OKP_CURVES[name] !== undefined) {
        const imported = _extra("asym-key-import", {
          key: Array.from(_toBuf(keyData)),
          format: "raw",
          type: _OKP_CURVES[name],
          visibility: "public",
          passphrase: null,
        });
        return _makeKey(
          "public",
          _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
          extractable,
          usages,
          {
            bytes: Uint8Array.from(imported.der),
            keyType: imported.keyType,
            details: imported.details,
          },
        );
      }
      // A JWK's `alg` names the algorithm it was made for. Anything that is
      // not a string is not an algorithm name, and importing it would leave
      // a key claiming to be something it cannot be. Web Crypto ignores a
      // mismatched `alg` on EC keys, so only the type is checked here.
      if (format === "jwk" && keyData?.alg !== undefined &&
          typeof keyData.alg !== "string") {
        throw new DOMException(
          `Unrecognized or unimplemented algorithm "${String(keyData.alg)}"`,
          "NotSupportedError",
        );
      }
      // Asymmetric keys go through the same host import node:crypto uses, so
      // the CryptoKey carries the key type and details beside its bytes.
      // KeyObject.from() then sees a real asymmetric key rather than opaque
      // material, and the key is validated at import instead of at first use.
      if (
        (format === "spki" || format === "pkcs8" ||
          format === "jwk") &&
        _ASYM_ALGS.has(name)
      ) {
        const jwk = format === "jwk";
        const visibility =
          format === "pkcs8" || (jwk && keyData?.d !== undefined)
            ? "private"
            : "public";
        const imported = _extra("asym-key-import", {
          key: jwk ? keyData : Array.from(_toBuf(keyData)),
          format: jwk ? "jwk" : "der",
          type: jwk ? null : format,
          visibility,
          passphrase: null,
        });
        return _makeKey(
          visibility,
          _keyAlgorithm(name, algorithm, imported.keyType, imported.details),
          extractable,
          usages,
          {
            bytes: Uint8Array.from(imported.der),
            keyType: imported.keyType,
            details: imported.details,
          },
        );
      }
      throw _notSupported("unsupported key import");
    }

    async exportKey(format, key) {
      // The `raw` form of a Secure Curves public key is its 32-byte point.
      // The branch below answers every `raw` request from the stored bytes,
      // which for an asymmetric key are its SPKI document -- so without this
      // arm an X25519 peer key exports as 44 bytes that no counterpart can
      // read, and nothing reports an error.
      if (format === "raw" && key?.type === "public" &&
          (key.__celldMaterial?.keyType === "ed25519" ||
            key.__celldMaterial?.keyType === "x25519")) {
        if (!key.extractable) {
          throw new DOMException("key is not extractable", "InvalidAccessError");
        }
        return Uint8Array.from(_extra("asym-key-raw-public", {
          der: Array.from(key.__celldMaterial.bytes),
        }).bytes).buffer;
      }
      if (format === "raw" && key?.__celldMaterial?.bytes) {
        if (!key.extractable) {
          throw new DOMException("key is not extractable", "InvalidAccessError");
        }
        const raw = key.__celldMaterial.bytes;
        return raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength);
      }
      if (format === "jwk" && key?.type === "secret" &&
          _SECRET_KEY_ALGS.has(key.algorithm?.name)) {
        if (!key.extractable) {
          throw new DOMException("key is not extractable", "InvalidAccessError");
        }
        return _secretKeyToJwk(key);
      }
      if (format === "jwk" && key?.__celldMaterial?.jwk) {
        if (!key.extractable) {
          throw new DOMException("key is not extractable", "InvalidAccessError");
        }
        return structuredClone(key.__celldMaterial.jwk);
      }
      // Asymmetric keys export from their normalized DER: spki and pkcs8 as
      // they are stored, jwk through the host.
      const material = key?.__celldMaterial;
      if (material?.keyType !== undefined) {
        if (!key.extractable) {
          throw new DOMException("key is not extractable", "InvalidAccessError");
        }
        const visibility = key.type;
        if (format === "jwk") {
          return _extra("asym-key-export", {
            der: Array.from(material.bytes),
            visibility,
          }).jwk;
        }
        if ((format === "spki" && visibility === "public") ||
            (format === "pkcs8" && visibility === "private")) {
          const der = material.bytes;
          return der.buffer.slice(der.byteOffset, der.byteOffset + der.byteLength);
        }
      }
      throw _notSupported("unsupported key export");
    }

    // Cloudflare's extension, not Web Crypto: a constant-time compare for
    // signatures and MACs, where `===` on a decoded string leaks by timing.
    // Equal lengths are required, so this cannot be used to probe length.
    timingSafeEqual(a, b) {
      const left = _toBuf(a), right = _toBuf(b);
      if (left.byteLength !== right.byteLength) {
        throw new TypeError(
          "Input buffers must have the same byte length");
      }
      return $$timingSafeEqual(left, right);
    }

    // ECDH. `length` may be null or undefined, a recent spec change: the
    // shared secret is the curve's field size, so there is a right answer
    // without being told one. A shorter length truncates, as the spec says.
    // HKDF and PBKDF2 have no natural output size, so for them a missing
    // or unaligned length is the OperationError the spec names.
    async deriveBits(algorithm, baseKey, length) {
      const name = _algorithmName(algorithm);
      if (name === "HKDF" || name === "PBKDF2") {
        const bits = Number(length);
        if (!Number.isInteger(bits) || bits <= 0 || bits % 8 !== 0) {
          throw _operationError(
            name + " length must be a positive multiple of 8 bits");
        }
        const hash = _hashName(algorithm?.hash);
        if (!_DIGEST_ALGS.has(hash)) {
          throw _notSupported("unsupported " + name + " hash: " + hash);
        }
        const ikm = baseKey.__celldMaterial.bytes;
        const salt = _toBuf(algorithm?.salt ?? new Uint8Array());
        let out;
        if (name === "HKDF") {
          out = $$hkdf(
            hash, ikm, salt,
            _toBuf(algorithm?.info ?? new Uint8Array()), bits / 8);
          if (!out) {
            throw _operationError("HKDF length is too large for the hash");
          }
        } else {
          const iterations = Number(algorithm?.iterations);
          if (!Number.isInteger(iterations) || iterations <= 0) {
            throw _operationError(
              "PBKDF2 iterations must be a positive integer");
          }
          out = $$pbkdf2(hash, ikm, salt, iterations, bits / 8);
        }
        return out.buffer.slice(
          out.byteOffset, out.byteOffset + out.byteLength);
      }
      if (name !== "ECDH" && name !== "X25519") {
        throw _notSupported("unsupported derive algorithm: " + name);
      }
      const publicKey = algorithm?.public;
      if (!publicKey || publicKey.type !== "public") {
        throw new TypeError(name + " requires a public key in algorithm.public");
      }
      // X25519 carries no `namedCurve`, so it cannot ride the curve match
      // `ecdh-derive` runs; its op is separate for that reason alone. Both
      // answer the raw shared secret, so everything below is shared.
      const shared = Uint8Array.from(_extra(
        name === "X25519" ? "x25519-derive" : "ecdh-derive", {
          private: Array.from(_toBuf(baseKey.__celldMaterial.bytes)),
          public: Array.from(_toBuf(publicKey.__celldMaterial.bytes)),
        }).bytes);
      if (length === null || length === undefined) return shared.buffer;
      const bytes = Number(length) / 8;
      if (!Number.isInteger(bytes) || bytes < 0 || bytes > shared.byteLength) {
        throw _operationError("requested length exceeds the derived secret");
      }
      return shared.slice(0, bytes).buffer;
    }

    async deriveKey(algorithm, baseKey, derived, extractable, usages) {
      const name = _algorithmName(derived);
      // An HMAC key with no stated length defaults to its hash's block
      // size, which is what the spec's getKeyLength returns.
      const length = derived?.length ??
        (_AES_KEY_ALGS.has(name)
          ? 256
          : name === "HMAC"
            ? ({ "SHA-384": 1024, "SHA-512": 1024 }[
              _hashName(derived?.hash)] ?? 512)
            : null);
      const bits = await this.deriveBits(algorithm, baseKey, length);
      return this.importKey(
        "raw", bits, derived, extractable, usages);
    }

    async generateKey(algorithm, extractable, usages) {
      const name = _algorithmName(algorithm);
      if (_SECRET_KEY_ALGS.has(name)) {
        let byteLength;
        if (name === "HMAC") {
          const defaults = {
            "SHA-1": 20,
            "SHA-256": 32,
            "SHA-384": 48,
            "SHA-512": 64,
          };
          const hash = _hashName(algorithm?.hash);
          byteLength = algorithm?.length
            ? Number(algorithm.length) / 8
            : defaults[hash];
          if (!byteLength) throw _notSupported("unsupported HMAC hash: " + hash);
          const raw = new Uint8Array(byteLength);
          crypto.getRandomValues(raw);
          return _makeKey(
            "secret",
            { name, hash: { name: hash }, length: raw.byteLength * 8 },
            extractable,
            usages,
            { bytes: raw },
          );
        }
        const bits = Number(algorithm?.length || 256);
        byteLength = bits / 8;
        if (!_AES_KEY_BYTES.has(byteLength)) {
          throw _operationError(
            "Generated AES key length must be 128, 192, or 256 bits but " +
              `requested ${bits}.`);
        }
        const raw = new Uint8Array(byteLength);
        crypto.getRandomValues(raw);
        return _makeKey(
          "secret",
          { name, length: raw.byteLength * 8 },
          extractable,
          usages,
          { bytes: raw },
        );
      }
      // Asymmetric signing keys. `NODE-ED25519` is Cloudflare's pre-standard
      // spelling of Ed25519 and stays as the reported algorithm name, because
      // the caller matched on what it asked for.
      const ASYM_GENERATE = {
        "RSASSA-PKCS1-V1_5": "rsa",
        "RSA-OAEP": "rsa",
        "RSA-PSS": "rsa",
        "ED25519": "ed25519",
        "NODE-ED25519": "ed25519",
        "X25519": "x25519",
        "ECDSA": "ec",
        "ECDH": "ec",
      };
      const kind = ASYM_GENERATE[name];
      if (kind !== undefined) {
        const options = { type: kind };
        if (kind === "rsa") {
          // Only 3 and 65537 are legal exponents, and celld generates with
          // 65537. Rejecting the rest here is what stops a pathological
          // exponent reaching the prime search at all.
          const raw = algorithm?.publicExponent;
          const bytes = raw ? Array.from(_toBuf(raw)) : [1, 0, 1];
          let exponent = 0;
          for (const byte of bytes) exponent = exponent * 256 + byte;
          if (exponent !== 3 && exponent !== 65537) {
            throw new DOMException(
              `The "publicExponent" must be either 3 or 65537, but got ` +
                `${exponent}.`,
              "OperationError",
            );
          }
          if (exponent !== 65537) {
            throw _notSupported("publicExponent 3 is not implemented");
          }
          options.modulusLength = Number(algorithm?.modulusLength ?? 2048);
          if (
            !Number.isInteger(options.modulusLength) ||
            options.modulusLength < 1024 ||
            options.modulusLength > 16384 ||
            options.modulusLength % 8 !== 0
          ) {
            throw _operationError(
              "RSA modulusLength must be a multiple of 8 from 1024 to 16384",
            );
          }
          const hash = _hashName(algorithm?.hash);
          if (name === "RSA-OAEP" && !_RSA_OAEP_HASHES.has(hash)) {
            throw _notSupported("unsupported RSA-OAEP hash: " + hash);
          }
        }
        if (kind === "ec") {
          const curve = _canonicalEcCurve(algorithm?.namedCurve);
          if (curve === undefined)
            throw _notSupported("unsupported curve: " + algorithm?.namedCurve);
          options.namedCurve = curve;
        }
        const pair = _extra("asym-key-generate", options);
        // A dictionary per half, not one shared between them. The reported
        // hash is what sign() then hashes with, so a caller that mutates
        // `publicKey.algorithm.hash.name` on a shared object would change
        // what the private key signs.
        const half = (der, type, allowed) =>
          _makeKey(type,
            _keyAlgorithm(name, algorithm, pair.keyType, pair.details),
            type === "public" ? true : extractable,
            (usages || []).filter((usage) => allowed.includes(usage)), {
              bytes: Uint8Array.from(der),
              keyType: pair.keyType,
              details: pair.details,
            });
        return {
          publicKey: half(pair.publicDer, "public", ["verify", "encrypt"]),
          privateKey: half(pair.privateDer, "private",
            ["sign", "decrypt", "deriveKey", "deriveBits"]),
        };
      }
      throw _notSupported("unsupported key algorithm: " + name);
    }

    async sign(algorithm, key, data) {
      const name = _algorithmName(algorithm || key?.algorithm);
      const bytes = _toBuf(data);
      if (name === "HMAC") {
        const hash = _hashName(key?.algorithm?.hash);
        const sig = _hmacSign(hash, key.__celldMaterial.bytes, bytes);
        if (!sig) throw _operationError("HMAC sign failed");
        return sig.buffer.slice(sig.byteOffset, sig.byteOffset + sig.byteLength);
      }
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-sign"
        : name === "ECDSA"
          ? "p256-sign"
          : name === "RSASSA-PKCS1-V1_5"
            ? "rsa-pkcs1-sign"
            : name === "RSA-PSS"
              ? "rsa-pss-sign"
              : null;
      if (!operation) throw _notSupported("unsupported sign algorithm: " + name);
      if (name === "ECDSA") {
        if (_canonicalEcCurve(key?.algorithm?.namedCurve) !== "P-256") {
          throw _notSupported("ECDSA signatures support only P-256");
        }
        if (_hashName(algorithm?.hash) !== "SHA-256") {
          throw _notSupported("ECDSA P-256 supports only SHA-256");
        }
      }
      const result = _extra(operation, {
        key: Array.from(key?.__celldMaterial?.bytes || []),
        data: Array.from(bytes),
        // RSA carries its hash on the key; the others ignore the field.
        hash: _hashName(key?.algorithm?.hash),
        saltLength: Number(algorithm?.saltLength ?? 0),
      });
      return Uint8Array.from(result.bytes).buffer;
    }

    async verify(algorithm, key, signature, data) {
      const name = _algorithmName(algorithm || key?.algorithm);
      if (name === "HMAC") {
        return _hmacVerify(
          _hashName(key?.algorithm?.hash),
          key.__celldMaterial.bytes,
          _toBuf(signature),
          _toBuf(data),
        );
      }
      // Ed25519 signs through `ed25519-sign` above, so a key pair that can
      // be generated and signed with had no way to check its own signature
      // until this arm existed (denoland/celld#221). The host op is the one
      // node:crypto's `verify()` already calls.
      const operation = _ED25519_ALGS.has(name)
        ? "ed25519-verify"
        : name === "ECDSA"
        ? "p256-verify"
        : name === "RSASSA-PKCS1-V1_5"
        ? "rsa-pkcs1-verify"
        : name === "RSA-PSS"
        ? "rsa-pss-verify"
        : null;
      if (!operation) {
        throw _notSupported("unsupported verify algorithm: " + name);
      }
      const material = key?.__celldMaterial?.bytes;
      if (!material) throw _notSupported("verify needs an spki public key");
      if (name === "ECDSA") {
        if (_canonicalEcCurve(key?.algorithm?.namedCurve) !== "P-256") {
          throw _notSupported("ECDSA signatures support only P-256");
        }
        if (_hashName(algorithm?.hash) !== "SHA-256") {
          throw _notSupported("ECDSA P-256 supports only SHA-256");
        }
      }
      return _extra(operation, {
        key: Array.from(material),
        data: Array.from(_toBuf(data)),
        signature: Array.from(_toBuf(signature)),
        // ECDSA carries its hash on the call, RSASSA on the key.
        hash: _hashName(
          name === "ECDSA" ? algorithm?.hash : key?.algorithm?.hash,
        ),
      }).ok;
    }

    async encrypt(algorithm, key, data) {
      const name = _algorithmName(algorithm);
      if (_AES_MODES.has(name)) {
        return _aes(name, algorithm, key, data, true);
      }
      if (name === "RSA-OAEP") {
        const hash = _hashName(key?.algorithm?.hash);
        if (!_RSA_OAEP_HASHES.has(hash)) {
          throw _notSupported("unsupported RSA-OAEP hash: " + hash);
        }
        const result = _extra("rsa-oaep-encrypt", {
          key: Array.from(key?.__celldMaterial?.bytes || []),
          data: Array.from(_toBuf(data)),
          hash,
          label: _rsaOaepLabel(algorithm),
        });
        return Uint8Array.from(result.bytes).buffer;
      }
      throw _notSupported("unsupported encrypt algorithm: " + name);
    }

    // wrapKey and unwrapKey compose the primitives exactly the way the
    // spec defines them: export + encrypt, and decrypt + import, or the
    // algorithm's own wrap and unwrap from `_KEY_WRAPPERS`. A jwk-format key
    // crosses as its JSON bytes. Either way the wrapping key must be a key
    // for the algorithm asked for, as in Node and workerd: an AES-KW key
    // does not encrypt with AES-GCM, nor an AES-GCM key wrap with AES-KW.
    async wrapKey(format, key, wrappingKey, wrapAlgorithm) {
      _requireKeyFor(wrapAlgorithm, wrappingKey, "wrapping");
      const wrapper = _KEY_WRAPPERS[_algorithmName(wrapAlgorithm)];
      const exported = await this.exportKey(format, key);
      let raw = exported;
      if (format === "jwk") {
        // A JWK's JSON is ASCII, so its length is its byte count.
        const json = JSON.stringify(exported);
        const block = wrapper?.jsonBlockBytes ?? 1;
        raw = new TextEncoder().encode(
          json + " ".repeat((block - json.length % block) % block));
      }
      return wrapper
        ? wrapper.wrap(wrappingKey, raw)
        : this.encrypt(wrapAlgorithm, wrappingKey, raw);
    }

    async unwrapKey(
      format, wrapped, unwrappingKey, unwrapAlgorithm,
      algorithm, extractable, usages,
    ) {
      _requireKeyFor(unwrapAlgorithm, unwrappingKey, "unwrapping");
      const wrapper = _KEY_WRAPPERS[_algorithmName(unwrapAlgorithm)];
      const raw = wrapper
        ? wrapper.unwrap(unwrappingKey, wrapped)
        : await this.decrypt(unwrapAlgorithm, unwrappingKey, wrapped);
      const keyData = format === "jwk"
        ? JSON.parse(new TextDecoder().decode(raw))
        : raw;
      return this.importKey(format, keyData, algorithm, extractable, usages);
    }

    async decrypt(algorithm, key, data) {
      const name = _algorithmName(algorithm);
      if (_AES_MODES.has(name)) {
        return _aes(name, algorithm, key, data, false);
      }
      if (name === "RSA-OAEP") {
        const hash = _hashName(key?.algorithm?.hash);
        if (!_RSA_OAEP_HASHES.has(hash)) {
          throw _notSupported("unsupported RSA-OAEP hash: " + hash);
        }
        const result = _extra("rsa-oaep-decrypt", {
          key: Array.from(key?.__celldMaterial?.bytes || []),
          data: Array.from(_toBuf(data)),
          hash,
          label: _rsaOaepLabel(algorithm),
        });
        return Uint8Array.from(result.bytes).buffer;
      }
      throw _notSupported("unsupported decrypt algorithm: " + name);
    }
  }

  const subtle = new SubtleCrypto();
  const crypto = {
    getRandomValues(array) {
      // Web IDL brand check, observable via node:crypto's webcrypto alias.
      if (this !== crypto) throw new TypeError("Illegal invocation");
      if (
        !(array instanceof Int8Array) &&
        !(array instanceof Uint8Array) &&
        !(array instanceof Uint8ClampedArray) &&
        !(array instanceof Int16Array) &&
        !(array instanceof Uint16Array) &&
        !(array instanceof Int32Array) &&
        !(array instanceof Uint32Array) &&
        !(array instanceof BigInt64Array) &&
        !(array instanceof BigUint64Array)
      ) {
        throw new DOMException(
          "Argument is not an integer-typed array",
          "TypeMismatchError",
        );
      }
      if (array.byteLength > 65536) {
        throw new DOMException(
          "getRandomValues byteLength must be at most 65536",
          "QuotaExceededError",
        );
      }
      _randomValues(array);
      return array;
    },

    randomUUID() {
      const bytes = new Uint8Array(16);
      _randomValues(bytes);
      bytes[6] = (bytes[6] & 0x0f) | 0x40;
      bytes[8] = (bytes[8] & 0x3f) | 0x80;
      const h = (index) => bytes[index].toString(16).padStart(2, "0");
      return h(0) + h(1) + h(2) + h(3) + "-" +
        h(4) + h(5) + "-" + h(6) + h(7) + "-" +
        h(8) + h(9) + "-" + h(10) + h(11) +
        h(12) + h(13) + h(14) + h(15);
    },

    subtle,
    get [Symbol.toStringTag]() { return "Crypto"; },
  };

  globalThis.CryptoKey = CryptoKey;
  globalThis.SubtleCrypto = SubtleCrypto;
  globalThis.crypto = crypto;
  // `node_crypto.js` hands a parsed key to Web Crypto through
  // `KeyObject.toCryptoKey()`, so it reports the same dictionary. It built
  // a second one by hand, which drifted: it named every EC curve P-256 and
  // left the exponent off an RSA key. The loop below hides this name, and
  // the module is lazy, so it always resolves after this script runs.
  __celld.$$keyAlgorithm = _keyAlgorithm;
  __celld.$$canonicalEcCurve = _canonicalEcCurve;
})();
