#!/usr/bin/env python3
"""Run outbound uploads through two real celld servers and a local HTTP S3 server.

Requires esbuild on PATH. From the repository root:
  uv run --with 'moto[server]==5.1.18' python crates/celld/tests/fetch_stream_s3.py target/debug/celld

Use --expect-bug with an unpatched binary to check the original failure.
Streaming modes keep at most 1 MiB of source payload ahead of the receiver
throughout the upload, excluding multipart framing, and verify its digest.
The explicit arrayBuffer() control must reject at the default 8 MiB cap.
Moto is an S3 emulator, not a production-qualified storage provider. This
uses celld's real S3 client, deploy, durable-object dispatch and bucket gates;
it does not use `celld dev`, LocalStore or the scripted DST handler.
"""

import argparse
import hashlib
import http.server
import json
import logging
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

import boto3
from moto.server import ThreadedMotoServer


WORKER = r"""
const enc = new TextEncoder();
export class Upload {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname === '/state') return Response.json({n: await this.state.storage.get('n') ?? 0});
    const n = (await this.state.storage.get('n') ?? 0) + 1;
    await this.state.storage.put('n', n);
    const mode = url.searchParams.get('mode');
    try {
      const source = await fetch(this.env.UPSTREAM + '/source');
      let body = source.body;
      let length = Number(source.headers.get('content-length'));
      if (mode === 'bytes') body = new Uint8Array(await source.arrayBuffer());
      if (mode === 'multipart') {
        const head = enc.encode('--b\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n\r\n');
        const tail = enc.encode('\r\n--b--\r\n');
        length += head.byteLength + tail.byteLength;
        const fixed = new FixedLengthStream(length);
        const reader = source.body.getReader();
        let first = true;
        new ReadableStream({
          async pull(c) {
            if (first) { first = false; c.enqueue(head); return; }
            const {done, value} = await reader.read();
            if (done) { c.enqueue(tail); c.close(); }
            else c.enqueue(value);
          }
        }).pipeTo(fixed.writable);
        body = fixed.readable;
      }
      const sink = await fetch(this.env.UPSTREAM + '/sink', {method:'POST', body});
      return Response.json({n, mode, length, sink: await sink.json()});
    } catch (e) { return Response.json({n, mode, error: String(e)}); }
  }
}
export default { fetch(req, env) { return env.UPLOAD.getByName('only').fetch(req); } };
"""
HEAD = b'--b\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n\r\n'
TAIL = b"\r\n--b--\r\n"
CHUNK_BYTES = 65536
PAYLOAD_WINDOW = 1 << 20


def source_chunk(index):
    # Distinct chunks and non-repeating contents expose reordering and corruption.
    return hashlib.shake_256(index.to_bytes(8, "little")).digest(CHUNK_BYTES)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def get_json(url, timeout=180):
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.load(response)


class SourceSink(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.done.clear()
        self.send_response(200)
        self.send_header("Content-Length", str(self.server.size))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            for index in range(self.server.size // CHUNK_BYTES):
                sent = (index + 1) * CHUNK_BYTES
                with self.server.progress:

                    def outstanding():
                        return sent - max(0, self.server.received - self.server.prefix)

                    if self.server.windowed and not self.server.progress.wait_for(
                        lambda: outstanding() <= PAYLOAD_WINDOW, timeout=8
                    ):
                        self.server.window_error = (
                            "source exceeded fixed payload window"
                        )
                        return
                    self.server.max_outstanding = max(
                        self.server.max_outstanding, outstanding()
                    )
                self.wfile.write(source_chunk(index))
        except (BrokenPipeError, ConnectionResetError):
            # Expected on a buffering-limit refusal or unfixed passthrough.
            return
        self.server.done.set()

    def do_POST(self):
        time.sleep(2)  # receiver backpressure, as in upstream #324
        received = before = 0
        digest = hashlib.sha256()

        def consume(length):
            nonlocal received, before
            while length:
                chunk = self.rfile.read(min(65536, length))
                if not chunk:
                    raise EOFError("upload ended early")
                digest.update(chunk)
                received += len(chunk)
                with self.server.progress:
                    self.server.received = received
                    self.server.progress.notify_all()
                if not self.server.done.is_set():
                    before = received
                length -= len(chunk)

        if self.headers.get("Transfer-Encoding") == "chunked":
            while True:
                length = int(self.rfile.readline().split(b";")[0].strip(), 16)
                if not length:
                    assert self.rfile.readline() == b"\r\n"
                    break
                consume(length)
                assert self.rfile.read(2) == b"\r\n"
        else:
            consume(int(self.headers["Content-Length"]))
        body = json.dumps(
            dict(
                received=received,
                beforeSourceDone=before,
                sha256=digest.hexdigest(),
                contentLength=self.headers.get("Content-Length"),
            )
        ).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda p: str(Path(p).resolve()))
    parser.add_argument("--mib", type=int, default=256)
    parser.add_argument("--durability", choices=["bucket", "fleet"], default="bucket")
    parser.add_argument("--expect-bug", action="store_true")
    args = parser.parse_args()
    assert args.mib >= 32, "use >=32 MiB to exceed local socket buffers"
    assert shutil.which("esbuild"), "esbuild is required"
    env = os.environ.copy()
    env.update(
        AWS_ACCESS_KEY_ID=secrets.token_hex(12),
        AWS_SECRET_ACCESS_KEY=secrets.token_hex(24),
        AWS_DEFAULT_REGION="us-east-1",
        AWS_REGION="us-east-1",
        AWS_EC2_METADATA_DISABLED="true",
        CELLD_DURABILITY=args.durability,
        CELLD_DEPLOY_POLL_S="1",
        CELLD_TOKIO_THREADS="2",
    )
    env.pop("AWS_SESSION_TOKEN", None)
    env.pop("CELLD_MAX_BUFFERED_BODY_BYTES", None)
    s3port = port()
    endpoint = f"http://127.0.0.1:{s3port}"
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    moto = ThreadedMotoServer(ip_address="127.0.0.1", port=s3port, verbose=False)
    moto.start()
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"],
    )
    bucket = "upload-test-" + secrets.token_hex(6)
    s3.create_bucket(Bucket=bucket)
    upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SourceSink)
    upstream.size = args.mib * 1048576
    upstream.done = threading.Event()
    upstream.progress = threading.Condition()
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    common = ["--bucket", bucket, "--endpoint", endpoint, "--region", "us-east-1"]
    nodes = []
    logs = []
    project = tempfile.TemporaryDirectory(prefix="celld-s3-upload-")
    root = Path(project.name)
    try:
        app = root / "app"
        app.mkdir()
        (app / "index.js").write_text(WORKER)
        (app / "wrangler.jsonc").write_text(
            json.dumps(
                dict(
                    name="s3-upload-probe",
                    main="index.js",
                    compatibility_date="2026-01-01",
                    vars=dict(UPSTREAM=f"http://127.0.0.1:{upstream.server_port}"),
                    durable_objects=dict(
                        bindings=[dict(name="UPLOAD", class_name="Upload")]
                    ),
                    migrations=[dict(tag="v1", new_sqlite_classes=["Upload"])],
                )
            )
        )
        subprocess.run([args.binary, "deploy", str(app), *common], env=env, check=True)
        addresses = []
        for i in range(2):
            public, internal = port(), port()
            addresses.append(f"http://127.0.0.1:{public}")
            log = open(root / f"node{i}.log", "w+")
            logs.append(log)
            node_env = dict(env, CELLD_WATCH=str(root / f"state{i}"))
            nodes.append(
                subprocess.Popen(
                    [
                        args.binary,
                        *common,
                        "--listen",
                        f"127.0.0.1:{public}",
                        "--internal-listen",
                        f"127.0.0.1:{internal}",
                        "--advertise",
                        f"127.0.0.1:{internal}",
                    ],
                    env=node_env,
                    stdout=log,
                    stderr=log,
                )
            )
        for address in addresses:
            deadline = time.monotonic() + 120
            while True:
                assert all(n.poll() is None for n in nodes), "node exited"
                try:
                    if get_json(address + "/state", timeout=3)["n"] == 0:
                        break
                except (OSError, urllib.error.HTTPError, KeyError):
                    pass
                assert time.monotonic() < deadline, "fleet did not become ready"
                time.sleep(0.25)
        # Diagnose binds listeners too; never contend for its default :8080
        # when several validation runs share a host.
        subprocess.run(
            [
                args.binary,
                "diagnose",
                *common,
                "--listen",
                "127.0.0.1:0",
                "--internal-listen",
                "127.0.0.1:0",
            ],
            env=env,
            check=True,
        )
        for index, mode in enumerate(["bytes", "multipart", "passthrough"]):
            upstream.received = upstream.max_outstanding = 0
            upstream.prefix = len(HEAD) if mode == "multipart" else 0
            upstream.windowed = mode != "bytes" and not args.expect_bug
            upstream.window_error = None
            # Alternate ingress nodes; both dispatch to the same durable object.
            result = get_json(addresses[index % 2] + "/?mode=" + mode)
            result["maxOutstandingPayload"] = upstream.max_outstanding
            print(json.dumps(result), flush=True)
            assert upstream.window_error is None, upstream.window_error
            if args.expect_bug and mode == "passthrough":
                assert "body stream is not owned" in result.get("error", ""), result
                continue
            if mode == "bytes" and not args.expect_bug:
                assert result.get("error") == (
                    "RangeError: Body buffering exceeds the 8388608-byte limit"
                ), result
                continue
            assert "error" not in result, result
            expected = hashlib.sha256()
            if mode == "multipart":
                expected.update(HEAD)
            for chunk_index in range(upstream.size // CHUNK_BYTES):
                expected.update(source_chunk(chunk_index))
            if mode == "multipart":
                expected.update(TAIL)
            sink = result["sink"]
            assert sink["sha256"] == expected.hexdigest(), "body corrupted"
            assert sink["received"] == upstream.size + (
                len(HEAD) + len(TAIL) if mode == "multipart" else 0
            )
            if mode == "bytes" or args.expect_bug:
                assert sink["beforeSourceDone"] == 0, result
            else:
                assert upstream.max_outstanding <= PAYLOAD_WINDOW, result
            if mode == "multipart":
                assert int(sink["contentLength"]) == result["length"], result
        states = [get_json(a + "/state") for a in addresses]
        assert states == [dict(n=3), dict(n=3)], states
        deadline = time.monotonic() + 15
        while True:
            keys = [
                o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])
            ]
            # Bucket posture uploads per-cell LTX; fleet posture can upload
            # the same writes as bundled node-log LTX instead.
            ltx = [
                k
                for k in keys
                if (k.startswith("cells/Upload:") and k.endswith(".ltx"))
                or (k.startswith("log/") and k.endswith(".ltxb"))
            ]
            if ltx or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        assert ltx, f"no durable LTX reached S3: {keys}"
        print(
            json.dumps(
                dict(
                    durability=args.durability,
                    nodes=2,
                    states=states,
                    s3_durable_objects=ltx,
                )
            ),
            flush=True,
        )
    except BaseException:
        for i, log in enumerate(logs):
            log.flush()
            log.seek(0)
            print(f"NODE {i} LOG:\n" + log.read()[-16000:])
        raise
    finally:
        for node in nodes:
            node.terminate()
        for node in nodes:
            try:
                node.wait(timeout=45)
            except subprocess.TimeoutExpired:
                node.kill()
                node.wait()
        for log in logs:
            log.close()
        upstream.shutdown()
        upstream.server_close()
        moto.stop()
        project.cleanup()


if __name__ == "__main__":
    main()
