"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");

const source = fs.readFileSync(path.join(__dirname, "sw.js"), "utf8");
const data = Buffer.from("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ01", "ascii"); // 64 bytes = 8 blocks * 8 bytes
const blockSize = 8;
let metadata = { id: "TEST_A", ready: true, size: data.length, type: "video/mp4", blockSize };
const files = new Map();
const blocks = new Map();
let failProvider = false;
let failAuth = false;
let transientFailuresLeft = 0;
let lowQuota = false;
let failStorage = false;
let providerDelayMs = 0;
const fetchCalls = [];
const progressMessages = [];
const listeners = new Map();

function seedBlocks(indices) {
  for (const index of indices) {
    const bytes = Uint8Array.from(data.subarray(index * blockSize, Math.min(data.length, (index + 1) * blockSize)));
    const fileName = `block-${index}`;
    files.set(fileName, bytes);
    blocks.set(JSON.stringify([metadata.id, index]), { mediaId: metadata.id, index, fileName, size: bytes.byteLength, ready: true });
  }
}

function resetState(meta = { id: "TEST_A", ready: true, size: data.length, type: "video/mp4", blockSize }) {
  metadata = meta;
  files.clear();
  blocks.clear();
  fetchCalls.length = 0;
  progressMessages.length = 0;
  failProvider = false;
  failAuth = false;
  transientFailuresLeft = 0;
  lowQuota = false;
  failStorage = false;
  providerDelayMs = 0;
}

const indexedDB = {
  open() {
    const request = {};
    queueMicrotask(() => {
      request.result = {
        objectStoreNames: { contains: () => true },
        addEventListener() {},
        transaction() {
          const tx = {
            objectStore(name) {
              return {
                get(key) {
                  const req = {};
                  queueMicrotask(() => {
                    req.result = name === "media" ? metadata : blocks.get(JSON.stringify(key));
                    req.onsuccess?.();
                  });
                  return req;
                },
                put(value) {
                  if (name === "media") metadata = value;
                  else blocks.set(JSON.stringify([value.mediaId, value.index]), value);
                  queueMicrotask(() => tx.oncomplete?.());
                },
                delete(key) {
                  if (name === "media") metadata = null;
                  else blocks.delete(JSON.stringify(key));
                  queueMicrotask(() => tx.oncomplete?.());
                },
                getAll() {
                  const req = {};
                  queueMicrotask(() => {
                    req.result = name === "media" ? (metadata ? [metadata] : []) : [...blocks.values()];
                    req.onsuccess?.();
                  });
                  return req;
                }
              };
            },
            oncomplete: null, onerror: null, onabort: null
          };
          return tx;
        },
        close() {}
      };
      request.onsuccess?.();
    });
    return request;
  }
};

const root = {
  async getFileHandle(name) {
    if (failStorage) throw new Error("simulated OPFS failure");
    return {
      async getFile() {
        if (!files.has(name)) { const error = new Error("missing block"); error.name = "NotFoundError"; throw error; }
        return new Blob([files.get(name)]);
      },
      async createWritable() {
        let value;
        return {
          async write(bytes) { value = Uint8Array.from(bytes); },
          async close() { files.set(name, value); },
          async abort() {}
        };
      }
    };
  },
  async removeEntry(name) { files.delete(name); }
};

const navigator = {
  storage: {
    getDirectory: async () => root,
    estimate: async () => lowQuota ? { quota: 100, usage: 100 } : { quota: 1e9, usage: 0 }
  }
};

const self = {
  addEventListener(name, callback) { listeners.set(name, callback); },
  skipWaiting: async () => {},
  clients: {
    claim: async () => {},
    matchAll: async () => [{
      url: "https://local.test/proto/index.html",
      postMessage(message, ports) {
        if (message.type === "ROOM_RANGE_PROGRESS") {
          progressMessages.push(message.status);
          return;
        }
        if (message.type !== "ROOM_RANGE_GET" || !ports?.[0]) return;
        const port = ports[0];
        let cancelled = false;
        port.onmessage = event => {
          if (event.data?.type === "cancel") cancelled = true;
        };
        fetchCalls.push({ index: message.index, prefetch: !!message.prefetch, attempt: message.attempt });
        const delay = providerDelayMs;
        const timer = setTimeout(() => {
          if (cancelled) return;
          if (failAuth) {
            port.postMessage({ ok: false, name: "AuthError", error: "simulated 401 unauthorized" });
            return;
          }
          if (transientFailuresLeft > 0) {
            transientFailuresLeft--;
            port.postMessage({ ok: false, name: "TypeError", error: "simulated transient network drop" });
            return;
          }
          if (failProvider) {
            port.postMessage({ ok: false, name: "Error", error: "simulated host disconnect" });
            return;
          }
          const start = message.index * blockSize;
          const end = Math.min(data.length, start + blockSize);
          const bytes = Uint8Array.from(data.subarray(start, end)).buffer;
          port.postMessage({ ok: true, bytes }, [bytes]);
        }, delay);
        if (delay === 0) {
          clearTimeout(timer);
          queueMicrotask(() => {
            if (cancelled) return;
            if (failAuth) {
              port.postMessage({ ok: false, name: "AuthError", error: "simulated 401 unauthorized" });
              return;
            }
            if (transientFailuresLeft > 0) {
              transientFailuresLeft--;
              port.postMessage({ ok: false, name: "TypeError", error: "simulated transient network drop" });
              return;
            }
            if (failProvider) {
              port.postMessage({ ok: false, name: "Error", error: "simulated host disconnect" });
              return;
            }
            const start = message.index * blockSize;
            const end = Math.min(data.length, start + blockSize);
            const bytes = Uint8Array.from(data.subarray(start, end)).buffer;
            port.postMessage({ ok: true, bytes }, [bytes]);
          });
        }
      }
    }]
  }
};

vm.runInNewContext(source, { self, indexedDB, navigator, Response, Request, URL, Headers, ReadableStream, ArrayBuffer, AbortController, DOMException, MessageChannel, setTimeout, clearTimeout, console });

function sleep(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }

async function request(range, method = "GET", signal = undefined) {
  const req = new Request("https://local.test/proto/room-media/TEST_A", {
    method,
    headers: range ? { Range: range } : {},
    signal
  });
  let responsePromise;
  listeners.get("fetch")({ request: req, respondWith(value) { responsePromise = value; } });
  return await responsePromise;
}

async function queryStatus(mediaId) {
  const channel = new MessageChannel();
  const promise = new Promise(resolve => {
    channel.port1.onmessage = event => { channel.port1.close(); resolve(event.data); };
  });
  let waitPromise;
  listeners.get("message")({
    data: { type: "ROOM_RANGE_STATUS", mediaId },
    ports: [channel.port2],
    waitUntil(p) { waitPromise = p; }
  });
  await waitPromise;
  return await promise;
}

async function sendPurge(mediaId) {
  let waitPromise;
  listeners.get("message")({
    data: { type: "ROOM_RANGE_PURGE", mediaId },
    ports: [],
    waitUntil(p) { waitPromise = p; }
  });
  await waitPromise;
}

async function sendPrefetch(mediaId, startIndex, count = 4) {
  let waitPromise;
  listeners.get("message")({
    data: { type: "ROOM_RANGE_PREFETCH", mediaId, startIndex, count },
    ports: [],
    source: { url: "https://local.test/proto/index.html" },
    waitUntil(p) { waitPromise = p; }
  });
  await waitPromise;
}

(async () => {
  // --- Core HTTP Range & OPFS checks ---
  resetState();
  seedBlocks([0, 1, 2, 3]);

  let response = await request("bytes=4-9");
  assert.equal(response.status, 206);
  assert.equal(response.headers.get("Content-Range"), `bytes 4-9/${data.length}`);
  assert.equal(response.headers.get("Content-Length"), "6");
  assert.equal(response.headers.get("Accept-Ranges"), "bytes");
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), "456789");
  console.log("PASS 206 cross-block response, headers, and exact bytes");

  response = await request("bytes=-5");
  assert.equal(response.status, 206);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), "XYZ01");
  console.log("PASS suffix range");

  // Wait briefly for background prefetch triggered by previous requests
  await sleep(60);
  assert.ok(blocks.has(JSON.stringify([metadata.id, 4])), "Block 4 should be cached in OPFS");
  console.log("PASS missing block fetched from provider, written to OPFS, then served");

  // Full response streams exact file bytes
  response = await request();
  assert.equal(response.status, 200);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), data.toString());
  console.log("PASS full response streams exact file bytes");

  response = await request(`bytes=${data.length}-`);
  assert.equal(response.status, 416);
  assert.equal(response.headers.get("Content-Range"), `bytes */${data.length}`);
  assert.equal((await response.arrayBuffer()).byteLength, 0);
  console.log("PASS unsatisfiable range returns 416");

  response = await request("bytes=0-1,4-5");
  assert.equal(response.status, 416);
  console.log("PASS unsupported multi-range returns 416");

  response = await request("bytes=0-3", "HEAD");
  assert.equal(response.status, 206);
  assert.equal(response.headers.get("Content-Length"), "4");
  assert.equal((await response.arrayBuffer()).byteLength, 0);
  console.log("PASS HEAD request returns headers without body");

  // --- Re-reading cached blocks must NOT hit network/provider ---
  await sendPurge("TEST_A");
  resetState();
  seedBlocks([0, 1, 2, 3, 4, 5, 6, 7]);
  response = await request("bytes=0-15");
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), data.subarray(0, 16).toString());
  response = await request("bytes=8-23");
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), data.subarray(8, 24).toString());
  assert.equal(fetchCalls.length, 0, "Cached blocks must be served directly from OPFS without fetching");
  console.log("PASS re-reading cached blocks uses OPFS cache (0 provider calls)");

  // --- Slow download + background prefetch ---
  await sendPurge("TEST_A");
  resetState();
  providerDelayMs = 40;
  const startedAt = Date.now();
  response = await request("bytes=0-7");
  assert.equal(response.status, 206);
  const firstChunk = Buffer.from(await response.arrayBuffer()).toString();
  const elapsedFirst = Date.now() - startedAt;
  assert.equal(firstChunk, data.subarray(0, 8).toString());
  assert.ok(elapsedFirst < 250, `First block should return without waiting for all blocks (${elapsedFirst}ms)`);
  // Wait for lookahead prefetch to fill blocks 1..4 in background
  await sleep(220);
  for (let i = 1; i <= 4; i++) {
    assert.ok(blocks.has(JSON.stringify([metadata.id, i])), `Expected background prefetch block ${i}`);
  }
  const statusReply = await queryStatus("TEST_A");
  assert.equal(statusReply.ok, true);
  assert.equal(statusReply.status.cachedBlocks, 5);
  assert.equal(statusReply.status.contiguousBytesFromStart, 40);
  assert.ok(progressMessages.length > 0, "Expected ROOM_RANGE_PROGRESS notifications");
  console.log("PASS slow download starts immediately and prefetches next 4 blocks in background");

  // --- Seeking into uncached region reprioritizes prefetch ---
  await sendPurge("TEST_A");
  resetState();
  providerDelayMs = 20;
  await sendPrefetch("TEST_A", 0, 2);
  await sleep(10);
  response = await request("bytes=48-55"); // jump to block 6
  assert.equal(response.status, 206);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), data.subarray(48, 56).toString());
  await sleep(120);
  assert.ok(blocks.has(JSON.stringify([metadata.id, 6])), "Seek target block 6 should be cached");
  assert.ok(blocks.has(JSON.stringify([metadata.id, 7])), "Lookahead block 7 after seek should be prefetched");
  console.log("PASS seeking into uncached region loads target and shifts background prefetch");

  // --- Concurrent requests for same block: aborting one MUST NOT abort the other ---
  await sendPurge("TEST_A");
  resetState();
  providerDelayMs = 80;
  const ac1 = new AbortController();
  const ac2 = new AbortController();
  const p1 = request("bytes=16-23", "GET", ac1.signal);
  const p2 = request("bytes=16-23", "GET", ac2.signal);
  await sleep(15);
  ac1.abort(); // cancel first consumer only
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.status, 503); // aborted consumer
  assert.equal(r2.status, 206); // surviving consumer succeeds!
  assert.equal(Buffer.from(await r2.arrayBuffer()).toString(), data.subarray(16, 24).toString());
  console.log("PASS concurrent requests share download without AbortError cascade");

  // --- Transient network interruption recovers via retry ---
  await sendPurge("TEST_A");
  resetState();
  transientFailuresLeft = 2; // fail first 2 attempts, succeed on 3rd
  response = await request("bytes=24-31");
  assert.equal(response.status, 206);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), data.subarray(24, 32).toString());
  console.log("PASS transient network interruption recovers via retry backoff");

  // --- Non-retryable AuthError stops immediately and returns 401 ---
  await sendPurge("TEST_A");
  resetState();
  failAuth = true;
  response = await request("bytes=0-7");
  assert.equal(response.status, 401);
  assert.equal(fetchCalls.length, 1, "AuthError must not retry");
  console.log("PASS AuthError returns 401 without retrying");

  // --- Error status checks ---
  await sendPurge("TEST_A");
  resetState();
  failProvider = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("X-Range-Missing"), "true");
  assert.equal(response.headers.get("Content-Length"), null);
  console.log("PASS unavailable host range returns retryable 503");

  failProvider = false;
  lowQuota = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 507);
  console.log("PASS simulated OPFS quota exhaustion returns 507");

  lowQuota = false;
  failStorage = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 503);
  console.log("PASS simulated OPFS read failure returns retryable error");

  failStorage = false;
  metadata = null;
  response = await request();
  assert.equal(response.status, 404);
  console.log("PASS absent room metadata returns 404");

  response = await request(null, "POST");
  assert.equal(response.status, 405);
  console.log("PASS unsupported method returns 405");

  console.log("All mocked Service Worker streaming & Range checks passed.");
})().catch(error => { console.error(error); process.exitCode = 1; });
