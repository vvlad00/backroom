"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");

const source = fs.readFileSync(path.join(__dirname, "sw.js"), "utf8");
const data = Buffer.from("0123456789abcdefghijklmnopqrstuvwxyz", "ascii");
const blockSize = 8;
let metadata = { id: "TEST_A", ready: true, size: data.length, type: "video/mp4", blockSize };
const files = new Map();
const blocks = new Map();
let failProvider = false;
let lowQuota = false;
let failStorage = false;
const listeners = new Map();
for (let index = 0; index < 4; index++) {
  const bytes = Uint8Array.from(data.subarray(index * blockSize, (index + 1) * blockSize));
  const fileName = `block-${index}`;
  files.set(fileName, bytes);
  blocks.set(JSON.stringify([metadata.id, index]), { mediaId: metadata.id, index, fileName, size: bytes.byteLength, ready: true });
}

const indexedDB = {
  open() {
    const request = {};
    queueMicrotask(() => {
      request.result = {
        objectStoreNames: { contains: () => true },
        transaction(storeNames) {
          const tx = {
            objectStore(name) {
              return {
                get(key) {
                  const req = {};
                  queueMicrotask(() => { req.result = name === "media" ? metadata : blocks.get(JSON.stringify(key)); req.onsuccess?.(); });
                  return req;
                },
                put(value) {
                  if (name === "media") metadata = value;
                  else blocks.set(JSON.stringify([value.mediaId, value.index]), value);
                  queueMicrotask(() => tx.oncomplete?.());
                },
                delete(key) { if (name === "media") metadata = null; else blocks.delete(JSON.stringify(key)); },
                getAll() { const req = {}; queueMicrotask(() => { req.result = [...blocks.values()]; req.onsuccess?.(); }); return req; }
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
const navigator = { storage: { getDirectory: async () => root, estimate: async () => lowQuota ? { quota: 100, usage: 100 } : { quota: 1e9, usage: 0 } } };
const self = {
  addEventListener(name, callback) { listeners.set(name, callback); },
  skipWaiting: async () => {}, clients: { claim: async () => {}, matchAll: async () => [{ url: "https://local.test/proto/range-prototype.html", postMessage(message, ports) {
    const port = ports[0];
    queueMicrotask(() => {
      if (failProvider) port.postMessage({ ok: false, name: "Error", error: "simulated host disconnect" });
      else {
        const start = message.index * blockSize;
        const end = Math.min(data.length, start + blockSize);
        const bytes = Uint8Array.from(data.subarray(start, end)).buffer;
        port.postMessage({ ok: true, bytes }, [bytes]);
      }
    });
  } }] }
};

vm.runInNewContext(source, { self, indexedDB, navigator, Response, Request, URL, Headers, ReadableStream, ArrayBuffer, AbortController, DOMException, MessageChannel, setTimeout, clearTimeout, console });

async function request(range, method = "GET") {
  const req = new Request("https://local.test/proto/room-media/TEST_A", { method, headers: range ? { Range: range } : {} });
  let responsePromise;
  listeners.get("fetch")({ request: req, respondWith(value) { responsePromise = value; } });
  return await responsePromise;
}

(async () => {
  let response = await request("bytes=4-9");
  assert.equal(response.status, 206);
  assert.equal(response.headers.get("Content-Range"), `bytes 4-9/${data.length}`);
  assert.equal(response.headers.get("Content-Length"), "6");
  assert.equal(response.headers.get("Accept-Ranges"), "bytes");
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), "456789");
  console.log("PASS 206 cross-block response, headers, and exact bytes");

  response = await request("bytes=-5");
  assert.equal(response.status, 206);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), "vwxyz");
  console.log("PASS suffix range");

  response = await request("bytes=32-35");
  assert.equal(response.status, 206);
  assert.equal(Buffer.from(await response.arrayBuffer()).toString(), "wxyz");
  assert.ok(blocks.has(JSON.stringify([metadata.id, 4])));
  console.log("PASS missing block fetched from provider, written to OPFS, then served");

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

  blocks.delete(JSON.stringify([metadata.id, 2])); files.delete("block-2"); failProvider = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 503);
  assert.equal(response.headers.get("X-Range-Missing"), "true");
  assert.equal(response.headers.get("Content-Length"), null);
  console.log("PASS unavailable host range returns retryable 503");

  failProvider = false; lowQuota = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 507);
  console.log("PASS simulated OPFS quota exhaustion returns 507");

  lowQuota = false; failStorage = true;
  response = await request("bytes=16-20");
  assert.equal(response.status, 503);
  console.log("PASS simulated OPFS read failure returns retryable error");

  failStorage = false; metadata = null;
  response = await request();
  assert.equal(response.status, 404);
  console.log("PASS absent room metadata returns 404");

  response = await request(null, "POST");
  assert.equal(response.status, 405);
  console.log("PASS unsupported method returns 405");
  console.log("All mocked Service Worker Range checks passed.");
})().catch(error => { console.error(error); process.exitCode = 1; });
