// Writes sdk.json: values the Workflow SDK's serializer writes, as devalue
// text, which the devalue tests read. Run with `npm install && npm run
// generate`. The Rust SDK's devalue tests read the same values, from the
// same script.
const NM = new URL("./node_modules", import.meta.url).pathname;
const imp = (p) => import(`${NM}/${p}`);
const ser = await imp("@workflow/core/dist/serialization.js");
const cls = await imp("@workflow/core/dist/class-serialization.js");
const serde = await imp("@workflow/serde/dist/index.js");
const errors = await imp("@workflow/errors/dist/index.js");
const { FatalError, RetryableError, HookConflictError, LockFailedError } = errors;

const text = async (v) => {
  const bytes = await ser.dehydrateStepReturnValue(v, "wrun_01TEST", undefined, [], globalThis, false, false, false);
  const s = Buffer.from(bytes).toString("utf8");
  if (!s.startsWith("devl")) throw new Error("unexpected format " + s.slice(0, 4));
  return s.slice(4);
};
const withStack = (e) => Object.assign(e, { stack: `${e.name}: ${e.message}` });

class Point {
  static classId = "class//./point//Point";
  constructor(x, y) { this.x = x; this.y = y; }
  static [serde.WORKFLOW_SERIALIZE](p) { return { x: p.x, y: p.y }; }
  static [serde.WORKFLOW_DESERIALIZE](d) { return new Point(d.x, d.y); }
}
cls.registerSerializationClass(Point.classId, Point);

const bytes = [1, 2, 3, 250, 255, 0, 128, 64];
const values = {
  date: new Date("2024-01-02T03:04:05.678Z"),
  dateEpoch: new Date(0),
  dateBeforeEpoch: new Date("1969-07-20T20:17:40.000Z"),
  dateFarFuture: new Date(8.64e15),
  dateNegativeYear: new Date(-62198755200000),
  dateInvalid: new Date(NaN),
  set: new Set(["a", 1, "b"]),
  setEmpty: new Set(),
  map: new Map([["k", 1], [2, "v"]]),
  mapStringKeys: new Map([["a", 1]]),
  url: new URL("https://example.com/a?b=c#d"),
  urlSearchParams: new URLSearchParams([["a", "1"], ["b", "x y&z"]]),
  urlSearchParamsEmpty: new URLSearchParams(),
  headers: new Headers([["Content-Type", "text/plain"], ["x-a", "1"], ["X-A", "2"]]),
  headersEmpty: new Headers(),
  regExp: /a+b\/c/gi,
  error: withStack(new Error("boom")),
  errorNamed: Object.assign(withStack(new Error("custom")), { name: "MyError" }),
  errorCause: withStack(new Error("outer", { cause: withStack(new Error("inner")) })),
  errorNoStack: Object.assign(new Error("nostack"), { stack: undefined }),
  typeError: withStack(new TypeError("bad type")),
  rangeError: withStack(new RangeError("bad range")),
  referenceError: withStack(new ReferenceError("bad ref")),
  syntaxError: withStack(new SyntaxError("bad syntax")),
  evalError: withStack(new EvalError("bad eval")),
  uriError: withStack(new URIError("bad uri")),
  aggregateError: withStack(new AggregateError([withStack(new Error("one")), "two"], "many")),
  fatalError: withStack(new FatalError("fatal")),
  retryableError: withStack(new RetryableError("later", { retryAfter: new Date("2030-01-01T00:00:00.000Z") })),
  hookConflictError: withStack(new HookConflictError("tok", "wrun_OTHER")),
  lockFailedError: withStack(new LockFailedError("key", "timeout")),
  domException: withStack(new DOMException("aborted", "AbortError")),
  int8Array: new Int8Array([-128, -1, 0, 1, 127]),
  uint8Array: new Uint8Array(bytes),
  uint8ArrayEmpty: new Uint8Array(),
  uint8ClampedArray: new Uint8ClampedArray([0, 255, 128]),
  int16Array: new Int16Array([-32768, -1, 0, 1, 32767]),
  uint16Array: new Uint16Array([0, 1, 65535]),
  int32Array: new Int32Array([-2147483648, -1, 0, 2147483647]),
  uint32Array: new Uint32Array([0, 1, 4294967295]),
  float32Array: new Float32Array([1.5, -0.25, Infinity]),
  float64Array: new Float64Array([1.5, -0.1, NaN]),
  bigInt64Array: new BigInt64Array([-9223372036854775808n, -1n, 0n, 9223372036854775807n]),
  bigUint64Array: new BigUint64Array([0n, 18446744073709551615n]),
  arrayBuffer: new Uint8Array(bytes).buffer,
  arrayBufferEmpty: new ArrayBuffer(0),
  dataView: new DataView(new Uint8Array(bytes).buffer, 2, 3),
  bigInt: 12345678901234567890n,
  bigIntNegative: -42n,
  request: new Request("https://example.com/hook?x=1", { method: "POST", headers: { "content-type": "application/json", "x-id": "7" } }),
  requestGet: new Request("https://example.com/"),
  response: new Response(null, { status: 201, statusText: "Created", headers: { "x-a": "1" } }),
  responseDefault: new Response(null),
  instance: new Point(1, 2),
  class: Point,
  mixed: { when: new Date(1000), tags: new Set(["x"]), link: new URL("https://a.example/"), n: 1n },
};

const out = {};
for (const [k, v] of Object.entries(values)) out[k] = await text(v);
console.log(JSON.stringify(out, null, 2));
