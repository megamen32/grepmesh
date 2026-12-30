"use strict";
const assert = require("node:assert/strict"), fs = require("node:fs"), test = require("node:test"), vm = require("node:vm");
vm.runInThisContext(fs.readFileSync("web/sources.js", "utf8"));
const S = globalThis.GrepMeshSources;

const src = (id, options = {}) => ({
  id, label: id, configured: true, default: false, capabilities: {}, ...options,
});
const files = src("files", { default: true, capabilities: { search: true, preview: true, indexed: true } });
const web = src("web", { default: true, capabilities: { search: true, semantic: true } });
const agent = src("agent", { capabilities: { search: true, summary: true, live: true } });
const off = src("off", { default: true, configured: false, setup: "set KEY", capabilities: { search: true, preview: true } });
const sources = [files, web, agent, off];

test("sourceList keeps identifiable sources and fails open to null", () => {
  const cases = [
    [{ sources: [files, { label: "no id" }] }, [files]],
    [{ sources: [] }, null],
    [{}, null],
    [null, null],
    [{ sources: "nope" }, null],
  ];
  for (const [payload, expected] of cases) assert.deepEqual(S.sourceList(payload), expected);
});

test("initialSelection uses saved ids that are known and configured, else defaults", () => {
  const cases = [
    [null, ["files", "web"]],
    [["agent", "off", "missing"], ["agent"]],
    [["off", "missing"], ["files", "web"]],
    [[], ["files", "web"]],
    [["web", "files"], ["files", "web"]],
    [["files", "files"], ["files"]],
  ];
  for (const [saved, expected] of cases) assert.deepEqual(S.initialSelection(sources, saved), expected, JSON.stringify(saved));
  assert.deepEqual(S.initialSelection([], ["files"]), []);
});

test("toggle adds a missing id and removes a present one without mutating input", () => {
  const cases = [
    [[], "files", ["files"]],
    [["files"], "web", ["files", "web"]],
    [["files", "web"], "files", ["web"]],
    [["files"], "missing", ["files", "missing"]],
  ];
  for (const [selection, id, expected] of cases) {
    const before = [...selection];
    assert.deepEqual(S.toggle(selection, id), expected);
    assert.deepEqual(selection, before);
  }
});

test("matching keeps sources that declare every required capability as true", () => {
  const cases = [
    [[], ["files", "web", "agent", "off"]],
    [["indexed"], ["files"]],
    [["semantic"], ["web"]],
    [["search", "preview"], ["files", "off"]],
    [["summary", "live"], ["agent"]],
    [["semantic", "indexed"], []],
  ];
  for (const [required, expected] of cases) assert.deepEqual(S.matching(sources, required).map((item) => item.id), expected, JSON.stringify(required));
});

test("searchPlan: preview sources go to files, other chosen sources go remote, unusable ones are dropped", () => {
  const cases = [
    [["files", "web"], [], { files: true, remote: ["web"] }],
    [["web"], [], { files: false, remote: ["web"] }],
    [["files"], [], { files: true, remote: [] }],
    [[], [], { files: false, remote: [] }],
    [["off", "agent"], [], { files: false, remote: ["agent"] }],
    [["files", "web", "agent"], ["semantic"], { files: false, remote: ["web"] }],
    [["files", "web", "agent"], ["summary"], { files: false, remote: ["agent"] }],
    [["files", "web"], ["indexed"], { files: true, remote: [] }],
    [["agent", "web"], [], { files: false, remote: ["web", "agent"] }],
  ];
  for (const [selection, required, expected] of cases) {
    assert.deepEqual(S.searchPlan(sources, selection, required), expected, `${JSON.stringify(selection)} ${JSON.stringify(required)}`);
  }
});

test("badges show true capabilities in order, with English labels and catalog tooltips", () => {
  const catalog = { indexed: "Searches a prebuilt index.", semantic: "Finds by meaning." };
  const cases = [
    [files, catalog, [{ name: "by index", meaning: "Searches a prebuilt index." }]],
    [web, catalog, [{ name: "by meaning", meaning: "Finds by meaning." }]],
    [agent, {}, [{ name: "live", meaning: "" }, { name: "with LLM summary", meaning: "" }]],
    [src("none"), catalog, []],
    [src("all", { capabilities: { indexed: true, live: true, semantic: true, summary: true, external: true } }), undefined, [
      { name: "by index", meaning: "" }, { name: "live", meaning: "" }, { name: "by meaning", meaning: "" },
      { name: "with LLM summary", meaning: "" }, { name: "external", meaning: "" },
    ]],
  ];
  for (const [source, catalogArg, expected] of cases) assert.deepEqual(S.badges(source, catalogArg), expected, source.id);
});

test("chips appear only for capabilities that some source has, and active chips are kept only when available", () => {
  const cases = [
    [sources, { semantic: "Finds by meaning." }, [
      { capability: "semantic", name: "by meaning", meaning: "Finds by meaning." },
      { capability: "indexed", name: "by index", meaning: "" },
      { capability: "summary", name: "with LLM summary", meaning: "" },
    ]],
    [[src("plain", { capabilities: { search: true } })], {}, []],
    [[web], {}, [{ capability: "semantic", name: "by meaning", meaning: "" }]],
  ];
  for (const [list, catalog, expected] of cases) assert.deepEqual(S.chips(list, catalog), expected);
  const active = [
    [sources, ["semantic", "live", "semantic"], ["semantic"]],
    [sources, [], []],
    [[web], ["indexed"], []],
    [sources, ["summary", "indexed"], ["summary", "indexed"]],
  ];
  for (const [list, selected, expected] of active) assert.deepEqual(S.activeChips(list, selected), expected);
});

test("statusText gives short Russian status for each source state", () => {
  const cases = [
    [{ state: "ok", hits: 3 }, "Найдено: 3"],
    [{ state: "ok" }, "Найдено: 0"],
    [{ state: "ok", hits: 2, degraded: ["semantic"] }, "Найдено: 2, поиск по смыслу недоступен"],
    [{ state: "ok", hits: 2, partial: true }, "Найдено: 2, неполно"],
    [{ state: "ok", hits: 1, partial: true, degraded: ["semantic"] }, "Найдено: 1, поиск по смыслу недоступен, неполно"],
    [{ state: "ok", hits: 1, degraded: ["summary"] }, "Найдено: 1"],
    [{ state: "timeout" }, "не успел ответить"],
    [{ state: "error", message: "connection refused" }, "ошибка: connection refused"],
    [{ state: "error" }, "ошибка: неизвестно"],
    [{ state: "unsupported" }, "недоступен"],
    [{ state: "unconfigured" }, "недоступен"],
    [{ state: "lacks_capability" }, "недоступен"],
    [{ state: "unknown" }, "недоступен"],
    [undefined, "недоступен"],
  ];
  for (const [status, expected] of cases) assert.equal(S.statusText(status, "ru"), expected, JSON.stringify(status));
});

test("sourceOutcome reads one source from a federated answer; failedOutcome carries the error", () => {
  const payload = {
    hits: [{ title: "a" }], source_status: { web: { state: "ok", hits: 1 } }, summaries: { web: "Short answer." },
  };
  assert.deepEqual(S.sourceOutcome(payload, "web"), {
    status: { state: "ok", hits: 1 }, hits: [{ title: "a" }], summary: "Short answer.",
  });
  assert.deepEqual(S.sourceOutcome(payload, "agent"), { status: { state: "unknown" }, hits: [{ title: "a" }], summary: "" });
  assert.deepEqual(S.sourceOutcome(null, "web"), { status: { state: "unknown" }, hits: [], summary: "" });
  assert.deepEqual(S.failedOutcome("down"), { status: { state: "error", message: "down" }, hits: [], summary: "" });
  assert.deepEqual(S.failedOutcome(undefined), { status: { state: "error", message: "" }, hits: [], summary: "" });
});

test("remoteFooter counts hits and reports sources that did not answer fully", () => {
  const ok = (n) => ({ status: { state: "ok", hits: n }, hits: Array.from({ length: n }, () => ({})), summary: "" });
  const cases = [
    [[], { kind: "complete", count: 0, text: "Поиск завершён." }],
    [[ok(2), ok(1)], { kind: "complete", count: 3, text: "Поиск завершён." }],
    [[ok(2), { status: { state: "timeout" }, hits: [], summary: "" }], { kind: "partial", count: 2, text: "не ответили полностью: 1 из 2" }],
    [[{ status: { state: "ok", partial: true }, hits: [{}], summary: "" }], { kind: "partial", count: 1, text: "не ответили полностью: 1 из 1" }],
  ];
  for (const [outcomes, expected] of cases) assert.deepEqual(S.remoteFooter(outcomes, "ru"), expected);
});

test("httpUrl accepts only http and https locator URLs", () => {
  const cases = [
    [{ url: "https://example.com/a" }, "https://example.com/a"],
    [{ url: " http://example.org/x?y=1 " }, "http://example.org/x?y=1"],
    [{ url: "javascript:alert(1)" }, null],
    [{ url: "ftp://example.com/file" }, null],
    [{ url: "https://" }, null],
    [{ url: 42 }, null],
    [{ path: "/etc/hosts" }, null],
    [undefined, null],
  ];
  for (const [locator, expected] of cases) assert.equal(S.httpUrl(locator), expected, JSON.stringify(locator));
});

test("timestampText formats ISO strings and millisecond numbers, and hides invalid values", () => {
  const cases = [
    ["2026-01-02T03:04:05Z", "2026-01-02 03:04"],
    [0, "1970-01-01 00:00"],
    [1767323045000, "2026-01-02 03:04"],
    ["not a date", ""],
    [null, ""],
    [undefined, ""],
    [{}, ""],
  ];
  for (const [value, expected] of cases) assert.equal(S.timestampText(value), expected, String(value));
});

const mesh = [{ id: "a", searchHosts: ["a", "a2"] }, { id: "b" }, { id: "c", searchHosts: ["a2", "c"] }];
const target = { host: "b", path: "/srv" };
[
  ["no hosts known", {}, { query: "q" }],
  ["all hosts are expanded once", { hosts: mesh }, { query: "q", hosts: ["a", "a2", "b", "c"] }],
  ["a host with several search hosts", { hosts: mesh, selectedHost: "a" }, { query: "q", hosts: ["a", "a2"] }],
  ["a host with none searches itself", { hosts: mesh, selectedHost: "b" }, { query: "q", hosts: "b" }],
  ["a host missing from the catalog", { hosts: mesh, selectedHost: "z" }, { query: "q", hosts: "z" }],
  ["an open folder wins over the host", { hosts: mesh, selectedHost: "a", browseTarget: target }, { query: "q", hosts: "b", roots: ["/srv"] }],
  ["reveal is sent only when on", { reveal: true }, { query: "q", reveal: true }],
].forEach(([name, view, expected]) => test(`file request: ${name}`, () => assert.deepEqual(S.fileRequest("q", view), expected)));

test("remote request names one source and carries only the options that are on", () => {
  assert.deepEqual(S.remoteRequest("q", "herder"), { query: "q", sources: ["herder"], limit: 20 });
  assert.deepEqual(S.remoteRequest("q", "herder", { reveal: true, chips: ["summary"] }), { query: "q", sources: ["herder"], limit: 20, reveal: true, summarize: true });
  assert.deepEqual(S.remoteRequest("q", "herder", { reveal: false, chips: ["semantic"] }), { query: "q", sources: ["herder"], limit: 20 });
});


test("source presentation localizes built-ins without rewriting source data", () => {
  const cases = [
    [{ label: "Files", configured: true, description: "Search files." }, "en", { label: "Files", tooltip: "Search files." }],
    [{ label: "Files", configured: true, description: "Search files." }, "ru", { label: "Файлы", tooltip: "Поиск по тексту файлов на узлах GrepMesh; file_hosts и file_roots ограничивают область поиска." }],
    [{ label: "Messages (UserIO)", configured: false, setup: "Set GREPMESH_USERIO_MCP_URL and GREPMESH_USERIO_TOKEN." }, "ru", { label: "Сообщения (UserIO)", tooltip: "Задайте GREPMESH_USERIO_MCP_URL и GREPMESH_USERIO_TOKEN." }],
    [{ label: "Spacedrive", configured: false, setup: "Set GREPMESH_SPACEDRIVE_BIN to the absolute path to the nightly or beta sd CLI and run sd start." }, "ru", { label: "Spacedrive", tooltip: "Укажите в GREPMESH_SPACEDRIVE_BIN абсолютный путь к nightly- или beta-версии CLI sd и выполните sd start." }],
    [{ label: "Spacedrive", configured: false, setup: "Needs the owner's own access." }, "ru", { label: "Spacedrive", tooltip: "Needs the owner's own access." }],
    [{ id: "custom", setup: "Contact an admin." }, "ru", { label: "custom", tooltip: "Contact an admin." }],
  ];
  for (const [source, language, expected] of cases) assert.deepEqual(S.sourcePresentation(source, language), expected);
  assert.deepEqual(S.badges(files, {}, "ru"), [{ name: "по индексу", meaning: "Ищет по готовому индексу." }]);
});
