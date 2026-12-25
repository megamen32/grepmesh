(() => {
  "use strict";
  // Pure decisions for the "Где искать" sidebar. No DOM, no I/O.
  // The core knows sources only by their declared capabilities; nothing here branches on a source id.
  const LABELS = Object.freeze([
    ["indexed", "по индексу"], ["live", "живой"], ["semantic", "по смыслу"], ["summary", "с ответом LLM"], ["external", "внешний"],
  ]);
  const CHIP_CAPABILITIES = Object.freeze(["semantic", "indexed", "summary"]);
  const text = (value) => (value == null ? "" : String(value));
  const has = (source, name) => source?.capabilities?.[name] === true;
  const unique = (items) => items.filter((item, index) => items.indexOf(item) === index);
  const labelOf = (name) => LABELS.find(([key]) => key === name)?.[1] ?? name;

  const sourceList = (payload) => {
    const list = Array.isArray(payload?.sources) ? payload.sources.filter((source) => source && typeof source.id === "string") : [];
    return list.length ? list : null;
  };
  const initialSelection = (sources, saved) => {
    const usable = sources.filter((source) => source.configured === true);
    const savedUsable = Array.isArray(saved) ? usable.filter((source) => saved.includes(source.id)) : [];
    const picked = savedUsable.length ? savedUsable : usable.filter((source) => source.default === true);
    return unique(picked.map((source) => source.id));
  };
  const toggle = (selection, id) => (selection.includes(id) ? selection.filter((item) => item !== id) : [...selection, id]);
  const matching = (sources, required = []) => sources.filter((source) => required.every((name) => has(source, name)));
  const searchPlan = (sources, selection, required = []) => {
    const chosen = matching(sources, required).filter((source) => selection.includes(source.id) && source.configured === true);
    return {
      files: chosen.some((source) => has(source, "preview")),
      remote: chosen.filter((source) => !has(source, "preview")).map((source) => source.id),
    };
  };
  const badges = (source, catalog = {}) => LABELS
    .filter(([name]) => has(source, name))
    .map(([name, label]) => ({ name: label, meaning: text(catalog?.[name]) }));
  const chips = (sources, catalog = {}) => CHIP_CAPABILITIES
    .filter((name) => sources.some((source) => has(source, name)))
    .map((name) => ({ capability: name, name: labelOf(name), meaning: text(catalog?.[name]) }));
  const activeChips = (sources, active = []) => {
    const available = chips(sources).map((chip) => chip.capability);
    return unique(active.filter((name) => available.includes(name)));
  };
  const statusText = (status) => {
    const state = status?.state;
    if (state === "ok") {
      const notes = [
        ...(Array.isArray(status.degraded) && status.degraded.includes("semantic") ? ["поиск по смыслу недоступен"] : []),
        ...(status.partial === true ? ["неполно"] : []),
      ];
      return [`${Number(status.hits) || 0} найдено`, ...notes].join(", ");
    }
    if (state === "timeout") return "не успел ответить";
    if (state === "error") return `ошибка: ${text(status.message) || "неизвестно"}`;
    return "недоступен";
  };
  const sourceOutcome = (payload, id) => ({
    status: payload?.source_status?.[id] ?? { state: "unknown" },
    hits: Array.isArray(payload?.hits) ? payload.hits : [],
    summary: text(payload?.summaries?.[id]),
  });
  const failedOutcome = (message) => ({ status: { state: "error", message: text(message) }, hits: [], summary: "" });
  const remoteFooter = (outcomes) => {
    const total = outcomes.reduce((sum, outcome) => sum + outcome.hits.length, 0);
    const failed = outcomes.filter((outcome) => outcome.status.state !== "ok" || outcome.status.partial === true).length;
    return failed
      ? { kind: "partial", count: total, text: `не ответили полностью: ${failed} из ${outcomes.length}` }
      : { kind: "complete", count: total, text: "Поиск завершён." };
  };
  const httpUrl = (locator) => {
    const url = typeof locator?.url === "string" ? locator.url.trim() : "";
    return /^https?:\/\/\S+$/i.test(url) ? url : null;
  };
  const timestampText = (value) => {
    const date = typeof value === "number" || typeof value === "string" ? new Date(value) : null;
    return date && !Number.isNaN(date.getTime()) ? date.toISOString().slice(0, 16).replace("T", " ") : "";
  };
  // Which hosts and folder a file search covers: an open folder, else the chosen host, else every host.
  const hostsOf = (host, id) => host?.searchHosts || [id];
  const fileScope = ({ hosts, selectedHost, browseTarget }) => {
    if (browseTarget) return { hosts: browseTarget.host, roots: [browseTarget.path] };
    if (selectedHost) {
      const chosen = hostsOf(hosts?.find((host) => host.id === selectedHost), selectedHost);
      return { hosts: chosen.length === 1 ? chosen[0] : chosen };
    }
    return hosts?.length ? { hosts: unique(hosts.flatMap((host) => hostsOf(host, host.id))) } : {};
  };
  const fileRequest = (query, view = {}) => ({ query, ...(view.reveal ? { reveal: true } : {}), ...fileScope(view) });
  const remoteRequest = (query, id, { reveal = false, chips: active = [] } = {}) => ({
    query, sources: [id], limit: 20, ...(reveal ? { reveal: true } : {}), ...(active.includes("summary") ? { summarize: true } : {}),
  });

  const api = Object.freeze({
    sourceList, initialSelection, toggle, matching, searchPlan, badges, chips, activeChips,
    statusText, sourceOutcome, failedOutcome, remoteFooter, httpUrl, timestampText,
    fileRequest, remoteRequest,
  });
  globalThis.GrepMeshSources = api;
})();
