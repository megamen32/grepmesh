(() => {
  "use strict";
  // Pure decisions for the source sidebar. No DOM, no I/O.
  // The core knows sources only by their declared capabilities; nothing here branches on a source id.
  const LABELS = Object.freeze({
    indexed: ["by index", "по индексу", "Ищет по готовому индексу."],
    live: ["live", "вживую", "Ищет в актуальных данных, даже если их ещё нет в индексе."],
    semantic: ["by meaning", "по смыслу", "Ищет по смыслу, а не только по словам."],
    summary: ["with LLM summary", "с ответом LLM", "Может дать ответ с помощью языковой модели."],
    external: ["external", "внешний", "Запрос отправляется за пределы серверов владельца."],
  });
  // Built-in source copy is localized; configured names and result content are not.
  const RU_SOURCE_COPY = new Map([
    ["Files", ["Файлы", "Поиск по тексту файлов на узлах GrepMesh; file_hosts и file_roots ограничивают область поиска."]],
    ["Local transcripts", ["Локальные журналы", "Журналы сеансов агентов на этом узле: сообщения со всеми словами запроса, один результат на сеанс."]],
    ["Web (Keenable)", ["Веб (Keenable)", "Общедоступные веб-страницы. Запрос отправляется внешнему сервису, поэтому поиск выполняется только при явном выборе."]],
    ["GitHub", ["GitHub", "Репозитории, задачи и запросы на слияние."]],
    ["Spacedrive", ["Spacedrive", "Файлы из настроенной библиотеки Spacedrive через её локальный сервер MCP."]],
    ["Hindsight", ["Hindsight", "Долговременные заметки, сохранённые агентами."]],
    ["Agent sessions (herder)", ["Сеансы агентов (herder)", "Сообщения агентов и людей во всех сеансах agent-herder."]],
    ["Messages (UserIO)", ["Сообщения (UserIO)", "Чаты и почта владельца: Telegram, VK, WhatsApp, Matrix, электронная почта и другие."]],
  ]);
  // Only translate standard setup instructions, not diagnostics returned in their place.
  const RU_SETUP_COPY = new Map([
    ["No agent session logs here. Set GREPMESH_TRANSCRIPT_ROOTS.", "Журналы сеансов не найдены. Задайте GREPMESH_TRANSCRIPT_ROOTS."],
    ["Set GREPMESH_SPACEDRIVE_BIN to the absolute path to the nightly or beta sd CLI and run sd start.", "Укажите в GREPMESH_SPACEDRIVE_BIN абсолютный путь к nightly- или beta-версии CLI sd и выполните sd start."],
    ["Set GREPMESH_HINDSIGHT_API_URL and, if needed, GREPMESH_HINDSIGHT_TOKEN.", "Задайте GREPMESH_HINDSIGHT_API_URL и, при необходимости, GREPMESH_HINDSIGHT_TOKEN."],
    ["Set GREPMESH_HERDER_MCP_URL and GREPMESH_HERDER_TOKEN.", "Задайте GREPMESH_HERDER_MCP_URL и GREPMESH_HERDER_TOKEN."],
    ["Set GREPMESH_USERIO_MCP_URL and GREPMESH_USERIO_TOKEN.", "Задайте GREPMESH_USERIO_MCP_URL и GREPMESH_USERIO_TOKEN."],
  ]);
  const CHIP_CAPABILITIES = Object.freeze(["semantic", "indexed", "summary"]);
  const text = (value) => (value == null ? "" : String(value));
  const has = (source, name) => source?.capabilities?.[name] === true;
  const unique = (items) => items.filter((item, index) => items.indexOf(item) === index);
  const hitsText = (count, language) => language === "ru" ? `Найдено: ${count}` : `Found: ${count}`;
  const capabilityLabel = (name, catalog, language) => {
    const [en, ru, meaning] = LABELS[name];
    return { name: language === "ru" ? ru : en, meaning: language === "ru" ? meaning : text(catalog?.[name]) };
  };

  const sourcePresentation = (source, language) => {
    const configured = source.configured === true;
    const label = source.label || source.id;
    const [name, description] = language === "ru" ? RU_SOURCE_COPY.get(label) ?? [] : [];
    const setup = text(source.setup);
    const setupLabel = language === "ru" ? RU_SETUP_COPY.get(setup) ?? setup : setup;
    return { label: name ?? label, tooltip: configured ? description ?? text(source.description) : setupLabel };
  };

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
  const badges = (source, catalog = {}, language = "en") => Object.keys(LABELS)
    .filter((name) => has(source, name))
    .map((name) => capabilityLabel(name, catalog, language));
  const chips = (sources, catalog = {}, language = "en") => CHIP_CAPABILITIES
    .filter((name) => sources.some((source) => has(source, name)))
    .map((name) => ({ capability: name, ...capabilityLabel(name, catalog, language) }));
  const activeChips = (sources, active = []) => {
    const available = CHIP_CAPABILITIES.filter((name) => sources.some((source) => has(source, name)));
    return unique(active.filter((name) => available.includes(name)));
  };
  const statusText = (status, language = "en") => {
    const ru = language === "ru", state = status?.state;
    if (state === "ok") {
      const notes = [
        ...(Array.isArray(status.degraded) && status.degraded.includes("semantic") ? [ru ? "поиск по смыслу недоступен" : "semantic search unavailable"] : []),
        ...(status.partial === true ? [ru ? "неполно" : "incomplete"] : []),
      ];
      return [hitsText(Number(status.hits) || 0, language), ...notes].join(", ");
    }
    if (state === "timeout") return ru ? "не успел ответить" : "timed out";
    if (state === "error") return ru ? `ошибка: ${text(status.message) || "неизвестно"}` : `error: ${text(status.message) || "unknown"}`;
    return ru ? "недоступен" : "unavailable";
  };
  const sourceOutcome = (payload, id) => ({
    status: payload?.source_status?.[id] ?? { state: "unknown" },
    hits: Array.isArray(payload?.hits) ? payload.hits : [],
    summary: text(payload?.summaries?.[id]),
  });
  const failedOutcome = (message) => ({ status: { state: "error", message: text(message) }, hits: [], summary: "" });
  const remoteFooter = (outcomes, language = "en") => {
    const total = outcomes.reduce((sum, outcome) => sum + outcome.hits.length, 0);
    const failed = outcomes.filter((outcome) => outcome.status.state !== "ok" || outcome.status.partial === true).length;
    return failed
      ? { kind: "partial", count: total, text: language === "ru" ? `не ответили полностью: ${failed} из ${outcomes.length}` : `Incomplete sources: ${failed} of ${outcomes.length}` }
      : { kind: "complete", count: total, text: language === "ru" ? "Поиск завершён." : "Search complete." };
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
    sourceList, sourcePresentation, initialSelection, toggle, matching, searchPlan, badges, chips, activeChips,
    hitsText, statusText, sourceOutcome, failedOutcome, remoteFooter, httpUrl, timestampText,
    fileRequest, remoteRequest,
  });
  globalThis.GrepMeshSources = api;
})();
