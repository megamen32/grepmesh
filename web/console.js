(() => {
  "use strict";

  function previewAfterClose({reveal, previewPayload, previewPayloads, previewMode, redactedPreview}, loading) {
    if (!reveal && previewPayload) return {previewPayload, previewPayloads, previewMode, unavailable:false};
    if (redactedPreview) return {...redactedPreview, unavailable:false};
    return {previewPayload:null, previewPayloads:{}, previewMode:"source", unavailable:reveal || loading};
  }
  if (typeof module === "object" && module.exports) {
    module.exports = {previewAfterClose};
    return;
  }

  const api = Object.freeze({ catalog: "/api/catalog", browse: "/api/browse", search: "/api/search", searchEvents: "/api/search/events", preview: "/api/preview", settings: "/api/settings", backup: "/api/backup/availability", sources: "/api/sources", federated: "/api/federated/search" });
  const language = /^ru(?:-|$)/i.test(navigator.language) ? "ru" : "en";
  const tr = (en, ru) => language === "ru" ? ru : en;
  // Protocol values stay unchanged; only their display labels are localized.
  const ruEnums = new Map(Object.entries({
    healthy: "в сети", offline: "не в сети", degraded: "с ограничениями", unknown: "неизвестно",
    Ready: "Готово", Unknown: "Неизвестно", Degraded: "С ограничениями", Corrupt: "Повреждён",
    Building: "Строится", Rebuilding: "Перестраивается", Empty: "Пуст", Unavailable: "Недоступен",
    available: "доступен", stale: "устарел", unavailable: "недоступен", unconfigured: "не настроен",
    directory: "папка", file: "файл", other: "другое", complete: "завершён", partial: "неполный",
    running: "выполняется", truncated: "сокращён", timeout: "истекло время ожидания", error: "ошибка",
  }));
  const enumLabel = value => language === "ru" ? ruEnums.get(value) ?? value : value;
  const $ = (id) => document.getElementById(id);
  const sourceModel = globalThis.GrepMeshSources || null;
  const markdownRenderer = typeof markdownit === "function" ? markdownit({ html: false, linkify: false, typographer: false }) : null;
  const dom = {
    connection: $("connection"), form: $("search-form"), query: $("query"), refresh: $("refresh-catalog"),
    button: $("search-button"), state: $("search-state"), hosts: $("host-sidebar"), locations: $("locations-sidebar"), results: $("results"),
    count: $("results-count"), preview: $("preview"), failures: $("host-failures"), backupBadge: $("backup-badge"), backup: $("backup-body"),
    matchNavigation: $("match-navigation"), matchPosition: $("match-position"), previousMatch: $("previous-match"), nextMatch: $("next-match"),
    fileEditor: $("file-editor-dialog"), fileEditorTitle: $("file-editor-title"), fileEditorClose: $("file-editor-close"), fileEditorSidebar: $("file-editor-sidebar"), fileEditorMain: $("file-editor-main"),
    fileTable: $("file-table"), sourceResults: $("source-results"), sourcesSection: $("sources-section"), sourcesList: $("sources-sidebar"), sourceChipList: $("source-chips"),
  };
  const state = { catalog: null, selected: null, selectedHost: "", selectedRoot: null, browseTarget: null, hostRootView: false, results: [], matches: [], matchIndex: -1, mode: "browse", sort: "name", direction: 1, history: [], historyIndex: -1, statuses: [], telemetry: [], bookmarks: readBookmarks(), viewVersion: 0, previewBody: null, previewEntry: null, previewPayload: null, previewPayloads: {}, previewMode: "source", redactedPreview: null, previewRequest: null, redaction: { console: "reveal_on_request" }, reveal: false, sources: null, sourceCatalog: {}, sourceSelection: [], sourceChips: [] };

  function localizePage() {
    document.documentElement.lang = language;
    if(language !== "ru")return;
    for(const node of document.querySelectorAll("[data-ru]"))node.firstChild.nodeValue = node.dataset.ru;
    for(const attribute of ["aria-label","title","placeholder"]){
      for(const node of document.querySelectorAll(`[data-ru-${attribute}]`)){
        node.setAttribute(attribute,node.getAttribute(`data-ru-${attribute}`));
      }
    }
  }

  function text(value) { return value == null ? "" : String(value); }
  function pick(object, keys, fallback = undefined) { for (const key of keys) if (object && object[key] !== undefined && object[key] !== null) return object[key]; return fallback; }
  function dataOf(payload) { return payload && typeof payload.data === "object" && !Array.isArray(payload.data) ? payload.data : (payload || {}); }
  function errorMessage(error) { return error instanceof Error ? error.message : text(error) || tr("The local API is unavailable.","Локальный API недоступен."); }
  function clear(node) { node.replaceChildren(); return node; }
  function element(name, className, value) { const node = document.createElement(name); if (className) node.className = className; if (value !== undefined) node.textContent = text(value); return node; }
  function formatCount(count) { return tr(`${count} ${count === 1 ? "match" : "matches"}`,`Совпадений: ${count}`); }
  function setConnection(kind, message) { dom.connection.className = `connection ${kind || ""}`; dom.connection.lastElementChild.textContent = message; }
  function setSearchState(kind, message) { dom.state.className = `search-state ${kind}`; dom.state.lastElementChild.textContent = message; }
  async function request(url, options = {}) {
    const response = await fetch(url, { headers: { Accept: "application/json", ...(options.body ? { "Content-Type": "application/json" } : {}) }, ...options });
    const raw = await response.text(); let body = {};
    try { body = raw ? JSON.parse(raw) : {}; } catch { throw new Error(tr("The local API returned an invalid response.","Локальный API вернул неверный ответ.")); }
    if (!response.ok) throw new Error(pick(body, ["error", "message"], tr(`Request failed (${response.status}).`,`Ошибка запроса (${response.status}).`)));
    return body;
  }
  function physicalHostId(id) {
    const suffixes = ["-cloud-text", "-cloud-ocr", "-yadisk", "-cloud-full"];
    for (const base of ["server-100", "server-44", "server-88"]) {
      if (id === base || suffixes.some((suffix) => id === base + suffix)) return base;
    }
    return id;
  }
  function hostHealthRank(health) {
    return { healthy: 3, degraded: 2, unknown: 1, offline: 0 }[health] ?? 1;
  }
  async function loadRedaction() { try { const data = await request(api.settings); state.redaction = data.redaction || { console: "reveal_on_request" }; } catch { state.redaction = { console: "reveal_on_request" }; } if(state.previewPayload)renderFilePreview(); }
  function catalogEntries(payload) {
    const source = dataOf(payload);
    const rawHosts = pick(source, ["hosts", "nodes", "available_hosts"], []);
    const groups = new Map();
    const rootsFor = (entry, rawId) => Array.isArray(entry?.roots)
      ? entry.roots.map((root) => ({
          host: text(typeof root === "string" ? rawId : pick(root, ["host", "host_id"], rawId)),
          path: text(typeof root === "string" ? root : pick(root, ["path", "root", "id"])),
          name: text(typeof root === "string" ? root : pick(root, ["name", "label", "path", "root", "id"]))
        })).filter((root) => root.host && root.path)
      : [];
    for (const entry of (Array.isArray(rawHosts) ? rawHosts : [])) {
      const rawId = text(typeof entry === "string" ? entry : pick(entry, ["id", "host_id", "host"]));
      if (!rawId) continue;
      const id = physicalHostId(rawId);
      const health = text(typeof entry === "string" ? "unknown" : pick(entry, ["health"], "unknown"));
      const group = groups.get(id) || {
        id,
        label: text(typeof entry === "string" ? id : pick(entry, ["label", "name"], id)),
        health: "unknown",
        lastError: "",
        roots: [],
        searchHosts: [],
        sources: []
      };
      const firstSource = group.searchHosts.length === 0;
      if (!group.searchHosts.includes(rawId)) group.searchHosts.push(rawId);
      if (rawId !== id && !group.sources.includes(rawId)) group.sources.push(rawId);
      if (firstSource || hostHealthRank(health) > hostHealthRank(group.health)) group.health = health;
      const error = text(typeof entry === "string" ? "" : pick(entry, ["last_error"], ""));
      if (health === "offline" && error) group.lastError = error;
      group.roots.push(...rootsFor(entry, rawId));
      groups.set(id, group);
    }
    const hosts = [...groups.values()].map((host) => ({
      ...host,
      roots: host.roots.filter((root, index, items) =>
        items.findIndex((candidate) => candidate.host === root.host && candidate.path === root.path) === index)
    }));
    const rootValues = pick(source, ["roots", "available_roots"], []);
    const roots = hosts.flatMap((host) => host.roots);
    if (!roots.length) {
      const fallbackHost = hosts.length === 1 ? hosts[0].id : "";
      roots.push(...(Array.isArray(rootValues) ? rootValues : []).map((entry) => ({
        host: text(typeof entry === "string" ? fallbackHost : pick(entry, ["host", "host_id"], fallbackHost)),
        path: text(typeof entry === "string" ? entry : pick(entry, ["id", "path", "root"])),
        name: text(typeof entry === "string" ? entry : pick(entry, ["name", "label", "path", "root", "id"]))
      })).filter((root) => root.path));
    }
    return {
      hosts,
      roots: roots.filter((root, index, items) =>
        items.findIndex((candidate) => candidate.host === root.host && candidate.path === root.path) === index)
    };
  }
  function visibleRoots() {
    const host = state.catalog?.hosts.find((item) => item.id === state.selectedHost);
    return state.selectedHost ? (host?.roots || []) : (state.catalog?.roots || []);
  }
  function resetMatchNavigation() {
    state.matches = []; state.matchIndex = -1;
    dom.matchNavigation.hidden = true; dom.matchPosition.textContent = "";
    dom.previousMatch.disabled = true; dom.nextMatch.disabled = true;
  }
  function resetPreview() {
    resetMatchNavigation();
    state.previewBody = null; state.previewEntry = null; state.previewPayload = null; state.previewPayloads = {}; state.previewMode = "source"; state.redactedPreview = null;
    const preview = clear(dom.preview); preview.className = "preview-empty";
    preview.append(element("span", "file-icon folder large"), element("p", "", tr("No file selected.","Файл не выбран.")), element("small", "", tr("Choose a file or folder to inspect its details.","Выберите файл или папку, чтобы посмотреть сведения.")));
  }
  function renderHosts() {
    const hosts = clear(dom.hosts);
    const all = element("button", `host-item ${state.selectedHost ? "" : "selected"}`); all.type = "button"; all.append(element("span", "host-item-icon", "◉"), element("span", "", tr("All available hosts","Все доступные узлы"))); all.addEventListener("click", () => selectHost("")); hosts.append(all);
    (state.catalog?.hosts || []).forEach((host) => {
      const button = element("button", `host-item ${host.id === state.selectedHost ? "selected" : ""}`); button.type = "button";
      const status = state.statuses.find(item=>item.host_id === host.id);
      button.append(element("span", "host-item-icon", "▱"), element("span", "host-name", host.label || host.id), element("small", `host-health ${host.health || "unknown"}`, enumLabel(host.health || "unknown")), element("small", "host-metrics", status ? `${state.statusStale ? tr("Last known: ","Последние данные: ") : ""}${enumLabel(status.index_state || "Unknown")} · ${tr(`${formatBytes(status.index_db_bytes)} index`,`индекс ${formatBytes(status.index_db_bytes)}`)}` : host.lastError || tr("Index status unavailable","Состояние индекса недоступно")));
      if(status?.index_current_path) {const current=element("small","host-current",status.index_current_path);current.title=status.index_current_path;button.append(current);}
      const timing=latestHostTiming(host.id); if(timing) button.append(element("small","host-metrics",tr(`Last search ${formatDuration(timing.duration_ms)}`,`Последний поиск: ${formatDuration(timing.duration_ms)}`)));
      button.addEventListener("click", () => selectHost(host.id)); hosts.append(button);
    });
  }
  function rootEntries() { return visibleRoots().map(root => ({ host: root.host, name: root.name && root.name !== root.path ? root.name : basename(root.path), path: root.path, kind: "directory", size: null, modified: null, created: null, key: `root:${root.host}:${root.path}` })); }
  function renderHostRootEntries() {
    const entries = rootEntries(); state.results = entries;
    if (!entries.length) { clear(dom.results).append(element("div","empty-results",state.selectedHost ? tr("No configured folders are available for this Device.","Для этого устройства нет настроенных папок.") : tr("No configured folders are available.","Нет настроенных папок."))); dom.count.textContent = tr("0 folders","Папок: 0"); setSearchState("complete",tr("No folders configured.","Папки не настроены.")); return; }
    renderBrowseEntries(entries); dom.count.textContent = tr(`${entries.length} ${entries.length === 1 ? "folder" : "folders"}`,`Папок: ${entries.length}`); setSearchState("complete",tr("Locations ready.","Расположения готовы."));
  }
  function selectHost(hostId) { state.viewVersion++; hideSourceResults(); state.selectedHost = hostId; state.selectedRoot = null; state.browseTarget = null; state.hostRootView = true; state.selected = null; state.results = []; state.mode = "browse"; renderHosts(); renderLocations(); renderHostRootEntries(); resetPreview(); renderPath(); renderHostDetail(); renderHostFailures([]); showFiles(); }
  function selectRoot(root) { state.selectedRoot = root; state.browseTarget = root; state.hostRootView = false; state.selected = null; state.mode = "browse"; renderLocations(); resetPreview(); browseDirectory(root); }
  function selectLocation(event) { const button = event.target?.closest?.(".location-item"); if (!button || !dom.locations.contains(button)) return; const root = visibleRoots().find((candidate) => candidate.host === button.dataset.host && candidate.path === button.dataset.root); if (root) selectRoot(root); }
  function renderLocations() {
    const locations = clear(dom.locations); const roots = visibleRoots();
    if (!roots.length) { locations.append(element("p", "sidebar-empty", tr("No configured Locations are available for this Device.","Для этого устройства нет настроенных расположений."))); return; }
    roots.forEach((root) => {
      const button = element("button", `location-item ${root.path === state.selectedRoot?.path && root.host === state.selectedRoot?.host ? "selected" : ""}`); button.type = "button"; button.dataset.root = root.path; button.dataset.host = root.host;
      button.title = root.path; button.append(element("span", "file-icon folder"), element("span", "location-name", basename(root.path)), element("small", "", root.host || tr("configured drive","настроенный диск"))); locations.append(button);
    });
  }
  function renderBrowsePlaceholder() { clear(dom.results); dom.count.textContent = tr("Choose a Location","Выберите расположение"); const empty = element("div", "empty-results"); empty.append(element("span", "empty-icon", "▱"), element("p", "", tr("Select a Location to browse its immediate entries.","Выберите расположение, чтобы посмотреть его содержимое.")), element("small", "", tr("Devices and Locations stay available in the sidebar while you browse.","Устройства и расположения доступны в боковой панели."))); dom.results.append(empty); }
  function renderCatalog(payload) { state.catalog = catalogEntries(payload); reconcileHostStatus(); if (state.selectedHost && !state.catalog.hosts.some((host) => host.id === state.selectedHost)) state.selectedHost = ""; if (state.selectedRoot && !state.catalog.roots.some((root) => root.host === state.selectedRoot.host && root.path === state.selectedRoot.path)) state.selectedRoot = null; renderHosts(); renderLocations(); renderPath(); if (!state.browseTarget && state.mode === "browse") { if (state.hostRootView) renderHostRootEntries(); else renderBrowsePlaceholder(); } setConnection("ready", state.catalog.hosts.length ? tr(`${state.catalog.hosts.length} hosts configured`,`Настроено узлов: ${state.catalog.hosts.length}`) : tr("Catalog is ready","Каталог готов")); }
  async function loadCatalog() { setConnection("", tr("Loading catalog…","Загрузка каталога…")); try { renderCatalog(await request(api.catalog)); } catch (error) { clear(dom.hosts).append(element("p", "sidebar-empty", tr("Catalog unavailable","Каталог недоступен"))); clear(dom.locations).append(element("p", "sidebar-empty", tr("Catalog unavailable","Каталог недоступен"))); clear(dom.results).append(element("div", "empty-results", tr(`Catalog unavailable: ${errorMessage(error)}`,`Каталог недоступен: ${errorMessage(error)}`))); setConnection("error", tr("Catalog unavailable","Каталог недоступен")); setSearchState("error", tr(`Catalog unavailable: ${errorMessage(error)}`,`Каталог недоступен: ${errorMessage(error)}`)); } }
  function normalizeEntries(payload, host) { const source = dataOf(payload); return (Array.isArray(source.entries) ? source.entries : []).map((entry, index) => ({ host: text(pick(entry, ["host_id", "host"], host)), name: text(pick(entry, ["name"], tr("Unnamed entry","Без названия"))), path: text(pick(entry, ["path"], "")), kind: text(pick(entry, ["kind"], "other")), previewId: text(pick(entry, ["preview_id"], "")), previewUnavailable: text(pick(entry, ["preview_unavailable"], "")), size: pick(entry, ["size"]), modified: pick(entry, ["modified_ms"]), created: pick(entry, ["created_ms"]), key: `${host}:${pick(entry, ["path"], index)}` })).filter((entry) => entry.path); }
  function browseEntryDetails(entry) {
    state.previewBody = null; state.previewEntry = null; state.previewPayload = null; state.previewPayloads = {}; state.previewMode = "source"; state.redactedPreview = null;
    const content = clear(dom.preview); content.className = "preview-content";
    content.append(element("span", `file-icon ${entry.kind === "directory" ? "folder" : "file"} large`), element("h2", "inspector-name", entry.name || entry.path.split(/[\\/]/).pop()), element("p", "inspector-kind", entry.kind === "directory" ? tr("Folder","Папка") : tr("File","Файл")));
    if (entry.kind !== "directory") {
      state.previewBody = element("div", "file-preview"); state.previewEntry = entry; state.previewPayload = null;
      content.append(state.previewBody);
      if (!entry.previewId) state.previewBody.append(element("small", "", entry.previewUnavailable === "handle_limit" ? tr("Preview limit reached for this folder. Open a smaller folder to preview this file.","Достигнут лимит просмотра для этой папки. Для просмотра файла откройте папку с меньшим числом файлов.") : tr("A bounded content preview is unavailable for this entry.","Предпросмотр недоступен.")));
    }
    const detailPanel=element("details","detail-panel"),detailSummary=element("summary","",tr("File details","Сведения о файле")),details = element("dl", "detail-grid");detailPanel.open=false;
    for (const [label,value] of [[tr("Size","Размер"),formatBytes(entry.size)],[tr("Kind","Тип"),enumLabel(entry.kind)],[tr("Created","Создан"),formatDate(entry.created,true)],[tr("Modified","Изменён"),formatDate(entry.modified,true)],[tr("Host","Узел"),entry.host],[tr("Path","Путь"),entry.path]]) details.append(element("dt","",label),element("dd","",value));
    detailPanel.append(detailSummary,details);
    content.append(detailPanel);
    if (entry.kind === "directory") { const open = element("button","quiet-button",tr("Open folder","Открыть папку")); open.addEventListener("click",()=>browseDirectory(entry)); content.append(open); }
    if (dom.fileEditor.open && state.previewBody) { dom.fileEditorMain.replaceChildren(state.previewBody); updateFileEditor(entry); }
  }
  function updateFileEditor(entry) {
    dom.fileEditorTitle.textContent=entry.name||entry.path.split(/[\\/]/).pop()||tr("File view","Просмотр файла");
    const sidebar=clear(dom.fileEditorSidebar);
    sidebar.append(element("span","file-editor-kicker",tr("FILE","ФАЙЛ")),element("strong","file-editor-name",entry.name||entry.path.split(/[\\/]/).pop()),element("p","file-editor-path",entry.path),element("p","file-editor-host",`${entry.sourceHost||entry.host||tr("Host","Узел")} · ${formatBytes(entry.size)}`));
    if(state.matches.length>1){
      const navigation=element("section","file-editor-navigation"),controls=element("div","file-editor-match-controls"),previous=element("button","quiet-button",tr("‹ Previous","‹ Предыдущий")),next=element("button","quiet-button",tr("Next ›","Следующий ›")),match=state.matches[state.matchIndex];
      previous.type=next.type="button";previous.disabled=state.matchIndex<=0;next.disabled=state.matchIndex>=state.matches.length-1;
      previous.addEventListener("click",()=>selectMatch(state.matchIndex-1));next.addEventListener("click",()=>selectMatch(state.matchIndex+1));
      controls.append(previous,next);navigation.append(element("span","file-editor-kicker",tr("MATCHES","СОВПАДЕНИЯ")),element("p","file-editor-match-position",tr(`Match ${state.matchIndex+1} of ${state.matches.length} · line ${match?.line||entry.matchLine||1}`,`Совпадение ${state.matchIndex+1} из ${state.matches.length} · строка ${match?.line||entry.matchLine||1}`)),controls);sidebar.append(navigation);
    }
    const metadata=element("details","file-editor-metadata"),summary=element("summary","",tr("Metadata","Метаданные")),details=element("dl","detail-grid");
    for(const [label,value] of [[tr("Size","Размер"),formatBytes(entry.size)],[tr("Kind","Тип"),enumLabel(entry.kind)],[tr("Created","Создан"),formatDate(entry.created,true)],[tr("Modified","Изменён"),formatDate(entry.modified,true)],[tr("Host","Узел"),entry.sourceHost||entry.host],[tr("Path","Путь"),entry.path]])details.append(element("dt","",label),element("dd","",value));
    metadata.append(summary,details);sidebar.append(metadata);
  }
  function openFileEditor() {
    if(!state.previewBody||!state.previewEntry)return;
    updateFileEditor(state.previewEntry);
    dom.fileEditorMain.replaceChildren(state.previewBody);
    if(!dom.fileEditor.open)dom.fileEditor.showModal();
    renderFilePreview();
  }
  function closeFileEditor() { if(dom.fileEditor.open)dom.fileEditor.close(); }
  function returnFilePreview() {
    if(dom.fileEditor.open)return;
    const body=state.previewBody;
    if(body?.parentElement===dom.fileEditorMain){
      state.previewRequest=null;
      const {unavailable, ...preview}=previewAfterClose(state,Boolean(body.querySelector(".preview-loading")));
      Object.assign(state,preview);
      state.redactedPreview=null;
      state.reveal=false;
      // Preserve an existing safe diagnostic when there is no payload to render.
      dom.preview.insertBefore(body,dom.preview.querySelector(".detail-panel"));
      if (unavailable) clear(body).append(element("p","preview-error",tr("Preview unavailable.","Предпросмотр недоступен.")));
      else renderFilePreview();
    }
    clear(dom.fileEditorMain);
  }
  function renderBrowseEntries(entries) {
    clear(dom.results); dom.count.textContent = tr(`${entries.length} ${entries.length === 1 ? "item" : "items"}`,`Объектов: ${entries.length}`);
    if (!entries.length) { dom.results.append(element("div","empty-results",tr("This folder is empty or its entries are excluded.","Папка пуста или её содержимое исключено из просмотра."))); return; }
    sortedEntries(entries).forEach((entry) => {
      const button = fileRow(entry); button.className += " browse-entry";
      button.addEventListener("click",()=>selectBrowseEntry(entry,button));
      button.addEventListener("dblclick",()=>{if(entry.kind === "directory") browseDirectory(entry);});
      button.addEventListener("keydown",event=>{if(event.key === "Enter" && entry.kind === "directory") {event.preventDefault(); browseDirectory(entry);}});
      dom.results.append(button);
    });
  }
  function renderSearchProgress() { const progress=element("div","search-progress"); progress.setAttribute("role","status"); progress.append(element("span","search-progress-spinner"),element("span","",tr("Searching…","Идёт поиск…"))); clear(dom.results).append(progress); }
  async function browseDirectory(target, remember = true) {
    if (!target?.host || !target?.path) return;
    const version = ++state.viewVersion; hideSourceResults(); state.mode = "browse"; state.browseTarget = target; state.selectedHost = target.host; state.selected = null; showFiles();
    state.selectedRoot = (state.catalog?.roots || []).filter(root=>root.host === target.host && pathContains(root.path,target.path)).sort((a,b)=>b.path.length-a.path.length)[0] || target;
    if(remember && (state.history[state.historyIndex]?.path !== target.path || state.history[state.historyIndex]?.host !== target.host)) { state.history = state.history.slice(0,state.historyIndex+1); state.history.push({host:target.host,path:target.path}); state.historyIndex = state.history.length-1; }
    renderPath(); renderHosts(); renderLocations(); renderHostDetail(); resetPreview();
    state.hostRootView = false; renderHostFailures([]); clear(dom.results).append(element("div","empty-results",tr("Loading folder…","Загрузка папки…"))); setSearchState("running",tr("Loading folder…","Загрузка папки…")); dom.count.textContent = tr("Loading…","Загрузка…");
    try { const payload = await request(api.browse,{method:"POST",body:JSON.stringify({host:target.host,path:target.path})}); if(version !== state.viewVersion) return; state.results = normalizeEntries(payload,target.host); renderBrowseEntries(state.results); setSearchState("complete",tr("Ready","Готово")); }
    catch(error) { if(version !== state.viewVersion) return; clear(dom.results).append(element("div","empty-results",tr(`Browse unavailable: ${errorMessage(error)}`,`Просмотр недоступен: ${errorMessage(error)}`))); dom.count.textContent = tr("Unavailable","Недоступно"); setSearchState("error",errorMessage(error)); }
  }
  function selectBrowseEntry(entry, button) { resetMatchNavigation(); state.selected = entry; document.querySelectorAll(".result.selected").forEach(item=>item.classList.remove("selected")); button.classList.add("selected"); browseEntryDetails(entry); if(entry.kind !== "directory" && entry.previewId) loadFilePreview(entry); }
  function normalizeResults(payload) { const source = dataOf(payload); const raw = pick(source, ["results", "matches", "hits"], []); return (Array.isArray(raw) ? raw : []).map((item, index) => ({ previewId: text(pick(item, ["preview_id"], "")), host: text(pick(item, ["host_id", "host"], "local")), sourceHost: text(pick(item, ["source_host"], "")), path: text(pick(item, ["path", "file"], "")), kind: "file", archive: item.archive === true, archiveAge: pick(item, ["archive_age_ms"]), size: pick(item,["size"]), modified: pick(item,["modified_ms"]), created: pick(item,["created_ms"]), line: Number(pick(item, ["line_number", "line", "start_line"], 1)) || 1, snippet: text(pick(item, ["snippet", "text", "line_text", "match"], "")), key: `${pick(item, ["preview_id", "id"], "")}:${index}` })).filter((item) => item.path || item.previewId); }
  function statusDetails(payload) { const source = dataOf(payload); const hostStatus = pick(source, ["host_status", "hosts"], []); const failures = (Array.isArray(hostStatus) ? hostStatus : []).filter((item) => item && item.ok === false).map((item) => ({ host: text(pick(item, ["host_id", "host", "id"], tr("unknown host","неизвестный узел"))), error: text(pick(item, ["error", "message"], tr("No error detail was returned.","Подробности ошибки не получены."))) })); const notes = (Array.isArray(hostStatus) ? hostStatus : []).filter((item) => item && item.note).map((item) => ({ host: text(pick(item, ["host_id", "host", "id"], tr("unknown host","неизвестный узел"))), note: text(item.note) })); return { notes, partial: Boolean(pick(source, ["partial"], false)), truncated: Boolean(pick(source, ["truncated"], false)), failures }; }
  function partialMessage(details) {
    const hosts=details.failures.map(failure=>failure.host);
    const names=hosts.slice(0,3).join(", ")+(hosts.length>3 ? tr(` and ${hosts.length-3} more`,` и ещё ${hosts.length-3}`) : "");
    const heading=tr("Search incomplete: some results are missing","Поиск неполный: показано не всё");
    const help=details.truncated
      ? tr("Results reached the limit. Narrow the query.","Список обрезан по лимиту, уточните запрос.")
      : tr("Narrow the query or try again.","Уточните запрос или повторите.");
    return `${heading}${names ? ` (${names})` : ""}. ${help}`;
  }
  function renderHostFailures(failures, notes=[]) {
    const wasOpen=dom.failures.open===true;
    clear(dom.failures);
    if(!failures.length&&!notes.length){dom.failures.hidden=true;dom.failures.open=false;return;}
    dom.failures.append(element("summary","host-failures-summary",failures.length ? tr(`Mesh errors · ${failures.length}`,`Ошибки сети · ${failures.length}`) : tr("What is not searched","Что не просматривается")));
    const list=element("div","host-failures-list");
    failures.forEach(failure=>{const item=element("div","host-failure");item.append(element("strong","",tr(`Host ${failure.host} reported an error`,`Узел ${failure.host} сообщил об ошибке`)),element("code","",failure.error));list.append(item);});
    notes.forEach(note=>{const item=element("div","host-failure");item.append(element("strong","",note.host),element("code","",note.note));list.append(item);});
    dom.failures.append(list);dom.failures.open=wasOpen;dom.failures.hidden=false;
  }
  function renderResults(results,partial=false) { clear(dom.results); if(!results.length){dom.results.append(element("div","empty-results",partial?tr("No matches yet. The search is incomplete; the file may be in an unsearched location.","Пока ничего не найдено, но поиск неполный: файл может быть в непросмотренной части."):tr("No matching files.","Файлов не найдено.")));return;}sortedEntries(results).forEach(result=>{const button=fileRow(result);button.title=`${result.sourceHost || result.host} · ${result.path}:${result.line}\n${result.snippet}`;button.addEventListener("click",()=>selectResult(result,button));dom.results.append(button);}); }
  function renderSearch(payload) { const source = dataOf(payload); state.mode = "search"; state.hostRootView = false; state.results = normalizeResults(payload); const details = statusDetails(payload),running=pick(source,["state","status"],"") === "running"; if(running && !state.results.length) { renderSearchProgress(); dom.count.textContent = tr("Searching…","Идёт поиск…"); } else { renderResults(state.results,details.partial&&!running); dom.count.textContent = formatCount(state.results.length); } renderHostFailures(details.failures,details.notes);
    if(running) {
      const pending=Array.isArray(source.pending_hosts) ? source.pending_hosts.length : null;
      const label=pending==null ? tr("Searching…","Идёт поиск…") : tr(`Searching · pending hosts: ${pending}`,`Идёт поиск · ожидает узлов: ${pending}`);
      const failed=details.failures.length;
      setSearchState("running",label+(failed ? tr(` · errors: ${failed}`,` · с ошибкой: ${failed}`) : ""));
      return;
    }
    if(details.partial)setSearchState("partial",partialMessage(details));else if(details.truncated)setSearchState("truncated",tr("Results are truncated to the allowed limit. Narrow the query or scope.","Достигнут лимит результатов. Уточните запрос или область поиска."));else setSearchState("complete",state.results.length ? tr("Search complete.","Поиск завершён.") : tr("Search complete with no matches.","Поиск завершён, совпадений нет."));
  }
  async function streamSearch(payload,version) {
    let current=payload;if(version===state.viewVersion)renderSearch(current);
    if(pick(dataOf(current),["state"],"")!=="running")return current;
    const jobId=dataOf(current).job_id;if(!jobId)throw new Error(tr("The local API did not return a search job ID.","Локальный API не вернул идентификатор поиска."));
    const response=await fetch(api.searchEvents,{method:"POST",headers:{Accept:"text/event-stream","Content-Type":"application/json"},body:JSON.stringify({job_id:jobId,...(state.reveal?{reveal:true}:{})})});
    if(!response.ok||!response.body)throw new Error(tr("Search event stream is unavailable.","Поток событий поиска недоступен."));
    const reader=response.body.getReader(),decoder=new TextDecoder();let buffer="";
    try { for(;;) { const part=await reader.read();if(part.done)break;buffer+=decoder.decode(part.value,{stream:true});if(buffer.length>8*1024*1024)throw new Error(tr("Search event is too large.","Событие поиска слишком велико."));let end;
      while((end=buffer.indexOf("\n\n"))>=0){const event=buffer.slice(0,end);buffer=buffer.slice(end+2);const data=event.split("\n").filter(line=>line.startsWith("data:")).map(line=>line.slice(5).trimStart()).join("\n");if(!data)continue;current=JSON.parse(data);if(version===state.viewVersion)renderSearch(current);else return current;if(pick(dataOf(current),["state"],"")!=="running")return current;}
    } } finally { await reader.cancel(); }
    throw new Error(tr("Search event stream ended before completion.","Поток событий прервался до завершения поиска."));
  }
  function currentSearchPlan() {
    if (!state.sources || !sourceModel) return { files: true, remote: [] };
    const plan = sourceModel.searchPlan(state.sources, state.sourceSelection, state.sourceChips);
    return { files: plan.files, remote: plan.remote.map((id) => state.sources.find((source) => source.id === id)).filter(Boolean) };
  }
  function hideSourceResults() { clear(dom.sourceResults).hidden = true; }
  function readSavedSources() { try { const value = JSON.parse(localStorage.getItem("grepmesh.sources") || "null"); return Array.isArray(value) ? value.filter((item) => typeof item === "string") : null; } catch { return null; } }
  function saveSources() { try { localStorage.setItem("grepmesh.sources", JSON.stringify(state.sourceSelection)); } catch { /* the selection still applies to this page */ } }
  function setSources(payload) {
    const list = sourceModel ? sourceModel.sourceList(payload) : null;
    state.sources = list;
    state.sourceCatalog = payload?.capabilities && typeof payload.capabilities === "object" ? payload.capabilities : {};
    state.sourceSelection = list ? sourceModel.initialSelection(list, readSavedSources()) : [];
    state.sourceChips = list ? sourceModel.activeChips(list, state.sourceChips) : [];
    renderSources();
  }
  async function loadSources() { try { setSources(await request(api.sources)); } catch { setSources(null); } }
  function renderSources() {
    dom.sourcesSection.hidden = !state.sources;
    const list = clear(dom.sourcesList);
    if (!state.sources) { clear(dom.sourceChipList).hidden = true; return; }
    const matchIds = sourceModel.matching(state.sources, state.sourceChips).map((source) => source.id);
    state.sources.forEach((source) => list.append(sourceRow(source, matchIds.includes(source.id))));
    renderSourceChips();
  }
  function sourceRow(source, matches) {
    const row = element("label", `source-row${matches ? "" : " dimmed"}`);
    const {label,tooltip}=sourceModel.sourcePresentation(source,language);
    row.title = tooltip;
    const box = element("input"); box.type = "checkbox"; box.checked = state.sourceSelection.includes(source.id); box.disabled = source.configured !== true;
    box.addEventListener("change", () => { state.sourceSelection = sourceModel.toggle(state.sourceSelection, source.id); saveSources(); renderSources(); });
    const badgeList = element("span", "source-badges");
    sourceModel.badges(source, state.sourceCatalog, language).forEach((badge) => { const item = element("small", "source-badge", badge.name); item.title = badge.meaning; badgeList.append(item); });
    row.append(box, element("span", "source-name", label), badgeList);
    if (source.configured !== true) row.append(element("small", "source-note", tr("Not connected","не подключён")));
    return row;
  }
  function renderSourceChips() {
    const row = clear(dom.sourceChipList);
    const available = sourceModel.chips(state.sources, state.sourceCatalog, language);
    row.hidden = !available.length;
    available.forEach((chip) => {
      const button = element("button", "source-chip", chip.name); button.type = "button"; button.title = chip.meaning;
      button.setAttribute("aria-pressed", String(state.sourceChips.includes(chip.capability)));
      button.addEventListener("click", () => { state.sourceChips = sourceModel.toggle(state.sourceChips, chip.capability); renderSources(); });
      row.append(button);
    });
  }
  async function performSearch(event) {
    event.preventDefault();const query=dom.query.value.trim();if(!query){dom.query.focus();setSearchState("error",tr("Enter text or a pattern before searching.","Введите текст или шаблон для поиска."));return;}
    const plan=currentSearchPlan();if(!plan.files&&!plan.remote.length){setSearchState("error",tr("Choose where to search.","Выберите, где искать."));return;}
    const version=++state.viewVersion;showFiles();hideSourceResults();dom.fileTable.hidden=!plan.files;
    dom.button.disabled=true;dom.button.firstElementChild.textContent=tr("Searching","Идёт поиск");
    const work=[];if(plan.files)work.push(searchFiles(query,version));if(plan.remote.length)work.push(searchRemote(query,plan.remote,version,!plan.files));
    try{await Promise.all(work);}
    finally{dom.button.disabled=false;dom.button.firstElementChild.textContent=tr("Search","Поиск");loadTelemetry();}
  }
  async function searchFiles(query,version){
    setSearchState("running",tr("Searching…","Идёт поиск…"));dom.count.textContent=tr("Searching…","Идёт поиск…");state.results=[];state.selected=null;resetPreview();renderSearchProgress();renderHostFailures([]);
    try{const view={reveal:state.reveal,hosts:state.catalog?.hosts,selectedHost:state.selectedHost,browseTarget:state.browseTarget},body=sourceModel?sourceModel.fileRequest(query,view):{query};await streamSearch(await request(api.search,{method:"POST",body:JSON.stringify(body)}),version);}
    catch(error){if(version===state.viewVersion){dom.count.textContent=tr("Unavailable","Недоступно");setSearchState("error",tr(`Search failed: ${errorMessage(error)}`,`Ошибка поиска: ${errorMessage(error)}`));clear(dom.results).append(element("div","empty-results",tr("Search unavailable.","Поиск недоступен.")));}}
}
  function fetchRemote(query,id){return request(api.federated,{method:"POST",body:JSON.stringify(sourceModel.remoteRequest(query,id,{reveal:state.reveal,chips:state.sourceChips}))});}
  async function searchRemote(query,chosen,version,ownsFooter){
    const container=clear(dom.sourceResults);container.hidden=false;
    const groups=chosen.map(source=>{const {label}=sourceModel.sourcePresentation(source,language),group=element("section","source-group"),heading=element("h3","source-group-heading",`${label} · ${tr("searching…","идёт поиск…")}`),body=element("div","source-group-body");group.append(heading,body);container.append(group);return{source,label,heading,body};});
    if(ownsFooter){dom.count.textContent=tr("Searching…","Идёт поиск…");setSearchState("running",tr("Searching…","Идёт поиск…"));}
    const outcomes=await Promise.all(groups.map(async group=>{
      const outcome=await fetchRemote(query,group.source.id).then(payload=>sourceModel.sourceOutcome(payload,group.source.id),error=>sourceModel.failedOutcome(errorMessage(error)));
      if(version===state.viewVersion)renderRemoteGroup(group,outcome);
      return outcome;
    }));
    if(ownsFooter&&version===state.viewVersion){const footer=sourceModel.remoteFooter(outcomes,language);dom.count.textContent=sourceModel.hitsText(footer.count,language);setSearchState(footer.kind,footer.text);}
  }
  function renderRemoteGroup(group,outcome){
    group.heading.textContent=`${group.label} · ${sourceModel.statusText(outcome.status,language)}`;
    clear(group.body);
    if(outcome.summary)group.body.append(element("p","source-summary",outcome.summary));
    outcome.hits.forEach(hit=>group.body.append(remoteHit(hit)));
    if(!outcome.hits.length&&outcome.status.state==="ok")group.body.append(element("small","",tr("No results found.","Ничего не найдено.")));
  }
  function remoteHit(hit){
    const row=element("article","source-hit"),title=element("div","source-hit-title"),url=sourceModel.httpUrl(hit.locator),label=text(hit.title)||tr("Untitled","Без названия");
    if(url){const link=element("a","",label);link.href=url;link.target="_blank";link.rel="noopener noreferrer";title.append(link);}
    else{const copy=element("button","quiet-button source-copy",tr("Copy link","Скопировать ссылку"));copy.type="button";copy.addEventListener("click",()=>copyText(JSON.stringify(hit.locator??{})));title.append(element("span","",label),copy);}
    row.append(title);
    const when=sourceModel.timestampText(hit.timestamp);if(when)row.append(element("small","source-hit-date",when));
    row.append(element("p","source-hit-snippet",text(hit.snippet)));
    return row;
  }
  function copyText(value){try{navigator.clipboard.writeText(value).catch(()=>{});}catch{}}
  function previewText(payload) { const source = dataOf(payload); if (typeof source.text === "string") return source.text; if (typeof source.content === "string") return source.content; if (Array.isArray(source.chunks)) return source.chunks.map((chunk) => typeof chunk === "string" ? chunk : pick(chunk, ["text", "content"], "")).join("\n"); if (Array.isArray(source.lines)) return source.lines.map(line => typeof line === "string" ? line : pick(line, ["text", "content"], "")).join("\n"); return tr("No preview text was returned.","Текст для предпросмотра не получен."); }
  function previewType(path) { const name=text(path).split(/[\\/]/).pop().toLowerCase(); if(name.endsWith(".md")||name.endsWith(".markdown"))return "markdown"; if(name.endsWith(".json"))return "json"; if(name.endsWith(".html")||name.endsWith(".htm"))return "html"; if(/\.(png|jpe?g|webp|tiff?|bmp|gif|avif|pdf)$/.test(name))return "ocr"; return "text"; }
  function sourcePreviewView(entry) { return (entry.matchLine||entry.line)&&previewType(entry.path)!=="ocr"?"window":"match"; }
  function renderSandboxedDocument(frame, markup, title) {
    const style = "body{margin:0;padding:20px;color:#222;background:#fff;font:14px/1.6 system-ui,-apple-system,sans-serif;overflow-wrap:anywhere}pre,code{font-family:ui-monospace,monospace}pre{overflow:auto;padding:12px;background:#f3f4f6;border-radius:6px}table{border-collapse:collapse}th,td{border:1px solid #bbb;padding:5px 8px}img,svg,video{max-width:100%;height:auto}a{color:#175ea8}blockquote{border-left:3px solid #aaa;padding-left:12px;color:#555}h1,h2,h3{line-height:1.25}hr{border:0;border-top:1px solid #ddd}";
    const policy = "default-src 'none'; img-src data:; style-src 'unsafe-inline'; font-src 'none'; connect-src 'none'; object-src 'none'; frame-src 'none'; form-action 'none'; base-uri 'none'; navigate-to 'none'";
    frame.title = title; frame.setAttribute("sandbox", ""); frame.setAttribute("referrerpolicy", "no-referrer");
    frame.srcdoc = `<!doctype html><html><head><meta charset="utf-8"><meta http-equiv="Content-Security-Policy" content="${policy}"><meta name="viewport" content="width=device-width,initial-scale=1"><style>${style}</style></head><body>${markup}</body></html>`;
  }
  function jsonKind(value) { if(value===null)return "null"; if(Array.isArray(value))return "array"; return typeof value; }
  function renderJsonTree(value, key, depth, budget) {
    if (--budget.remaining < 0) return element("div", "json-value json-limit", tr("Further values omitted from this preview.","Остальные значения не показаны."));
    const type=jsonKind(value);
    if(type!=="object"&&type!=="array") { const row=element("div","json-value"), name=element("span","json-key",key==null?tr("(value)","(значение)"):key), primitive=element("code",`json-primitive ${type}`,JSON.stringify(value)); row.append(name,primitive); return row; }
    const entries=type==="array"?value.map((item,index)=>[String(index),item]):Object.entries(value);
    const details=element("details","json-node"), summary=element("summary","",`${key==null?(type==="array"?tr("Array","Массив"):tr("Object","Объект")):key} · ${tr(`${entries.length} ${type==="array"?"items":"keys"}`,`${type==="array"?"Элементов":"Ключей"}: ${entries.length}`)}`);
    details.open=depth===0; details.append(summary);
    if(depth>=16) { details.append(element("div","json-value json-limit",tr("Nested values collapsed at the preview depth limit.","Вложенные значения скрыты из-за ограничения глубины."))); return details; }
    for(const [childKey,childValue] of entries) details.append(renderJsonTree(childValue,childKey,depth+1,budget));
    return details;
  }
  function renderJsonPreview(body, source) {
    let parsed;
    try { parsed=JSON.parse(source); } catch { body.append(element("p","preview-note",tr("This bounded preview is not complete valid JSON. Showing the available source text.","В предпросмотр не вошёл полный корректный JSON. Показан доступный исходный текст."))); return false; }
    const actions=element("div","json-tree-actions"), expand=element("button","",tr("Expand all","Развернуть всё")), collapse=element("button","",tr("Collapse all","Свернуть всё")); expand.type=collapse.type="button";
    const tree=element("div","json-tree"); tree.setAttribute("role","region"); tree.setAttribute("aria-label",tr("Formatted JSON preview","Форматированный JSON"));
    tree.append(renderJsonTree(parsed,null,0,{remaining:3000}));
    expand.addEventListener("click",()=>tree.querySelectorAll("details").forEach(node=>{node.open=true;})); collapse.addEventListener("click",()=>tree.querySelectorAll("details").forEach(node=>{node.open=false;}));
    actions.append(expand,collapse); body.append(actions,tree); return true;
  }
  function renderSourcePreview(body, payload, matchLine) {
    const data=dataOf(payload),source=previewText(payload), startLine=Math.max(1,Number(pick(data,["start_line","line"],matchLine||1))||matchLine||1), lines=source.split(/\r?\n/), exactLines=Array.isArray(data.lines)?data.lines:[], code=element("div","preview-code");
    const isOcr=previewType(state.previewEntry?.path)==="ocr";
    code.setAttribute("role","region"); code.setAttribute("aria-label",matchLine?(isOcr?tr(`Extracted text near match on line ${matchLine}`,`Распознанный текст рядом с совпадением в строке ${matchLine}`):tr(`File source near match on line ${matchLine}`,`Исходный текст рядом с совпадением в строке ${matchLine}`)):tr("File source preview","Исходный текст файла")); code.tabIndex=0;
    let matchRow=null;
    lines.forEach((line,offset)=>{const lineNumber=Number(pick(exactLines[offset], ["line_number"]))||startLine+offset,isMatch=lineNumber===matchLine,row=element("div",`preview-line${isMatch?" preview-match":""}`);row.dataset.line=String(lineNumber);row.append(element("span","line-number",lineNumber),element("span","line-text",line||" "));code.append(row);if(isMatch)matchRow=row;});
    body.append(code);
    code.scrollTop=matchRow&&Number.isFinite(matchRow.offsetTop)&&Number.isFinite(code.clientHeight)?Math.max(0,matchRow.offsetTop-Math.floor(code.clientHeight/2)):0;
  }
  async function toggleSecrets() {
    const entry = state.selected;
    if (!entry || !state.previewEntry) return;
    const {reveal, previewPayload, previewPayloads, previewMode}=state;
    // Keep the safe view separate from the cache populated by reveal requests.
    if (!reveal && previewPayload) state.redactedPreview={previewPayload, previewPayloads, previewMode};
    state.reveal = !reveal;
    state.previewPayload = null;
    state.previewPayloads = {};
    await loadFilePreview(entry);
  }
  function renderFilePreview() {
    const body=state.previewBody, entry=state.previewEntry, view=state.previewMode==="rendered"?"document":sourcePreviewView(entry), payload=state.previewPayloads[view]||state.previewPayload;
    if(!body||!entry||!payload)return;
    state.previewPayload=payload;
    clear(body); const type=previewType(entry.path), source=previewText(payload), data=dataOf(payload), startLine=Math.max(1,Number(pick(data,["start_line","line"],view==="document"?1:entry.matchLine||1))||1), truncated=Boolean(data.truncated), supported=type==="markdown"||type==="html"||type==="json", canRender=type==="markdown"||type==="html"||(type==="json"&&!truncated);
    if(truncated)body.append(element("p","preview-note",tr("Bounded preview only: the rest of this file was not loaded.","Предпросмотр ограничен: остальная часть файла не загружена.")));
    if(data.window_fallback)body.append(element("p","preview-note",tr("The preview hit a safe read limit. Showing the bounded search context instead.","Достигнут лимит чтения. Показан фрагмент из результатов поиска.")));
    if(data.document_fallback)body.append(element("p","preview-note",tr("The full document hit a safe read limit. Showing the bounded search context instead.","Документ превысил лимит чтения. Показан фрагмент из результатов поиска.")));
    if(type==="json"&&truncated)body.append(element("p","preview-note",tr("JSON formatting needs the complete file. Showing the bounded source instead.","Для форматирования JSON нужен весь файл. Показан доступный исходный текст.")));
    if(type==="markdown"&&!markdownRenderer)body.append(element("p","preview-note",tr("Markdown renderer is unavailable. Showing the source instead.","Отображение Markdown недоступно. Показан исходный текст.")));
    if(state.previewMode==="rendered"&&(type==="html"||type==="markdown"))body.append(element("p","preview-note",tr("Scripts and external resources are blocked in this preview.","Скрипты и внешние ресурсы в предпросмотре заблокированы.")));
    body.append(element("p","detail-label",entry.matchLine?(view==="document"?tr(`Document preview · match at line ${entry.matchLine}`,`Предпросмотр документа · совпадение в строке ${entry.matchLine}`):tr(`Source · match at line ${entry.matchLine}`,`Исходный текст · совпадение в строке ${entry.matchLine}`)):tr(`Content · starts at line ${startLine}`,`Содержимое · со строки ${startLine}`)));
    if(entry.matchLine&&view==="document")body.append(element("p","preview-note",tr("Rendered view starts at the beginning. Source opens at the selected match.","Документ показан с начала, исходный текст — с выбранного совпадения.")));
    const useTabs=supported&&(type!=="markdown"||Boolean(markdownRenderer));
    {
      const editorIsOpen=dom.fileEditor.open,toolbar=element("div","preview-toolbar"),editor=element("button","preview-editor-open",editorIsOpen?tr("Close editor","Закрыть просмотр"):tr("↗ Open in editor","↗ Открыть просмотр"));editor.type="button";editor.setAttribute("aria-label",editorIsOpen?tr("Close file editor view","Закрыть просмотр файла"):tr("Open file in editor view","Открыть просмотр файла"));editor.addEventListener("click",editorIsOpen?closeFileEditor:openFileEditor);toolbar.append(editor);
      if(state.redaction.console==="reveal_on_request"){const secrets=element("button","preview-editor-open",state.reveal?tr("Hide secrets","Скрыть секреты"):tr("Show secrets","Показать секреты"));secrets.type="button";secrets.setAttribute("aria-pressed",String(state.reveal));secrets.addEventListener("click",()=>{toggleSecrets();});toolbar.append(secrets);}
      const tabs=element("div","preview-tabs");tabs.setAttribute("role","tablist");tabs.setAttribute("aria-label",tr("File preview mode","Режим предпросмотра"));
      if(useTabs){
      for(const [mode,label] of [["rendered",tr("Rendered","Документ")],["source",tr("Source","Исходный текст")]]){const tab=element("button","",label);tab.type="button";tab.setAttribute("aria-pressed",String(state.previewMode===mode));tab.disabled=mode==="rendered"&&!canRender;tab.addEventListener("click",()=>{if(!tab.disabled)loadPreviewMode(mode);});tabs.append(tab);}
      toolbar.append(tabs);
      }
      body.append(toolbar);
    }
    if(state.previewMode==="rendered"&&useTabs){
      if(type==="markdown"){const frame=element("iframe","preview-frame");renderSandboxedDocument(frame,markdownRenderer.render(source),tr("Rendered Markdown preview","Предпросмотр Markdown"));body.append(frame);}
      else if(type==="html"){const frame=element("iframe","preview-frame");renderSandboxedDocument(frame,source,tr("Isolated HTML preview","Изолированный предпросмотр HTML"));body.append(frame);}
      else if(!renderJsonPreview(body,source))renderSourcePreview(body,payload,state.previewEntry.matchLine);
      return;
    }
    renderSourcePreview(body,payload,state.previewEntry.matchLine);
  }
  async function waitForPreview(entry, view, isCurrent) {
    let taskId;
    for(let attempt=0;attempt<8;attempt++) {
      if(!isCurrent())return null;
      const payload=await request(api.preview,{method:"POST",body:JSON.stringify({preview_id:entry.previewId,view,reveal:state.reveal,...(taskId?{continuation_task_id:taskId}:{})})});
      if(dataOf(payload).state!=="running")return payload;
      const next=dataOf(payload).task_id;
      if(typeof next!=="string"||!next||(taskId&&taskId!==next))throw new Error(tr("Preview task identity changed; read was not resubmitted.","Идентификатор задания изменился; чтение не было запрошено повторно."));
      taskId=next;
      await new Promise(resolve=>setTimeout(resolve,250));
    }
    throw new Error(tr("Preview is still pending after four minutes; read was not resubmitted.","Предпросмотр не готов через четыре минуты; чтение не было запрошено повторно."));
  }
  function beginPreviewRequest(body) {
    const token=state.previewRequest={};
    return ()=>state.previewRequest===token&&state.previewBody===body;
  }
  async function loadPreviewMode(mode) {
    const body=state.previewBody,entry=state.previewEntry;if(!body||!entry)return;
    const view=mode==="rendered"?"document":sourcePreviewView(entry),needsDocument=Boolean(entry.matchLine)&&view==="document";
    if(state.previewPayloads[view]){state.previewMode=mode;renderFilePreview();return;}
    if(!needsDocument){state.previewPayloads[view]=state.previewPayloads[view==="document"?"match":"document"]||state.previewPayload;state.previewMode=mode;renderFilePreview();return;}
    const isCurrent=beginPreviewRequest(body);
    clear(body).append(element("div","preview-loading",tr("Loading document preview…","Загрузка предпросмотра документа…")));
    try{const payload=await waitForPreview(entry,view,isCurrent);if(!isCurrent())return;state.previewPayloads[view]=payload;if(dataOf(payload).document_fallback){state.previewPayloads[sourcePreviewView(entry)]=payload;state.previewMode="source";}else state.previewMode=mode;renderFilePreview();}
    catch(error){if(!isCurrent())return;clear(body).append(element("p","preview-error",tr(`Document preview unavailable: ${errorMessage(error)}`,`Предпросмотр документа недоступен: ${errorMessage(error)}`)));}
  }
  async function loadFilePreview(entry) {
    const body=state.previewBody; if(!body||!entry.previewId)return;
    if(previewType(entry.path)==="ocr"&&!entry.line){clear(body).append(element("p","preview-note",tr("This is a binary file. Text preview is available when search has indexed OCR text for a matching line.","Это двоичный файл. Предпросмотр текста доступен, если совпадение найдено в индексе распознанного текста.")));return;}
    const isCurrent=beginPreviewRequest(body);
    clear(body).append(element("div","preview-loading",tr("Loading bounded file preview…","Загрузка фрагмента файла…")));
    try { const type=previewType(entry.path),view=entry.line?sourcePreviewView(entry):"document",payload=await waitForPreview(entry,view,isCurrent); if(!isCurrent())return; state.previewEntry={...entry,matchLine:entry.line};state.previewPayload=payload;state.previewPayloads[view]=payload;state.previewMode=entry.line||type==="text"||type==="ocr"||Boolean(dataOf(payload).truncated&&type==="json")?"source":"rendered";renderFilePreview(); }
    catch(error){if(!isCurrent())return;clear(body).append(element("p","preview-error",tr(`Preview unavailable: ${errorMessage(error)}`,`Предпросмотр недоступен: ${errorMessage(error)}`)));}
  }
  function renderMatchNavigation() {
    const count = state.matches.length, match = state.matches[state.matchIndex];
    dom.matchNavigation.hidden = !match;
    dom.previousMatch.disabled = !match || state.matchIndex <= 0;
    dom.nextMatch.disabled = !match || state.matchIndex >= count - 1;
    dom.matchPosition.textContent = match ? tr(`Match ${state.matchIndex + 1} of ${count} · line ${match.line}`,`Совпадение ${state.matchIndex + 1} из ${count} · строка ${match.line}`) : "";
  }
  function selectMatch(index) {
    const match = state.matches[index];
    if (!match) return;
    state.matchIndex = index; state.selected = match;
    for (const row of dom.results.children) {
      if (!row.dataset?.key) continue;
      if (row.dataset.key === match.key) row.classList.add("selected");
      else row.classList.remove("selected");
    }
    renderMatchNavigation(); loadMatchPreview(match);
  }
  async function loadMatchPreview(result) {
    browseEntryDetails(result);
    if (!result.previewId) { state.previewBody.append(element("p", "preview-error", tr("Preview is unavailable because this result has no server-issued preview ID.","Предпросмотр недоступен: сервер не вернул его идентификатор."))); openFileEditor(); return; }
    const preview=loadFilePreview(result);
    openFileEditor();
    await preview;
  }
  function selectResult(result) {
    state.matches = state.results.filter(item => item.host === result.host && item.sourceHost === result.sourceHost && item.path === result.path).sort((a, b) => a.line - b.line);
    const index = state.matches.findIndex(item => item.key === result.key);
    selectMatch(index < 0 ? 0 : index);
  }
  dom.previousMatch.addEventListener("click", () => selectMatch(state.matchIndex - 1));
  dom.nextMatch.addEventListener("click", () => selectMatch(state.matchIndex + 1));
  function renderBackup(payload) { const source = dataOf(payload); const rawState = text(pick(source, ["state", "status"], "unconfigured")).toLowerCase(); const valid = ["available", "stale", "unavailable", "unconfigured"].includes(rawState) ? rawState : "unconfigured"; const descriptions = { available: tr("A backup catalog is available.","Каталог резервных копий доступен."), stale: tr("A backup catalog is available, but its metadata is stale.","Каталог резервных копий доступен, но его метаданные устарели."), unavailable: tr("The backup catalog is currently unavailable.","Каталог резервных копий сейчас недоступен."), unconfigured: tr("No backup catalog is configured for this Console.","Для этой консоли не настроен каталог резервных копий.") }; dom.backupBadge.className = `backup-state ${valid}`; dom.backupBadge.textContent = enumLabel(valid); const body = clear(dom.backup); body.append(element("p", "", pick(source, ["message", "detail"], descriptions[valid]))); const count = pick(source, ["snapshot_count", "count", "entries"]); const updated = pick(source, ["updated_at", "generated_at", "checked_at"]); if (count !== undefined || updated) { const meta = element("div", "backup-meta"); if (count !== undefined) meta.append(element("span", "", tr(`${count} catalog entries`,`Записей в каталоге: ${count}`))); if (updated) meta.append(element("span", "", tr(`Updated ${updated}`,`Обновлено: ${updated}`))); body.append(meta); } body.append(element("small", "", tr("Backup status is separate from live search. No restore or backup-content search is performed here.","Состояние резервных копий не связано с поиском. Здесь нельзя восстановить копии или искать по их содержимому."))); }
  async function loadBackup() { try { renderBackup(await request(api.backup)); } catch (error) { renderBackup({ state: "unavailable", message: tr(`Backup catalog check failed: ${errorMessage(error)}`,`Не удалось проверить каталог резервных копий: ${errorMessage(error)}`) }); } }
  function basename(path) { return text(path).split(/[\\/]/).filter(Boolean).pop() || path; }
  function formatBytes(value) { if(value == null || !Number.isFinite(Number(value))) return "—"; const n=Number(value); if(n<1024)return `${n} B`; const unit=Math.min(4,Math.floor(Math.log(n)/Math.log(1024))); return `${(n/1024**unit).toLocaleString(language,{maximumFractionDigits:1})} ${["B","KB","MB","GB","TB"][unit]}`; }
  function formatDuration(ms) { return ms == null ? "—" : Number(ms)<1000 ? `${Number(ms).toFixed(0)} ms` : `${(Number(ms)/1000).toFixed(2)} s`; }
  function formatDate(ms,full=false) { if(ms == null || !Number.isFinite(Number(ms)))return "—"; const date=new Date(Number(ms)); return Number.isNaN(date.getTime()) ? "—" : full ? date.toLocaleString(language) : date.toLocaleDateString(language); }
  function pathContains(root,path) { const normalize=value=>value.replace(/\\/g,"/").replace(/\/$/,""); const a=normalize(root),b=normalize(path); return b===a || b.startsWith(`${a}/`); }
  function sortedEntries(entries) { return [...entries].sort((a,b)=> { const sourceOrder=Number(a.archive === true)-Number(b.archive === true); if(sourceOrder)return sourceOrder; const av=state.sort === "name" ? (a.name || basename(a.path)) : a[state.sort],bv=state.sort === "name" ? (b.name || basename(b.path)) : b[state.sort]; if(av == null && bv == null)return text(a.path).localeCompare(text(b.path)); if(av == null)return 1;if(bv == null)return -1; const delta=state.sort === "name" ? text(av).localeCompare(text(bv),undefined,{numeric:true,sensitivity:"base"}) : Number(av)-Number(bv); return delta*state.direction || text(a.path).localeCompare(text(b.path)); }); }
  function archiveLabel(age) {
    if (!Number.isFinite(age) || age < 0) return tr("Archive · age unknown","Архив · возраст неизвестен");
    const seconds = Math.floor(age/1000);
    return tr(`Archive · ${seconds}s old`,`Архив · ${seconds} с назад`);
  }
  function fileRow(entry) {
    const row=element("button",`result file-row ${state.selected?.key === entry.key ? "selected" : ""}`); row.type="button"; row.dataset.key=entry.key;row.title=entry.path;
    const name=element("span","file-name");name.append(element("span",`file-icon ${entry.kind === "directory" ? "folder" : "file"}`),element("span","",entry.name || basename(entry.path)));
    row.append(name,element("span","file-size",formatBytes(entry.size)),element("span","file-date",formatDate(entry.modified)),element("span","file-date",formatDate(entry.created)),element("span","file-kind",entry.archive ? archiveLabel(entry.archiveAge) : entry.kind === "directory" ? tr("Folder","Папка") : entry.kind ? enumLabel(entry.kind) : tr("File","Файл")));return row;
  }
  function readBookmarks() { try {const value=JSON.parse(localStorage.getItem("grepmesh.bookmarks") || "[]");return Array.isArray(value) ? value.filter(item=>typeof item.host === "string" && typeof item.path === "string").slice(0,100) : [];}catch{return [];} }
  function renderBookmarks() {
    const node=clear($("bookmarks-sidebar")); if(!state.bookmarks.length)node.append(element("p","sidebar-empty",tr("Use ☆ to save a folder","Нажмите ☆, чтобы сохранить папку")));
    state.bookmarks.forEach(bookmark=>{const row=element("div","bookmark-row"),button=element("button","location-item");button.title=bookmark.path;button.append(element("span","file-icon folder"),element("span","location-name",basename(bookmark.path)),element("small","",bookmark.host));button.addEventListener("click",()=>browseDirectory(bookmark));const remove=element("button","remove-bookmark","×");remove.title=tr(`Remove bookmark ${bookmark.path}`,`Удалить закладку ${bookmark.path}`);remove.setAttribute("aria-label",remove.title);remove.addEventListener("click",()=>{state.bookmarks=state.bookmarks.filter(item=>item!==bookmark);saveBookmarks();});row.append(button,remove);node.append(row);});
  }
  function saveBookmarks() { try{localStorage.setItem("grepmesh.bookmarks",JSON.stringify(state.bookmarks));}catch{setSearchState("error",tr("Bookmarks could not be saved by this browser.","Браузер не смог сохранить закладки."));}renderBookmarks();renderPath(); }
  function renderPath() {
    const node=clear($("breadcrumbs")); const home=element("button","crumb",state.selectedHost || tr("All Devices","Все устройства"));home.addEventListener("click",()=>selectHost(state.selectedHost));node.append(home);
    const target=state.browseTarget; $("browser-heading").textContent=target ? basename(target.path) : state.selectedHost || tr("All Devices","Все устройства");
    if(target) { const win=target.path.includes("\\"),sep=win ? "\\" : "/",parts=target.path.split(/[\\/]/).filter(Boolean);let accumulated=target.path.startsWith("/") ? "/" : target.path.startsWith("\\\\") ? "\\\\" : "";
      if(accumulated === "/") node.append(element("span","crumb-separator","›"),pathCrumb("/","/",target.host));
      parts.forEach(part=>{accumulated += accumulated && !accumulated.endsWith(sep) ? sep+part : part;const path=accumulated+(win && /^[A-Za-z]:$/.test(accumulated) ? "\\" : "");node.append(element("span","crumb-separator","›"),pathCrumb(part,path,target.host));});
    }
    $("bookmark-current").disabled=!target;const saved=target && state.bookmarks.some(item=>item.host===target.host && item.path===target.path);$("bookmark-current").textContent=saved ? "★" : "☆"; $("bookmark-current").title=saved ? tr("Remove current bookmark","Удалить текущую закладку") : tr("Bookmark current folder","Добавить текущую папку в закладки");$("bookmark-current").setAttribute("aria-label",$("bookmark-current").title);
    $("go-back").disabled=state.historyIndex<=0;$("go-forward").disabled=state.historyIndex>=state.history.length-1;
  }
  function pathCrumb(label,path,host) {const button=element("button","crumb",label);const allowed=(state.catalog?.roots || []).some(root=>root.host===host && pathContains(root.path,path));button.disabled=!allowed;button.title=allowed ? path : tr(`${path} — outside indexed locations`,`${path} — вне индексируемых расположений`);if(allowed)button.addEventListener("click",()=>browseDirectory({host,path}));return button;}
  function latestHostTiming(id) {for(const record of state.telemetry){const timing=(record.host_timings || []).find(item=>item.host_id===id);if(timing)return timing;}return null;}
  function renderHostDetail() {
    const node=clear($("host-detail"));const id=state.selectedHost;if(!id)return;
    node.append(element("h2","section-label",tr("Index · ","Индекс · ")+id));const status=state.statuses.find(item=>item.host_id===id);if(!status){node.append(element("p","muted",tr("Index status unavailable","Состояние индекса недоступно")));return;}if(state.statusStale)node.append(element("p","muted",tr("Refresh failed · showing last known values","Обновление не удалось · показаны последние данные")));
    const grid=element("dl","detail-grid");const timing=latestHostTiming(id);
    for(const [label,value] of [[tr("State","Состояние"),enumLabel(status.index_state || "Unknown")],[tr("Files","Файлы"),status.indexed_files ?? status.file_count ?? "—"],[tr("Database","База данных"),formatBytes(status.index_db_bytes)],[tr("Last search","Последний поиск"),timing ? formatDuration(timing.duration_ms) : "—"]])grid.append(element("dt","",label),element("dd","",value));node.append(grid);
    node.append(element("p","detail-label",status.index_current_path ? tr("Currently indexing","Сейчас индексируется") : tr("Indexed locations","Индексируемые расположения")));
    if(status.index_current_path)node.append(element("code","index-path",status.index_current_path));
    for(const path of status.roots || [status.root].filter(Boolean))node.append(element("code","index-path",path));
    if(status.index_last_error)node.append(element("p","preview-error",status.index_last_error));
  }
  function reconcileHostStatus() {
    if(!state.catalog || !state.statusResponse || state.statusStale)return;
    const reports=Array.isArray(state.statusResponse.host_status) ? state.statusResponse.host_status : [];
    state.recoveryCatalogRequests ||= new Set();let refreshNeeded=false;
    for(const host of state.catalog.hosts) {
      const report=reports.find(item=>pick(item,["host_id","host","id"])===host.id),node=state.statuses.find(item=>item.host_id===host.id);
      if(report?.ok === false) {host.health="offline";host.lastError=text(pick(report,["error","message"],tr("Host status unavailable","Состояние узла недоступно")));state.recoveryCatalogRequests.delete(host.id);continue;}
      if(report?.ok === true || node) {
        const recovered=host.health==="offline" || host.health==="unknown";host.health=node?.index_state==="Degraded" || node?.index_state==="Corrupt" ? "degraded" : "healthy";host.lastError=text(node?.index_last_error);
        if(Array.isArray(node?.roots) && node.roots.length)host.roots=node.roots.filter(path=>typeof path==="string").map(path=>({host:host.id,path,name:path}));
        else if(recovered && !host.roots.length && !state.recoveryCatalogRequests.has(host.id)) {state.recoveryCatalogRequests.add(host.id);refreshNeeded=true;}
      } else if(host.health!=="offline") {host.health="unknown";host.lastError=tr("Host was not included in the latest status response.","Данные этого узла не получены при последнем обновлении.");}
    }
    const hydrated=state.catalog.hosts.flatMap(host=>host.roots);
    state.catalog.roots=[...hydrated,...state.catalog.roots].filter((root,index,all)=>all.findIndex(item=>item.host===root.host && item.path===root.path)===index);
    if(refreshNeeded)loadCatalog();
  }
  async function loadHostStatus(){if(state.statusPending)return;state.statusPending=true;try{const data=dataOf(await request("/api/host-status"));state.statusResponse=data;const failures=(Array.isArray(data.host_status) ? data.host_status : []).filter(item=>item.ok===false).map(item=>pick(item,["host_id","host","id"]));state.statuses=(Array.isArray(data.nodes) ? data.nodes : []).filter(node=>!failures.includes(node.host_id));state.statusStale=false;reconcileHostStatus();}catch{state.statusStale=true;if(state.catalog)for(const host of state.catalog.hosts){host.health="unknown";host.lastError=tr("Status refresh failed.","Не удалось обновить состояние.");}}finally{state.statusPending=false;renderHosts();renderLocations();renderPath();renderHostDetail();}}
  async function loadTelemetry(){try{const data=dataOf(await request("/api/telemetry"));state.telemetry=Array.isArray(data.records) ? data.records : [];renderTelemetry(data.retention);renderHosts();renderHostDetail();}catch(error){clear($("telemetry-records")).append(element("p","preview-error",tr(`History unavailable: ${errorMessage(error)}`,`История недоступна: ${errorMessage(error)}`)));}}
  function renderTelemetry(retention){const node=clear($("telemetry-records"));$("telemetry-retention").textContent=retention ? tr(`Completed searches · up to ${retention.max_records} records / ${retention.max_age_days} days`,`Завершённые поиски · до ${retention.max_records} записей за ${retention.max_age_days} дн.`) : tr("Completed searches","Завершённые поиски");if(!state.telemetry.length)node.append(element("div","empty-results",tr("No completed searches yet.","Пока нет завершённых поисков.")));
    state.telemetry.forEach(record=>{const row=element("article","telemetry-record"),heading=element("div","history-heading");heading.append(element("code","",record.query_shape || "—"),element("strong","duration",formatDuration(record.duration_ms)));row.append(heading,element("p","muted",`${formatDate(record.started_ms,true)} · ${enumLabel(record.status)} · ${tr(`${record.result_count} results`,`результатов: ${record.result_count}`)}`));const timings=element("div","host-timings");for(const timing of record.host_timings || [])timings.append(element("span","",`${timing.host_id}: ${formatDuration(timing.duration_ms)} · ${enumLabel(timing.status)} · ${tr(`${timing.result_count} results`,`результатов: ${timing.result_count}`)}`));row.append(timings);node.append(row);});}
  function showFiles(){$("telemetry-panel").hidden=true;$("file-table").hidden=false;}
  $("show-telemetry").addEventListener("click",()=>{$("telemetry-panel").hidden=false;$("file-table").hidden=true;loadTelemetry();});$("close-telemetry").addEventListener("click",showFiles);
  $("go-back").addEventListener("click",()=>{if(state.historyIndex>0)browseDirectory(state.history[--state.historyIndex],false);});$("go-forward").addEventListener("click",()=>{if(state.historyIndex<state.history.length-1)browseDirectory(state.history[++state.historyIndex],false);});
  $("bookmark-current").addEventListener("click",()=>{const target=state.browseTarget;if(!target)return;const index=state.bookmarks.findIndex(item=>item.host===target.host && item.path===target.path);if(index>=0)state.bookmarks.splice(index,1);else state.bookmarks.push({host:target.host,path:target.path});saveBookmarks();});
  $("toggle-inspector").addEventListener("click",()=>document.querySelector(".finder-window").classList.toggle("hide-inspector"));
  localizePage();
  dom.fileEditorClose.addEventListener("click",closeFileEditor);
  dom.fileEditor.addEventListener("close",returnFilePreview);
  document.querySelectorAll("[data-sort]").forEach(button=>button.addEventListener("click",()=>{state.direction=state.sort === button.dataset.sort ? -state.direction : 1;state.sort=button.dataset.sort;document.querySelectorAll("[data-sort]").forEach(item=>{item.setAttribute("aria-sort",item.dataset.sort===state.sort ? state.direction===1 ? "ascending" : "descending" : "none");item.lastElementChild.textContent=item.dataset.sort===state.sort ? state.direction===1 ? "⌃" : "⌄" : "";});if(state.mode === "browse")renderBrowseEntries(state.results);else renderResults(state.results);}));
  dom.form.addEventListener("submit", performSearch); dom.locations.addEventListener("click", selectLocation); dom.refresh.addEventListener("click", () => { loadCatalog(); loadSources(); loadBackup(); loadHostStatus(); loadTelemetry(); loadRedaction(); }); renderPath();renderBookmarks();loadRedaction();loadCatalog();loadSources();loadBackup();loadHostStatus();loadTelemetry();
  if(typeof setInterval === "function")setInterval(()=>{if(!document.hidden)loadHostStatus();},15000);
})();
