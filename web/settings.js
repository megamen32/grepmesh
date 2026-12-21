(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const form = $("settings-form");
  const state = $("settings-state");
  const note = $("save-note");
  const list = $("effective-settings");
  const enabled = $("stt-enabled");
  const backend = $("stt-backend");
  const model = $("stt-model");
  const remoteUrl = $("stt-remote-url");
  const apiKeyEnv = $("stt-api-key-env");
  const download = $("stt-download");
  const ocrEnabled = $("ocr-enabled");
  const ocrPdfFallback = $("ocr-pdf-fallback");
  const ocrDetModel = $("ocr-det-model");
  const ocrRecModel = $("ocr-rec-model");
  const ocrDict = $("ocr-dict");
  const mcpMode = $("redaction-mcp");
  const consoleMode = $("redaction-console");
  const patterns = $("redaction-patterns");
  const indexSecrets = $("redaction-index-secrets");
  const testInput = $("redaction-test-input");
  const testRun = $("redaction-test-run");
  const testOutput = $("redaction-test-output");
  let current = null;
  let testRevision = 0;

  async function request(url, options = {}) {
    const response = await fetch(url, { headers: { Accept: "application/json", ...(options.body ? { "Content-Type": "application/json" } : {}) }, ...options });
    const body = await response.json();
    if (!response.ok) throw new Error(body.error || body.message || `Request failed (${response.status})`);
    return body;
  }

  function pair(name, value) {
    const dt = document.createElement("dt");
    const dd = document.createElement("dd");
    dt.textContent = name;
    dd.textContent = value == null ? "—" : String(value);
    list.append(dt, dd);
  }

  function redactionValues() {
    return {
      mcp: mcpMode.value,
      console: consoleMode.value,
      extra_patterns: patterns.value.split(/\r?\n/).map((value) => value.trim()).filter(Boolean),
      index_secret_files: indexSecrets.checked,
    };
  }

  async function testRedaction() {
    const text = testInput.value;
    if (!text) {
      testOutput.textContent = "Enter text to test the current form.";
      return;
    }
    const revision = ++testRevision;
    testOutput.textContent = "Testing…";
    try {
      const result = await request("/api/redaction/test", { method: "POST", body: JSON.stringify({ text, policy: redactionValues() }) });
      if (revision === testRevision) testOutput.textContent = result.text || "";
    } catch (error) {
      if (revision === testRevision) testOutput.textContent = `Test failed: ${error.message}`;
    }
  }

  const byteFields = document.querySelectorAll('input[type="number"][name]');
  function render(data) {
    for (const field of byteFields) {
      const [section, key] = field.name.split(".");
      field.max = Number.MAX_SAFE_INTEGER;
      field.value = data[section][key];
    }
    current = data;
    const stt = data.stt || {};
    const ocr = data.ocr || {};
    const redaction = data.redaction || {};
    enabled.checked = Boolean(stt.enabled);
    backend.value = stt.backend || "auto";
    model.value = stt.model || "auto";
    remoteUrl.value = stt.remote_base_url || "";
    apiKeyEnv.value = stt.api_key_env || "GREPMESH_STT_API_KEY";
    download.checked = stt.auto_download !== false;
    ocrEnabled.checked = ocr.enabled !== false;
    ocrPdfFallback.checked = ocr.pdf_fallback !== false;
    ocrDetModel.value = ocr.det_model || "pp-ocrv6_tiny_det.onnx";
    ocrRecModel.value = ocr.rec_model || "eslav_pp-ocrv5_mobile_rec.onnx";
    ocrDict.value = ocr.dict || "ppocrv5_eslav_dict.txt";
    mcpMode.value = redaction.mcp || "mask";
    consoleMode.value = redaction.console || "reveal_on_request";
    patterns.value = Array.isArray(redaction.extra_patterns) ? redaction.extra_patterns.join("\n") : "";
    indexSecrets.checked = Boolean(redaction.index_secret_files);
    list.replaceChildren();
    pair("Host", data.host_id);
    pair("Primary root", data.root);
    pair("Index", data.index_path);
    pair("Bind", data.bind);
    pair("Config file", data.config_path);
    pair("Extra exclusions", (data.exclude_globs || []).join(", ") || "none");
    state.className = "backup-state available";
    state.textContent = stt.enabled ? "enabled" : "disabled";
  }

  async function load() {
    try {
      render(await request("/api/settings"));
    } catch (error) {
      state.className = "backup-state unavailable";
      state.textContent = "error";
      note.textContent = error.message;
    }
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    note.textContent = "Saving…";
    const stt = { ...(current?.stt || {}), enabled: enabled.checked, backend: backend.value, model: model.value, remote_base_url: remoteUrl.value || null, api_key_env: apiKeyEnv.value || "GREPMESH_STT_API_KEY", auto_download: download.checked };
    const ocr = { ...(current?.ocr || {}), enabled: ocrEnabled.checked, pdf_fallback: ocrPdfFallback.checked, det_model: ocrDetModel.value, rec_model: ocrRecModel.value, dict: ocrDict.value };
    try {
      const settings = { stt, ocr, compute: {}, redaction: redactionValues() };
      for (const field of byteFields) {
        const [section, key] = field.name.split(".");
        settings[section][key] = field.valueAsNumber;
      }
      const result = await request("/api/settings", { method: "POST", body: JSON.stringify(settings) });
      const saved = result.warning ? `Applied, but not saved: ${result.warning}` : "Saved.";
      note.textContent = result.restart_required ? `${saved} Restart GrepMesh for media changes. Secret-file indexing applies on the next index pass.` : saved;
      await load();
    } catch (error) {
      note.textContent = `Save failed: ${error.message}`;
    }
  });

  testInput.addEventListener("input", testRedaction);
  [mcpMode, consoleMode, patterns, indexSecrets].forEach((node) => node.addEventListener("change", testRedaction));
  testRun.addEventListener("click", testRedaction);
  load();
})();
