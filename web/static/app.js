const state = {
  plugins: [],
  datasources: [],
  jobs: [],
  executions: [],
  selectedExecId: null,
  eventSource: null,
  inspectSchema: '',
  inspectTable: '',
  inspectColumns: [],
};

async function apiFetch(url, opts = {}) {
  const res = await fetch(url, {
    headers: { 'Content-Type': 'application/json', ...(opts.headers || {}) },
    ...opts,
  });
  const text = await res.text();
  let data = {};
  try { data = text ? JSON.parse(text) : {}; } catch { data = { raw: text }; }
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function parseLabels(str) {
  const out = {};
  (str || '').split(',').forEach(part => {
    const p = part.trim();
    if (!p) return;
    const idx = p.indexOf('=');
    if (idx < 0) out[p] = 'true';
    else out[p.slice(0, idx).trim()] = p.slice(idx + 1).trim();
  });
  return out;
}

function formatLabels(obj) {
  const entries = Object.entries(obj || {});
  return entries.length ? entries.map(([k, v]) => `${k}=${v}`).join(', ') : '-';
}

function statusPill(st) {
  const cls = st === 'succeeded' ? 'pill-ok'
    : st === 'running' || st === 'dispatched' ? 'pill-run'
    : st === 'failed' ? 'pill-fail'
    : st === 'cancelled' ? 'pill-warn'
    : 'pill-muted';
  return `<span class="pill ${cls}">${st}</span>`;
}

function switchTab(name) {
  document.querySelectorAll('.tab').forEach(b => b.classList.toggle('active', b.dataset.tab === name));
  document.querySelectorAll('.panel').forEach(p => p.classList.toggle('active', p.id === `tab-${name}`));
}

async function refreshAll() {
  try {
    const [health, workers, ds, jobs, execs] = await Promise.all([
      apiFetch('/api/v1/health'),
      apiFetch('/api/v1/workers'),
      apiFetch('/api/v1/datasources'),
      apiFetch('/api/v1/jobs'),
      apiFetch('/api/v1/executions?limit=50'),
    ]);
    document.getElementById('version-badge').textContent = health.version || 'M1';
    const hp = document.getElementById('health-pill');
    hp.className = 'pill pill-ok';
    hp.textContent = `在线 · ${health.workerCount} Worker`;

    renderWorkers(workers.workers || []);
    state.datasources = ds.datasources || [];
    renderDataSources();
    state.jobs = jobs.jobs || [];
    renderJobs();
    state.executions = execs.executions || [];
    renderExecutions();
  } catch (err) {
    const hp = document.getElementById('health-pill');
    hp.className = 'pill pill-fail';
    hp.textContent = `离线: ${err.message}`;
  }
}

async function loadPlugins() {
  const data = await apiFetch('/api/v1/plugins');
  state.plugins = data.plugins || [];
  const sel = document.getElementById('ds-plugin');
  sel.innerHTML = state.plugins
    .map(p => `<option value="${p.name}">${p.name} (${p.kind}/${p.family})</option>`)
    .join('');
  if (state.plugins.some(p => p.name === 'sqlitereader')) {
    sel.value = 'sqlitereader';
  }
}

function renderWorkers(list) {
  const tbody = document.getElementById('workers-tbody');
  if (!list.length) {
    tbody.innerHTML = '<tr><td colspan="7" class="empty">暂无在线 Worker</td></tr>';
    return;
  }
  tbody.innerHTML = list.map(w => `
    <tr>
      <td><strong>${w.workerId}</strong></td>
      <td>${w.hostname || '-'}</td>
      <td>${w.os}/${w.arch} · ${w.version || '-'}</td>
      <td><code>${formatLabels(w.labels)}</code></td>
      <td>${w.activeSlots} / ${w.maxSlots}</td>
      <td>${(w.memAllocMB || 0).toFixed(1)} MB</td>
      <td>${w.lastHeartbeat ? new Date(w.lastHeartbeat).toLocaleTimeString() : '-'}</td>
    </tr>
  `).join('');
}

function renderDataSources() {
  const listEl = document.getElementById('ds-list');
  const inspSel = document.getElementById('inspect-ds');
  const writerSel = document.getElementById('gen-writer-ds');
  const prevInsp = inspSel.value;

  inspSel.innerHTML = state.datasources.length
    ? state.datasources.map(d => `<option value="${d.id}">${d.name} (${d.plugin})</option>`).join('')
    : '<option value="">请先新增数据源</option>';
  if (prevInsp && state.datasources.some(d => d.id === prevInsp)) inspSel.value = prevInsp;

  const writers = state.datasources.filter(d => d.kind === 'writer');
  writerSel.innerHTML = '<option value="">默认输出 (streamwriter)</option>' +
    writers.map(d => `<option value="${d.id}">${d.name} (${d.plugin})</option>`).join('');

  if (!state.datasources.length) {
    listEl.innerHTML = '<div class="empty">暂无数据源</div>';
    return;
  }
  listEl.innerHTML = state.datasources.map(d => `
    <div class="item">
      <div>
        <div class="item-title">${d.name} <span class="badge">${d.plugin}</span></div>
        <div class="item-sub">标签: ${formatLabels(d.workerLabels)}</div>
      </div>
      <button class="btn btn-danger btn-sm" onclick="deleteDataSource('${d.id}')">删除</button>
    </div>
  `).join('');
}

async function deleteDataSource(id) {
  await apiFetch(`/api/v1/datasources/${id}`, { method: 'DELETE' });
  await refreshAll();
}

function renderJobs() {
  const listEl = document.getElementById('jobs-list');
  if (!state.jobs.length) {
    listEl.innerHTML = '<div class="empty">暂无作业</div>';
    return;
  }
  listEl.innerHTML = state.jobs.map(j => `
    <div class="item">
      <div>
        <div class="item-title">${j.name}</div>
        <div class="item-sub">${j.readerPlugin || '?'} → ${j.writerPlugin || '?'} · 标签: ${formatLabels(j.workerLabels)}</div>
      </div>
      <div class="form-actions">
        <button class="btn btn-primary btn-sm" onclick="runJob('${j.id}')">运行</button>
        <button class="btn btn-danger btn-sm" onclick="deleteJob('${j.id}')">删除</button>
      </div>
    </div>
  `).join('');
}

async function runJob(id) {
  try {
    const ex = await apiFetch(`/api/v1/jobs/${id}/run`, { method: 'POST', body: '{}' });
    switchTab('executions');
    await refreshAll();
    selectExecution(ex.id);
  } catch (err) {
    alert(`触发执行失败: ${err.message}`);
  }
}

async function deleteJob(id) {
  await apiFetch(`/api/v1/jobs/${id}`, { method: 'DELETE' });
  await refreshAll();
}

function renderExecutions() {
  const listEl = document.getElementById('exec-list');
  if (!state.executions.length) {
    listEl.innerHTML = '<div class="empty">暂无执行记录</div>';
    return;
  }
  listEl.innerHTML = state.executions.map(e => `
    <div class="item ${e.id === state.selectedExecId ? 'selected' : ''}" style="cursor:pointer" onclick="selectExecution('${e.id}')">
      <div>
        <div class="item-title">${e.jobName} ${statusPill(e.status)}</div>
        <div class="item-sub">${e.id} · worker=${e.workerId || '-'} · rows=${e.totalRows || 0}</div>
      </div>
    </div>
  `).join('');
}

function updateExecutionHeader(ex) {
  document.getElementById('log-title').innerHTML = `${ex.jobName} (${ex.id}) ${statusPill(ex.status)}`;
  const mb = ((ex.totalBytes || 0) / (1024 * 1024)).toFixed(2);
  document.getElementById('log-metrics').textContent =
    `worker=${ex.workerId || '-'} | splits=${ex.splitsDone || 0}/${ex.splitsTotal || 0} | rows=${ex.totalRows || 0} (failed=${ex.failedRows || 0}) | ${mb} MB | ${Math.round(ex.rowsPerSec || 0)} rec/s` +
    (ex.errorMessage ? ` | err=${ex.errorMessage}` : '');

  const isTerminal = ['succeeded', 'failed', 'cancelled'].includes(ex.status);
  document.getElementById('btn-cancel-exec').disabled = isTerminal;
  document.getElementById('btn-rerun-exec').disabled = false;
}

async function selectExecution(execId) {
  state.selectedExecId = execId;
  renderExecutions();
  if (state.eventSource) {
    state.eventSource.close();
    state.eventSource = null;
  }
  const consoleEl = document.getElementById('log-console');
  consoleEl.textContent = '';

  const known = state.executions.find(x => x.id === execId);
  if (known && ['succeeded', 'failed', 'cancelled'].includes(known.status)) {
    updateExecutionHeader(known);
    try {
      const data = await apiFetch(`/api/v1/executions/${execId}/logs?limit=5000`);
      consoleEl.textContent = (data.logs || []).map(l => l.data).join('');
      consoleEl.scrollTop = consoleEl.scrollHeight;
    } catch (err) {
      consoleEl.textContent = `加载历史日志失败: ${err.message}`;
    }
    return;
  }

  const es = new EventSource(`/api/v1/executions/${execId}/stream`);
  state.eventSource = es;

  es.addEventListener('status', evt => {
    const ex = JSON.parse(evt.data);
    updateExecutionHeader(ex);
    const idx = state.executions.findIndex(x => x.id === ex.id);
    if (idx >= 0) state.executions[idx] = ex;
    else state.executions.unshift(ex);
    renderExecutions();
    if (['succeeded', 'failed', 'cancelled'].includes(ex.status)) {
      es.close();
    }
  });

  es.addEventListener('log', evt => {
    const entry = JSON.parse(evt.data);
    consoleEl.textContent += entry.data;
    consoleEl.scrollTop = consoleEl.scrollHeight;
  });
}

// --- Inspect actions ---

async function inspectCall(action, extra = {}) {
  const dsId = document.getElementById('inspect-ds').value;
  if (!dsId) throw new Error('请先选择一个数据源');
  return apiFetch(`/api/v1/inspect/${action}`, {
    method: 'POST',
    body: JSON.stringify({ datasourceId: dsId, ...extra }),
  });
}

document.getElementById('btn-test-conn').addEventListener('click', async () => {
  const st = document.getElementById('inspect-status');
  st.textContent = '测试连通中...';
  try {
    await inspectCall('test-conn');
    st.textContent = '连通性测试通过';
  } catch (err) {
    st.textContent = `连通失败: ${err.message}`;
  }
});

document.getElementById('btn-list-schemas').addEventListener('click', async () => {
  const st = document.getElementById('inspect-status');
  st.textContent = '读取 Schema 列表...';
  try {
    const data = await inspectCall('schemas');
    const schemas = data.schemas || [];
    st.textContent = `共发现 ${schemas.length} 个 Schema`;
    document.getElementById('schemas-list').innerHTML = schemas.map(s =>
      `<div class="mini-item" onclick="loadTables('${s.replace(/'/g, "\\'")}')">${s}</div>`
    ).join('') || '<div class="empty">空</div>';
    if (schemas.length === 1) loadTables(schemas[0]);
  } catch (err) {
    st.textContent = `读取失败: ${err.message}`;
  }
});

async function loadTables(schema) {
  state.inspectSchema = schema;
  const st = document.getElementById('inspect-status');
  st.textContent = `读取 ${schema} 下的表...`;
  try {
    const data = await inspectCall('tables', { schema });
    const tables = data.tables || [];
    st.textContent = `${schema} 下共 ${tables.length} 张表`;
    document.getElementById('tables-list').innerHTML = tables.map(t =>
      `<div class="mini-item" onclick="describeTable('${t.name.replace(/'/g, "\\'")}')">${t.name} <span class="hint">${t.type || ''}</span></div>`
    ).join('') || '<div class="empty">无表</div>';
  } catch (err) {
    st.textContent = `读取表失败: ${err.message}`;
  }
}

async function describeTable(table) {
  state.inspectTable = table;
  const box = document.getElementById('table-meta');
  box.textContent = '探测字段结构中...';
  try {
    const meta = await inspectCall('describe', { schema: state.inspectSchema, table });
    state.inspectColumns = (meta.columns || []).map(c => c.name);
    box.textContent = (meta.columns || [])
      .map(c => `${c.name.padEnd(24)} ${c.rawType} (${c.canonicalType})${c.primaryKey ? ' [PK]' : ''}`)
      .join('\n') || '无字段信息';
    document.getElementById('btn-gen-job').disabled = false;
  } catch (err) {
    box.textContent = `探测失败: ${err.message}`;
  }
}

document.getElementById('btn-gen-job').addEventListener('click', async () => {
  try {
    const gen = await apiFetch('/api/v1/jobs/generate', {
      method: 'POST',
      body: JSON.stringify({
        readerSourceId: document.getElementById('inspect-ds').value,
        writerSourceId: document.getElementById('gen-writer-ds').value,
        schema: state.inspectSchema,
        table: state.inspectTable,
        columns: state.inspectColumns,
      }),
    });
    document.getElementById('job-name').value = gen.name;
    document.getElementById('job-labels').value = Object.entries(gen.workerLabels || {}).map(([k, v]) => `${k}=${v}`).join(',');
    document.getElementById('job-config').value = JSON.stringify(gen.config, null, 2);
    switchTab('jobs');
  } catch (err) {
    alert(`生成 Job 失败: ${err.message}`);
  }
});

// --- Form handlers ---

document.getElementById('ds-form').addEventListener('submit', async e => {
  e.preventDefault();
  try {
    const cfg = JSON.parse(document.getElementById('ds-config').value);
    await apiFetch('/api/v1/datasources', {
      method: 'POST',
      body: JSON.stringify({
        name: document.getElementById('ds-name').value.trim(),
        plugin: document.getElementById('ds-plugin').value,
        workerLabels: parseLabels(document.getElementById('ds-labels').value),
        config: cfg,
      }),
    });
    document.getElementById('ds-name').value = '';
    await refreshAll();
  } catch (err) {
    alert(`保存数据源失败: ${err.message}`);
  }
});

document.getElementById('job-form').addEventListener('submit', async e => {
  e.preventDefault();
  try {
    const cfg = JSON.parse(document.getElementById('job-config').value);
    await apiFetch('/api/v1/jobs', {
      method: 'POST',
      body: JSON.stringify({
        name: document.getElementById('job-name').value.trim(),
        workerLabels: parseLabels(document.getElementById('job-labels').value),
        timeoutSec: parseInt(document.getElementById('job-timeout').value, 10) || 0,
        config: cfg,
      }),
    });
    document.getElementById('job-name').value = '';
    await refreshAll();
  } catch (err) {
    alert(`保存作业失败: ${err.message}`);
  }
});

document.getElementById('btn-cancel-exec').addEventListener('click', async () => {
  if (!state.selectedExecId) return;
  await apiFetch(`/api/v1/executions/${state.selectedExecId}/cancel`, { method: 'POST' });
});

document.getElementById('btn-rerun-exec').addEventListener('click', async () => {
  if (!state.selectedExecId) return;
  const ex = await apiFetch(`/api/v1/executions/${state.selectedExecId}/rerun`, { method: 'POST' });
  await refreshAll();
  selectExecution(ex.id);
});

document.querySelectorAll('.tab').forEach(btn =>
  btn.addEventListener('click', () => switchTab(btn.dataset.tab))
);
document.getElementById('refresh-btn').addEventListener('click', refreshAll);

loadPlugins().then(refreshAll);
setInterval(refreshAll, 5000);
