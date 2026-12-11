// Raft 集群监控前端：轮询各节点的 /status 接口并聚合展示
// 不依赖任何构建工具/第三方库；页面由 nginx 托管，数据直接轮询各节点的 /status。

(() => {
    'use strict';

    const DEFAULT_PORTS = '8666,8667,8668,8669';
    const TIMEOUT_MS = 900;

    const $ = (id) => document.getElementById(id);
    const portsInput = $('ports');
    const autoBox = $('auto');
    const stamp = $('stamp');
    const tbody = document.querySelector('#nodes tbody');
    const detail = $('detail');
    const detailTitle = $('detail-title');
    const putTarget = $('put-target');
    const putKey = $('put-key');
    const putValue = $('put-value');
    const putSubmit = $('put-submit');
    const putResult = $('put-result');

    let selectedPort = null;
    let timer = null;
    let leaderPort = null;        // 最近一次轮询得到的 leader 端口

    // ---------- 工具 ----------
    function parsePorts(text) {
        return text.split(/[,\s]+/)
            .map(s => parseInt(s.trim(), 10))
            .filter(p => Number.isInteger(p) && p > 0 && p < 65536);
    }

    async function fetchStatus(port) {
        const url = `http://${location.hostname}:${port}/status`;
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), TIMEOUT_MS);
        try {
            const resp = await fetch(url, { signal: ctrl.signal, cache: 'no-store' });
            if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
            const data = await resp.json();
            if (!data.ok || !data.node) throw new Error('bad payload');
            return { port, ok: true, node: data.node, peers: data.peers || [], ts: data.ts };
        } catch (e) {
            return { port, ok: false, err: String(e && e.message ? e.message : e) };
        } finally {
            clearTimeout(t);
        }
    }

    function roleClass(role) {
        return ['Leader', 'Candidate', 'Follower'].includes(role) ? role : 'unknown';
    }

    function badge(cls, text) {
        return `<span class="badge ${cls}">${text}</span>`;
    }

    // ---------- 渲染 ----------
    function render(rows) {
        const online = rows.filter(r => r.ok);
        const leader = online
            .filter(r => r.node.role === 'Leader')
            .sort((a, b) => b.node.term - a.node.term)[0];
        const maxTerm = online.reduce((m, r) => Math.max(m, r.node.term), 0);

        leaderPort = leader ? leader.port : null;
        $('summary-leader').textContent = leader
            ? `node${leader.node.id} :${leader.port}`
            : '（无）';
        $('summary-term').textContent = online.length ? String(maxTerm) : '-';
        $('summary-online').textContent = `${online.length}/${rows.length}`;

        // 日志一致性：所有在线节点 last_log_idx 相同才算一致
        const lastSet = new Set(online.map(r => r.node.last_log_idx));
        const consistent = online.length === 0 ? null : lastSet.size === 1;
        $('summary-consistent').innerHTML = consistent === null
            ? '-'
            : (consistent ? badge('ok', '一致')
                          : badge('warn', `不一致 (${[...lastSet].sort((a,b)=>a-b).join(' / ')})`));

        tbody.innerHTML = '';
        for (const r of rows) {
            const tr = document.createElement('tr');
            tr.dataset.port = r.port;
            if (selectedPort === r.port) tr.classList.add('selected');
            if (!r.ok) {
                tr.classList.add('offline');
                tr.innerHTML = `
                    <td>-</td>
                    <td>${r.port}</td>
                    <td colspan="10" class="muted">离线 / 无响应（${r.err || ''}）</td>
                    <td>${badge('bad', 'offline')}</td>`;
                tbody.appendChild(tr);
                continue;
            }
            const n = r.node;
            const lagging = leader && leader.node.term === n.term
                && n.last_log_idx < leader.node.last_log_idx;
            tr.innerHTML = `
                <td>node${n.id}</td>
                <td>${r.port}</td>
                <td class="role ${roleClass(n.role)}">${n.role}</td>
                <td>${n.term}</td>
                <td>${n.voted_for}</td>
                <td>${n.commit_idx}</td>
                <td>${n.applied_idx}</td>
                <td>${n.last_log_idx}</td>
                <td>${n.last_log_term}</td>
                <td>${n.persist_idx}</td>
                <td>${n.seg_count}</td>
                <td>${n.since_heartbeat_ms}</td>
                <td>${lagging ? badge('warn', '落后') : badge('ok', 'ok')}</td>`;
            tbody.appendChild(tr);
        }

        const sel = rows.find(r => r.port === selectedPort);
        if (sel) {
            detailTitle.textContent = `（端口 ${sel.port}）`;
            detail.textContent = JSON.stringify(sel, null, 2);
        }
    }

    // ---------- 写操作 ----------
    function refreshTargets() {
        const ports = parsePorts(portsInput.value || DEFAULT_PORTS);
        const prev = putTarget.value || localStorage.getItem('raft_monitor_target');
        putTarget.innerHTML = ports.map(p => `<option value="${p}">:${p}</option>`).join('');
        if ([...putTarget.options].some(o => o.value === prev)) {
            putTarget.value = prev;
        } else if (ports.length) {
            putTarget.value = String(ports[0]);
        }
    }

    async function doPut() {
        const key = putKey.value.trim();
        const value = putValue.value;
        if (!key) { putResult.textContent = 'key 不能为空'; return; }

        const port = parseInt(putTarget.value, 10);
        if (!port) { putResult.textContent = '请选择目标节点'; return; }
        localStorage.setItem('raft_monitor_target', String(port));

        const url = `http://${location.hostname}:${port}/put`
            + `?key=${encodeURIComponent(key)}&value=${encodeURIComponent(value)}`;

        putSubmit.disabled = true;
        putResult.textContent = `POST ${url}`;
        try {
            const resp = await fetch(url, { method: 'POST', cache: 'no-store' });
            const text = await resp.text();
            putResult.textContent = `HTTP ${resp.status}\n${text}`;
            if (resp.ok) tick();                      // 成功后刷新一次状态
        } catch (e) {
            putResult.textContent = '请求失败: ' + (e && e.message ? e.message : e);
        } finally {
            putSubmit.disabled = false;
        }
    }

    // ---------- 轮询 ----------
    async function tick() {
        const ports = parsePorts(portsInput.value || DEFAULT_PORTS);
        const rows = await Promise.all(ports.map(fetchStatus));
        render(rows);
        stamp.textContent = '更新于 ' + new Date().toLocaleTimeString();
    }

    function schedule() {
        if (timer) clearInterval(timer);
        timer = null;
        if (autoBox.checked) timer = setInterval(tick, 1000);
    }

    // ---------- 事件 ----------
    tbody.addEventListener('click', (ev) => {
        const tr = ev.target.closest('tr');
        if (!tr) return;
        selectedPort = parseInt(tr.dataset.port, 10);
        tick();
    });

    $('apply').addEventListener('click', () => {
        localStorage.setItem('raft_monitor_ports', portsInput.value);
        refreshTargets();
        tick();
    });

    putTarget.addEventListener('change', () => {
        localStorage.setItem('raft_monitor_target', putTarget.value);
    });
    putSubmit.addEventListener('click', doPut);
    putKey.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') doPut(); });
    putValue.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') doPut(); });

    autoBox.addEventListener('change', schedule);

    // ---------- 启动 ----------
    portsInput.value = localStorage.getItem('raft_monitor_ports') || DEFAULT_PORTS;
    refreshTargets();
    tick();
    schedule();
})();
