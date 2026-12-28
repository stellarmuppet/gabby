// Gabby debug-quality web UI shell. Uses ONLY the public protocol:
// WebSocket /v1/ws (hello/attach/command/events) and static assets.
(function () {
  'use strict';

  const SURFACE_ID = 'web-debug';
  const state = {
    ws: null,
    connected: false,
    personas: [],
    selectedPersona: null,
    sessions: [],
    view: null,
    events: [],
    rawLog: [],
    pending: new Map(),
    requestSeq: 0,
    capture: null,
    audioCtx: null,
    mediaStream: null,
    processor: null,
    captureUtteranceId: null,
  };

  const $ = (id) => document.getElementById(id);

  function showError(message) {
    $('error').textContent = message || '';
  }

  function appendRaw(direction, payload) {
    state.rawLog.push(direction + ' ' + JSON.stringify(payload));
    if (state.rawLog.length > 200) state.rawLog.shift();
    $('raw-log').textContent = state.rawLog.join('\n');
  }

  function nextRequestId(prefix) {
    state.requestSeq += 1;
    return prefix + '-' + state.requestSeq;
  }

  function send(message) {
    appendRaw('->', message);
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
      showError('WebSocket is not connected');
      return false;
    }
    state.ws.send(JSON.stringify(message));
    return true;
  }

  function command(cmdObj, opts) {
    return new Promise((resolve, reject) => {
      const requestId = nextRequestId('req');
      state.pending.set(requestId, { resolve, reject });
      const envelope = {
        type: 'command',
        v: 1,
        request_id: requestId,
        command: cmdObj,
      };
      if (opts && opts.persona_id) envelope.persona_id = opts.persona_id;
      if (opts && opts.session_id) envelope.session_id = opts.session_id;
      if (!send(envelope)) {
        state.pending.delete(requestId);
        reject(new Error('WebSocket is not connected'));
      }
    });
  }

  function attach(personaId, sessionId, sinceRev) {
    const requestId = nextRequestId('attach');
    const msg = { type: 'attach', v: 1, request_id: requestId, persona_id: personaId, session_id: sessionId };
    if (sinceRev !== undefined && sinceRev !== null) msg.since_rev = sinceRev;
    return new Promise((resolve, reject) => {
      state.pending.set(requestId, { resolve, reject });
      if (!send(msg)) {
        state.pending.delete(requestId);
        reject(new Error('WebSocket is not connected'));
      }
    });
  }

  function connect() {
    const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
    const ws = new WebSocket(scheme + '://' + location.host + '/v1/ws');
    state.ws = ws;
    ws.onopen = () => {
      state.connected = true;
      $('conn-status').textContent = 'connected';
      $('conn-status').className = 'ok';
      showError('');
      send({ type: 'hello', v: 1, client: 'gabby-web-ui' });
      refreshPersonas();
    };
    ws.onclose = () => {
      state.connected = false;
      $('conn-status').textContent = 'disconnected';
      $('conn-status').className = 'err';
      stopCaptureHardware();
    };
    ws.onerror = () => showError('WebSocket error');
    ws.onmessage = (evt) => {
      let msg;
      try { msg = JSON.parse(evt.data); } catch (e) { showError('Bad server JSON: ' + e); return; }
      appendRaw('<-', msg);
      handleServerMessage(msg);
    };
  }

  function handleServerMessage(msg) {
    if (msg.type === 'event') {
      state.events.push(msg.event);
      if (state.events.length > 100) state.events.shift();
      renderEvents();
      onSessionEvent(msg.event);
      return;
    }
    if (msg.type === 'hello') {
      $('persona-summary').textContent = 'server ' + msg.version + ' protocol v' + msg.protocol_version;
      return;
    }
    if (msg.type === 'attached') {
      const pending = state.pending.get(msg.request_id);
      if (pending) { state.pending.delete(msg.request_id); }
      state.view = msg.view;
      state.selectedPersona = msg.view.persona_id;
      state.events = (msg.replay && msg.replay.length ? msg.replay.slice() : []).concat(msg.view.last_events || []);
      state.events.sort((a, b) => a.rev - b.rev);
      if (state.events.length > 100) state.events = state.events.slice(-100);
      if (msg.gap) showError('Attach gap: snapshot is fresh; some history was not replayed');
      renderAll();
      if (pending) pending.resolve(msg);
      return;
    }
    if (msg.type === 'result') {
      const pending = state.pending.get(msg.request_id);
      if (pending) { state.pending.delete(msg.request_id); pending.resolve(msg.result); }
      handleCommandResult(msg.result);
      return;
    }
    if (msg.type === 'error') {
      const text = (msg.error.code || 'error') + ': ' + (msg.error.message || '');
      showError(text);
      if (msg.request_id) {
        const pending = state.pending.get(msg.request_id);
        if (pending) { state.pending.delete(msg.request_id); pending.reject(new Error(text)); }
      }
    }
  }

  function handleCommandResult(result) {
    if (!result) return;
    if (result.session_id && result.recent_utterances && result.queue) {
      state.view = result;
      renderAll();
    }
  }

  function onSessionEvent(event) {
    const terminal = event.type === 'transcript.revised' || event.type === 'utterance.captured' ||
      event.type === 'utterance.queued' || event.type === 'utterance.cancelled' ||
      event.type === 'utterance.coalesced' || event.type === 'utterance.completed' ||
      event.type === 'capture.started' || event.type === 'capture.committed' ||
      event.type === 'capture.aborted' || event.type === 'capture.timeout' ||
      event.type === 'capture.disconnected' || event.type === 'capture.failed' ||
      event.type === 'asr.completed' || event.type === 'asr.failed' || event.type === 'asr.cancelled' ||
      event.type === 'surface.bound' || event.type === 'surface.switched';
    if (terminal && state.view && event.session_id === state.view.session_id) {
      scheduleSnapshot();
    }
  }

  let snapshotTimer = null;
  function scheduleSnapshot() {
    if (snapshotTimer) return;
    snapshotTimer = setTimeout(() => {
      snapshotTimer = null;
      if (!state.view) return;
      command({ command: 'snapshot' }).then((view) => {
        if (view && view.session_id) { state.view = view; renderAll(); }
      }).catch(() => {});
    }, 80);
  }

  function refreshPersonas() {
    command({ command: 'persona_list' }).then((list) => {
      state.personas = list || [];
      renderPersonas();
      if (!state.selectedPersona && state.personas.length) {
        selectPersona(state.personas[0].persona_id);
      }
    }).catch((e) => showError(e.message));
  }

  function selectPersona(personaId) {
    state.selectedPersona = personaId;
    state.sessions = [];
    renderPersonas();
    command({ command: 'session_list', persona_id: personaId }).then((list) => {
      state.sessions = list || [];
      renderSessions();
    }).catch((e) => showError(e.message));
  }

  function renderAll() {
    renderPersonas();
    renderSessions();
    renderView();
    renderEvents();
    updateCaptureUi();
  }

  function renderPersonas() {
    const box = $('persona-list');
    box.innerHTML = '';
    for (const p of state.personas) {
      const b = document.createElement('button');
      b.textContent = p.persona_id + (p.display_name ? ' (' + p.display_name + ')' : '') + ' v' + (p.schema_version || '?');
      if (p.persona_id === state.selectedPersona) b.className = 'active';
      b.onclick = () => selectPersona(p.persona_id);
      box.appendChild(b);
    }
    if (state.selectedPersona) {
      $('persona-summary').textContent = 'persona: ' + state.selectedPersona;
    }
  }

  function renderSessions() {
    const box = $('session-list');
    box.innerHTML = '';
    const currentId = state.view ? state.view.session_id : null;
    for (const s of state.sessions) {
      const b = document.createElement('button');
      b.textContent = s.session_id + ' · ' + s.display_name + ' · rev ' + s.context_rev;
      if (s.session_id === currentId) b.className = 'active';
      b.onclick = () => attachSession(s.session_id);
      box.appendChild(b);
    }
    if (state.view) {
      $('session-summary').textContent = 'session: ' + state.view.session_id + ' rev ' + state.view.rev +
        ' context_rev ' + state.view.context_rev;
    }
  }

  async function attachSession(sessionId) {
    if (!state.selectedPersona) { showError('Select a persona first'); return; }
    try {
      if (state.view && state.view.session_id !== sessionId) {
        // Explicit public session.switch on the locked connection.
        await command({ command: 'session_switch', session_id: sessionId, surface_id: SURFACE_ID });
        state.events = [];
        await refreshSnapshotAndSessions();
        return;
      }
      const resp = await attach(state.selectedPersona, sessionId);
      state.view = resp.view;
      await refreshSnapshotAndSessions();
    } catch (e) {
      showError(e.message);
    }
  }

  async function refreshSnapshotAndSessions() {
    try {
      if (state.selectedPersona) {
        state.sessions = await command({ command: 'session_list', persona_id: state.selectedPersona }) || [];
      }
      if (state.view) {
        state.view = await command({ command: 'snapshot' }) || state.view;
      }
      renderAll();
    } catch (e) {
      showError(e.message);
    }
  }

  function renderView() {
    const view = state.view;
    const queueBox = $('queue-list');
    const uttBox = $('utterance-list');
    if (!view) {
      queueBox.innerHTML = '<span class="muted">Attach to a session.</span>';
      uttBox.innerHTML = '<span class="muted">No session attached.</span>';
      $('surface-status').textContent = '';
      return;
    }
    const bound = (view.bindings || []).some((b) => b.surface_id === SURFACE_ID && b.bound_session_id === view.session_id);
    $('surface-status').textContent = bound ? 'web-debug bound to ' + view.session_id : 'web-debug not bound';

    queueBox.innerHTML = '';
    if (!view.queue || !view.queue.length) {
      queueBox.innerHTML = '<span class="muted">Queue empty.</span>';
    } else {
      for (const entry of view.queue) {
        const row = document.createElement('div');
        row.className = 'item';
        const label = document.createElement('div');
        label.textContent = '#' + entry.position + ' ' + entry.entry_id.slice(0, 12) + ' · ' + entry.state +
          ' · ' + entry.kind + ' · utt ' + entry.utterance_id.slice(0, 16) +
          (entry.coalesce_group ? ' · coalesce=' + entry.coalesce_group : '') +
          (entry.cancel_group ? ' · cancel=' + entry.cancel_group : '');
        row.appendChild(label);
        const rowButtons = document.createElement('div');
        rowButtons.className = 'row';
        if (entry.state === 'queued' || entry.state === 'active') {
          const cancel = document.createElement('button');
          cancel.textContent = 'Cancel entry';
          cancel.onclick = () => command({ command: 'queue_cancel_entry', entry_id: entry.entry_id, reason: 'debug ui' })
            .then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
          rowButtons.appendChild(cancel);
        }
        row.appendChild(rowButtons);
        queueBox.appendChild(row);
      }
    }

    uttBox.innerHTML = '';
    if (!view.recent_utterances || !view.recent_utterances.length) {
      uttBox.innerHTML = '<span class="muted">No utterances in this session yet.</span>';
      return;
    }
    for (const uv of view.recent_utterances) {
      const u = uv.utterance;
      const item = document.createElement('div');
      item.className = 'item';
      const head = document.createElement('div');
      head.className = 'row';
      const title = document.createElement('strong');
      title.textContent = u.utterance_id;
      head.appendChild(title);
      const pill = document.createElement('span');
      pill.className = 'pill';
      pill.textContent = u.status;
      head.appendChild(pill);
      const meta = document.createElement('span');
      meta.className = 'muted';
      meta.textContent = (u.duration_ms !== undefined && u.duration_ms !== null ? u.duration_ms + ' ms · ' : '') +
        (u.sample_rate ? u.sample_rate + ' Hz · ' : '') + (u.channels ? u.channels + ' ch' : '') +
        (u.audio_sha256 ? ' · sha ' + u.audio_sha256.slice(0, 12) : '');
      head.appendChild(meta);
      item.appendChild(head);
      const transcript = document.createElement('div');
      transcript.className = 'transcript';
      transcript.textContent = uv.selected_text !== null && uv.selected_text !== undefined
        ? uv.selected_text : '(no selected transcript)';
      item.appendChild(transcript);
      const buttons = document.createElement('div');
      buttons.className = 'row';
      const quality = document.createElement('button');
      quality.textContent = 'Quality ASR (quality-asr)';
      quality.onclick = () => command({ command: 'transcript_quality', utterance_id: u.utterance_id })
        .catch((e) => showError(e.message));
      buttons.appendChild(quality);
      item.appendChild(buttons);
      for (const rev of (uv.revisions || [])) {
        const revRow = document.createElement('div');
        revRow.className = 'rev' + (rev.revision_id === u.selected_revision_id ? ' selected' : '');
        const kind = document.createElement('span');
        kind.className = 'pill';
        kind.textContent = rev.kind;
        revRow.appendChild(kind);
        const text = document.createElement('span');
        text.textContent = rev.text;
        revRow.appendChild(text);
        const select = document.createElement('button');
        select.textContent = rev.revision_id === u.selected_revision_id ? 'selected' : 'Select';
        select.disabled = rev.revision_id === u.selected_revision_id;
        select.onclick = () => command({
          command: 'transcript_select',
          utterance_id: u.utterance_id,
          revision_id: rev.revision_id,
        }).then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
        revRow.appendChild(select);
        item.appendChild(revRow);
      }
      uttBox.appendChild(item);
    }
  }

  function renderEvents() {
    const box = $('events-list');
    box.innerHTML = '';
    if (!state.events.length) {
      box.innerHTML = '<span class="muted">No events yet.</span>';
      return;
    }
    for (const event of state.events.slice(-60)) {
      const div = document.createElement('div');
      div.className = 'item';
      div.textContent = '#' + event.rev + ' ' + event.type + ' ' + JSON.stringify(event.data || {});
      box.appendChild(div);
    }
  }

  function updateCaptureUi() {
    const active = !!state.captureUtteranceId || !!(state.capture);
    $('listen-stop').disabled = !state.capture;
    $('capture-abort').disabled = !active;
    if (state.capture) {
      $('capture-status').textContent = 'Capturing utterance ' + state.captureUtteranceId + ' (' + state.capture.bytes + ' bytes)';
    } else if (state.captureUtteranceId) {
      $('capture-status').textContent = 'Finalizing utterance ' + state.captureUtteranceId;
    } else {
      $('capture-status').textContent = state.view && state.view.active_capture
        ? 'Active capture: ' + state.view.active_capture.utterance_id
        : 'Idle';
    }
  }

  function floatToPcm16Base64(samples, inputRate, targetRate) {
    // Linear resample to 16 kHz mono and PCM16LE, base64-encode.
    const ratio = inputRate / targetRate;
    const outFrames = Math.max(0, Math.floor(samples.length / ratio));
    const bytes = new Uint8Array(outFrames * 2);
    const view = new DataView(bytes.buffer);
    for (let i = 0; i < outFrames; i++) {
      const srcIdx = i * ratio;
      const i0 = Math.floor(srcIdx);
      const i1 = Math.min(samples.length - 1, i0 + 1);
      const frac = srcIdx - i0;
      const s = Math.max(-1, Math.min(1, samples[i0] * (1 - frac) + samples[i1] * frac));
      view.setInt16(i * 2, s < 0 ? s * 0x8000 : s * 0x7fff, true);
    }
    let binary = '';
    for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
    return btoa(binary);
  }

  function stopCaptureHardware() {
    if (state.processor) { try { state.processor.disconnect(); } catch (_) {} state.processor = null; }
    if (state.mediaStream) {
      for (const track of state.mediaStream.getTracks()) { try { track.stop(); } catch (_) {} }
      state.mediaStream = null;
    }
    if (state.audioCtx) { try { state.audioCtx.close(); } catch (_) {} state.audioCtx = null; }
  }

  async function startCapture() {
    if (!state.view) { showError('Attach to a session before capturing'); return; }
    if (state.capture) return;
    showError('');
    try {
      if (navigator.mediaDevices && navigator.mediaDevices.getUserMedia) {
        const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        const ctx = new AudioCtx();
        const source = ctx.createMediaStreamSource(stream);
        const processor = ctx.createScriptProcessor(4096, 1, 1);
        const targetRate = 16000;
        const res = await command({ command: 'capture_begin', surface_id: SURFACE_ID, sample_rate: targetRate, channels: 1 });
        state.audioCtx = ctx;
        state.mediaStream = stream;
        state.processor = processor;
        state.capture = { bytes: 0, pending: 0 };
        state.captureUtteranceId = res.utterance_id;
        updateCaptureUi();
        processor.onaudioprocess = (evt) => {
          if (!state.capture || !state.captureUtteranceId) return;
          const input = evt.inputBuffer.getChannelData(0);
          const chunk = new Float32Array(input.length);
          chunk.set(input);
          const b64 = floatToPcm16Base64(chunk, ctx.sampleRate, targetRate);
          if (!b64) return;
          state.capture.bytes += Math.floor(chunk.length * 2 * targetRate / ctx.sampleRate);
          state.capture.pending += 1;
          command({
            command: 'capture_append',
            utterance_id: state.captureUtteranceId,
            pcm_base64: b64,
          }).catch((e) => { showError(e.message); }).finally(() => {
            if (state.capture) state.capture.pending -= 1;
            updateCaptureUi();
          });
        };
        source.connect(processor);
        processor.connect(ctx.destination);
        state.capture.source = source;
      } else {
        showError('getUserMedia unavailable; use WAV upload');
      }
    } catch (e) {
      stopCaptureHardware();
      state.capture = null;
      state.captureUtteranceId = null;
      updateCaptureUi();
      showError(e.message);
    }
  }

  async function stopCapture() {
    if (!state.capture || !state.captureUtteranceId) return;
    const utteranceId = state.captureUtteranceId;
    const pending = state.capture.pending || 0;
    stopCaptureHardware();
    state.capture = null;
    // Wait briefly for in-flight append commands to settle before commit.
    let waited = 0;
    while (pending > 0 && waited < 20) {
      await new Promise((r) => setTimeout(r, 50));
      waited += 1;
    }
    try {
      await command({ command: 'capture_commit', utterance_id: utteranceId });
      state.captureUtteranceId = null;
      updateCaptureUi();
    } catch (e) {
      showError(e.message);
      state.captureUtteranceId = null;
      updateCaptureUi();
    }
  }

  function abortCapture() {
    const utteranceId = state.captureUtteranceId || (state.view && state.view.active_capture && state.view.active_capture.utterance_id);
    stopCaptureHardware();
    state.capture = null;
    state.captureUtteranceId = null;
    updateCaptureUi();
    if (!utteranceId) { showError('No active capture to abort'); return; }
    command({ command: 'capture_abort', utterance_id: utteranceId, reason: 'debug ui' })
      .then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
  }

  function uploadWav() {
    const file = $('wav-file').files[0];
    if (!file) { showError('Choose a WAV file first'); return; }
    if (!state.view) { showError('Attach to a session before uploading'); return; }
    const reader = new FileReader();
    reader.onload = () => {
      const bytes = new Uint8Array(reader.result);
      let binary = '';
      for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
      const b64 = btoa(binary);
      command({ command: 'capture_upload', surface_id: SURFACE_ID, audio_base64: b64, media_type: 'audio/wav' })
        .then(() => { $('wav-file').value = ''; })
        .catch((e) => showError(e.message));
    };
    reader.readAsArrayBuffer(file);
  }

  function bindSurface() {
    if (!state.view) { showError('Attach to a session first'); return; }
    command({
      command: 'surface_bind',
      surface_id: SURFACE_ID,
      modality: 'utturn',
      owner_agent: 'gabby-web-ui',
      session_id: state.view.session_id,
    }).then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
  }

  $('create-persona').onclick = () => {
    const id = $('new-persona-id').value.trim();
    if (!id) { showError('Persona id required'); return; }
    command({
      command: 'persona_create',
      persona_id: id,
      display_name: $('new-persona-name').value.trim() || null,
      defaults: {},
    }).then(() => {
      $('new-persona-id').value = '';
      $('new-persona-name').value = '';
      refreshPersonas();
    }).catch((e) => showError(e.message));
  };
  $('create-session').onclick = () => {
    if (!state.selectedPersona) { showError('Select a persona first'); return; }
    const id = $('new-session-id').value.trim();
    if (!id) { showError('Session id required'); return; }
    command({
      command: 'session_create',
      persona_id: state.selectedPersona,
      session_id: id,
      display_name: $('new-session-name').value.trim() || id,
    }).then(() => {
      $('new-session-id').value = '';
      $('new-session-name').value = '';
      return command({ command: 'session_list', persona_id: state.selectedPersona });
    }).then((list) => {
      state.sessions = list || [];
      renderSessions();
      return attachSession(id);
    }).catch((e) => showError(e.message));
  };
  $('refresh').onclick = () => refreshSnapshotAndSessions();
  $('bind-surface').onclick = bindSurface;
  $('listen-start').onclick = startCapture;
  $('listen-stop').onclick = stopCapture;
  $('capture-abort').onclick = abortCapture;
  $('upload-wav').onclick = uploadWav;
  $('queue-coalesce').onclick = () => {
    const group = $('coalesce-group').value.trim();
    if (!group) { showError('Coalesce group required'); return; }
    command({ command: 'queue_coalesce', coalesce_group: group, reason: 'debug ui' })
      .then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
  };
  $('queue-cancel-group').onclick = () => {
    const group = $('cancel-group').value.trim();
    if (!group) { showError('Cancel group required'); return; }
    command({ command: 'queue_cancel_group', cancel_group: group, reason: 'debug ui' })
      .then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
  };
  $('queue-activate').onclick = () => {
    command({ command: 'queue_activate' })
      .then(refreshSnapshotAndSessions).catch((e) => showError(e.message));
  };

  connect();
})();
