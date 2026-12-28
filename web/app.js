// Gabby debug-quality web UI. Uses ONLY the public protocol:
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
    lastFinal: null,
    cues: [],
    earcons: [],
    feedbackCatalog: [],
    contextStats: null,
    muted: false,
    playbacks: new Map(),
  };

  const $ = (id) => document.getElementById(id);

  function showError(message) {
    $('error').textContent = message || '';
  }

  function appendRaw(direction, payload) {
    state.rawLog.push(direction + ' ' + JSON.stringify(payload));
    if (state.rawLog.length > 300) state.rawLog.shift();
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
      if (state.events.length > 300) state.events.shift();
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
      if (state.events.length > 300) state.events = state.events.slice(-300);
      if (msg.gap) showError('Attach gap: snapshot is fresh; some history was not replayed');
      renderAll();
      refreshCatalog();
      refreshStats();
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
    switch (event.type) {
      case 'response.final':
        state.lastFinal = event.data;
        renderFinal();
        break;
      case 'feedback.cue':
        state.cues.push(event.data);
        if (state.cues.length > 30) state.cues.shift();
        renderCues();
        if (event.data.earcon_id) playEarcon(event.data.earcon_id);
        break;
      case 'earcon.play':
        playEarcon(event.data.id);
        break;
      case 'playback.started':
        handlePlaybackStarted(event.data);
        break;
      case 'playback.audio':
        handlePlaybackAudio(event.data);
        break;
      case 'playback.finished':
        handlePlaybackEnded(event.data, 'finished');
        break;
      case 'playback.interrupted':
        handlePlaybackEnded(event.data, 'interrupted');
        break;
      case 'playback.failed':
        handlePlaybackEnded(event.data, 'failed: ' + (event.data.error || ''));
        showError('TTS playback failed: ' + (event.data.error || 'unknown error'));
        break;
      case 'session.switch_applied':
        if (state.view && event.session_id === state.view.session_id) {
          const target = event.data.to_session_id;
          attachNewSession(state.selectedPersona, target).catch((e) => showError(e.message));
        }
        break;
      case 'session.switch_failed':
        showError('session switch failed: ' + (event.data.error || 'unknown error'));
        break;
      case 'barge_in.failed':
        showError('barge-in failed: ' + (event.data.reason || event.data.error || 'unknown'));
        break;
      case 'barge_in.cancelled':
        showError('barge-in cancelled: ' + (event.data.reason || 'cancelled'));
        break;
      default:
        break;
    }
    const refreshTypes = [
      'turn.phase', 'turn.completed', 'turn.failed', 'turn.cancelled', 'response.final',
      'context.committed', 'context.rebuilt', 'context.rebuilding', 'checkpoint.pinned',
      'session.switch_requested', 'session.switch_applied', 'session.switch_failed',
      'surface.switched', 'surface.bound', 'feedback.cue',
      'barge_in.requested', 'barge_in.started', 'barge_in.recorded', 'barge_in.cancelled',
      'barge_in.failed', 'interrupt.requested', 'turn.cancel_requested', 'turn.cancel_scope',
      'context.budget', 'context.compaction.scheduled', 'context.compaction.started',
      'context.compaction.committed', 'context.compaction.failed',
      'transcript.revised', 'utterance.captured', 'utterance.queued', 'utterance.cancelled',
      'utterance.coalesced', 'utterance.completed', 'capture.started', 'capture.committed',
      'capture.aborted', 'capture.timeout', 'capture.disconnected', 'capture.failed',
      'asr.completed', 'asr.failed', 'asr.cancelled', 'tool.started', 'tool.finished',
    ];
    if (refreshTypes.includes(event.type) && state.view && event.session_id === state.view.session_id) {
      scheduleSnapshot();
      if (event.type.startsWith('context.') || event.type === 'checkpoint.pinned') scheduleStats();
    }
  }

  // ---- Local playback (TTS PCM chunks + typed earcons) ----

  function ensureAudio() {
    if (state.muted) return null;
    if (!state.audioCtx) {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (!AudioCtx) return null;
      state.audioCtx = new AudioCtx();
    }
    if (state.audioCtx.state === 'suspended') {
      state.audioCtx.resume().catch(() => {});
    }
    return state.audioCtx;
  }

  function pcm16Base64ToFloat32(b64) {
    const binary = atob(b64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    const frameCount = Math.floor(bytes.length / 2);
    const out = new Float32Array(frameCount);
    const view = new DataView(bytes.buffer);
    for (let i = 0; i < frameCount; i++) {
      out[i] = view.getInt16(i * 2, true) / 32768;
    }
    return out;
  }

  function handlePlaybackStarted(data) {
    state.playbacks.set(data.playback_id, {
      kind: data.kind,
      nextTime: 0,
      sources: [],
      frames: 0,
      sampleRate: data.sample_rate || 24000,
      cueId: data.cue_id || null,
      turnId: data.turn_id || null,
    });
    updatePlaybackUi('playing (' + (data.kind || 'audio') + ', ' + (data.voice && data.voice.id ? data.voice.id : 'voice') + ')');
  }

  function handlePlaybackAudio(data) {
    const pb = state.playbacks.get(data.playback_id);
    if (!pb) return;
    const ctx = ensureAudio();
    const samples = pcm16Base64ToFloat32(data.pcm_base64 || '');
    pb.frames += samples.length;
    if (!ctx || !samples.length) return;
    const rate = data.sample_rate || pb.sampleRate || 24000;
    const buffer = ctx.createBuffer(1, samples.length, rate);
    buffer.getChannelData(0).set(samples);
    const src = ctx.createBufferSource();
    src.buffer = buffer;
    src.connect(ctx.destination);
    const now = ctx.currentTime;
    if (pb.nextTime < now + 0.02) pb.nextTime = now + 0.02;
    try {
      src.start(pb.nextTime);
      pb.nextTime += samples.length / rate;
    } catch (_) {}
    pb.sources.push(src);
  }

  function handlePlaybackEnded(data, status) {
    const pb = state.playbacks.get(data.playback_id);
    if (pb && status !== 'finished') {
      for (const src of pb.sources) { try { src.stop(); } catch (_) {} }
    }
    state.playbacks.delete(data.playback_id);
    const detail = data.playback_id + ' · ' + (data.kind || '') + ' · ' + status +
      (data.frames !== undefined ? ' · frames ' + data.frames : '');
    updatePlaybackUi(detail);
  }

  function updatePlaybackUi(text) {
    $('playback-status').textContent = 'playback: ' + text;
    $('playback-detail').textContent = state.playbacks.size
      ? Array.from(state.playbacks.keys()).join(', ')
      : 'idle';
  }

  function playEarcon(id) {
    if (state.muted) return;
    const ctx = ensureAudio();
    if (!ctx) return;
    const tones = {
      ack: [660, 0.10],
      attention: [880, 0.16],
      done: [720, 0.14],
      error: [220, 0.22],
      listening: [440, 0.08],
      thinking: [520, 0.08],
    };
    const spec = tones[id] || [600, 0.10];
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = 'sine';
    osc.frequency.value = spec[0];
    const now = ctx.currentTime;
    gain.gain.setValueAtTime(0.0001, now);
    gain.gain.exponentialRampToValueAtTime(0.15, now + 0.01);
    gain.gain.exponentialRampToValueAtTime(0.0001, now + spec[1]);
    osc.connect(gain);
    gain.connect(ctx.destination);
    try {
      osc.start(now);
      osc.stop(now + spec[1] + 0.02);
    } catch (_) {}
  }

  // ---- Snapshot refresh & rendering ----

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

  let statsTimer = null;
  function scheduleStats() {
    if (statsTimer) return;
    statsTimer = setTimeout(() => {
      statsTimer = null;
      refreshStats();
    }, 120);
  }

  function refreshStats() {
    if (!state.view) return;
    command({ command: 'context_stats' }).then((stats) => {
      state.contextStats = stats;
      renderStats();
    }).catch(() => {});
  }

  function refreshCatalog() {
    command({ command: 'feedback_list' }).then((list) => {
      state.feedbackCatalog = list || [];
      renderCatalog();
    }).catch(() => {});
    command({ command: 'earcon_list' }).then((list) => {
      state.earcons = list || [];
      renderEarcons();
    }).catch(() => {});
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
      // Multiple-persona switching via the public Attach protocol: when the
      // selected persona differs from the attached session's persona, attach
      // to its first session (if any).
      if (state.sessions.length && (!state.view || state.view.persona_id !== personaId)) {
        attachSession(state.sessions[0].session_id);
      }
    }).catch((e) => showError(e.message));
  }

  function renderAll() {
    renderPersonas();
    renderSessions();
    renderView();
    renderEvents();
    renderFinal();
    renderCues();
    updateCaptureUi();
    renderStats();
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

  async function attachNewSession(personaId, sessionId) {
    const resp = await attach(personaId, sessionId);
    state.view = resp.view;
    state.selectedPersona = resp.view.persona_id;
    state.events = (resp.replay && resp.replay.length ? resp.replay.slice() : []).concat(resp.view.last_events || []);
    state.events.sort((a, b) => a.rev - b.rev);
    if (state.events.length > 300) state.events = state.events.slice(-300);
    await refreshSnapshotAndSessions();
    refreshCatalog();
    refreshStats();
  }

  async function attachSession(sessionId) {
    if (!state.selectedPersona) { showError('Select a persona first'); return; }
    try {
      if (state.view && state.view.persona_id !== state.selectedPersona) {
        // Switching personas uses a fresh public attach (replaces the lock).
        await attachNewSession(state.selectedPersona, sessionId);
        return;
      }
      if (state.view && state.view.session_id !== sessionId) {
        // Explicit public session.switch on the locked connection; if a turn
        // is active the server returns a pending switch and applies it at the
        // Idle boundary (the session.switch_applied event re-attaches here).
        const res = await command({ command: 'session_switch', session_id: sessionId, surface_id: SURFACE_ID });
        if (res && res.pending) {
          showError('Switch pending: waiting for current turn to finish (cancel turn first if desired)');
          return;
        }
        state.events = [];
        await refreshSnapshotAndSessions();
        return;
      }
      const resp = await attach(state.selectedPersona, sessionId);
      state.view = resp.view;
      await refreshSnapshotAndSessions();
      refreshCatalog();
      refreshStats();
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
    const turnStatus = $('turn-status');
    if (!view) {
      queueBox.innerHTML = '<span class="muted">Attach to a session.</span>';
      uttBox.innerHTML = '<span class="muted">No session attached.</span>';
      $('surface-status').textContent = '';
      turnStatus.textContent = 'idle';
      turnStatus.className = 'muted';
      $('turn-detail').textContent = 'No active turn.';
      $('cancel-turn').disabled = true;
      return;
    }
    const bound = (view.bindings || []).some((b) => b.surface_id === SURFACE_ID && b.bound_session_id === view.session_id);
    $('surface-status').textContent = bound ? 'web-debug bound to ' + view.session_id : 'web-debug not bound';

    if (view.active_turn) {
      const t = view.active_turn;
      turnStatus.textContent = 'turn ' + (t.session_state || t.phase);
      turnStatus.className = 'warn';
      $('turn-detail').textContent = 'turn ' + t.turn_id + ' · phase ' + t.phase + ' · step ' + t.step +
        (t.tool ? ' · tool ' + t.tool : '') + ' · utterance ' + t.utterance_id +
        (view.pending_switch ? ' · pending switch → ' + view.pending_switch : '') +
        (view.pending_barge_in ? ' · pending barge-in ' + view.pending_barge_in.barge_in_id : '');
      $('cancel-turn').disabled = false;
    } else {
      turnStatus.textContent = view.compaction ? 'compacting' : 'idle';
      turnStatus.className = 'ok';
      $('turn-detail').textContent = (view.pending_switch ? 'pending switch → ' + view.pending_switch : 'No active turn.') +
        (view.pending_barge_in ? ' · pending barge-in ' + view.pending_barge_in.barge_in_id : '');
      $('cancel-turn').disabled = true;
    }
    $('settings-summary').textContent = 'session metadata: ' + JSON.stringify(view.metadata || {});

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
        kind.textContent = rev.kind + (rev.metadata && rev.metadata.origin ? ' (' + rev.metadata.origin + ')' : '');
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

  function renderFinal() {
    const box = $('response-final');
    const f = state.lastFinal;
    if (!f) {
      box.className = 'response-text muted';
      box.textContent = 'No response yet.';
      return;
    }
    box.className = 'response-text';
    const outcome = f.outcome || {};
    const parts = [];
    if (outcome.kind === 'silence') {
      parts.push('SILENCE (no speech)' + (f.close_audio ? ' · close_audio' : ''));
    } else {
      parts.push(outcome.text || '');
      if (f.close_audio) parts.push('(close_audio)');
    }
    box.textContent = parts.join(' ');
    const meta = [];
    if (f.voice && f.voice.id) meta.push('voice=' + f.voice.id +
      (f.voice.speed !== undefined && f.voice.speed !== null ? ' speed=' + f.voice.speed : '') +
      (f.voice.instructions ? ' instructions="' + f.voice.instructions + '"' : ''));
    if (f.earcons && f.earcons.length) meta.push('earcons=' + f.earcons.join(','));
    if (f.feedback && f.feedback.length) meta.push('feedback=' + f.feedback.map((c) => c.cue_id).join(','));
    if (f.speech_plan) meta.push('speech_plan=' + f.speech_plan.alias);
    const detail = document.createElement('div');
    detail.className = 'muted';
    detail.textContent = 'turn ' + f.turn_id + ' · ' + meta.join(' · ');
    box.appendChild(detail);
  }

  function renderCues() {
    const box = $('cue-list');
    box.innerHTML = '';
    if (!state.cues.length) {
      box.innerHTML = '<span class="muted">No feedback cues yet.</span>';
      return;
    }
    for (const cue of state.cues.slice(-12).reverse()) {
      const div = document.createElement('div');
      div.className = 'cue';
      const label = (cue.display_text || cue.spoken_text || cue.cue_id) +
        (cue.earcon_id ? ' [earcon ' + cue.earcon_id + ']' : '');
      div.textContent = label + ' · ' + cue.cue_id + ' · channels=' + cue.channels + ' · source=' + cue.source +
        (cue.ephemeral ? ' · ephemeral' : '');
      box.appendChild(div);
    }
  }

  function renderCatalog() {
    const box = $('feedback-catalog');
    box.innerHTML = '';
    for (const cue of state.feedbackCatalog) {
      const div = document.createElement('div');
      div.className = 'item';
      div.textContent = cue.cue_id + ' · ' + cue.channels +
        ' · spoken="' + (cue.spoken_text || '') + '"' +
        ' · display="' + (cue.display_text || '') + '"' +
        (cue.earcon_id ? ' · earcon=' + cue.earcon_id : '') +
        (cue.builtin ? ' · builtin' : ' · persona');
      box.appendChild(div);
    }
    const select = $('cue-earcon');
    const current = select.value;
    select.innerHTML = '<option value="">(no earcon)</option>';
    for (const earcon of state.earcons) {
      const opt = document.createElement('option');
      opt.value = earcon.id;
      opt.textContent = earcon.id + ' — ' + earcon.label;
      select.appendChild(opt);
    }
    if (current) select.value = current;
  }

  function renderEarcons() {
    $('earcon-list').textContent = 'earcons: ' + state.earcons.map((e) => e.id + ' (' + e.label + ')').join(', ');
  }

  function renderStats() {
    const box = $('context-stats');
    const summary = $('context-summary');
    const view = state.view;
    if (view) {
      const compactionText = view.compaction
        ? (view.compaction.active
            ? 'active (' + view.compaction.kind + '/' + view.compaction.trigger + ')'
            : 'last ' + (view.compaction.status || 'ok') + ' (' + (view.compaction.kind || '') + '/' + (view.compaction.trigger || '') +
              ', ' + (view.compaction.pre_tokens ?? '?') + '→' + (view.compaction.post_tokens ?? '?') + ' tokens)')
        : 'idle';
      summary.textContent = 'context_rev ' + view.context_rev +
        ' · checkpoint ' + (view.loom_checkpoint || '(none)') +
        ' · last_context_tokens ' + (view.last_context_tokens === null || view.last_context_tokens === undefined ? '?' : view.last_context_tokens) +
        ' · compaction ' + compactionText;
      $('compaction-status').textContent = view.compaction && view.compaction.active
        ? 'compacting (non-cancellable)'
        : 'not compacting';
    } else {
      summary.textContent = '';
      $('compaction-status').textContent = '';
    }
    box.textContent = state.contextStats ? JSON.stringify(state.contextStats, null, 2) : '';
  }

  function renderEvents() {
    const box = $('events-list');
    box.innerHTML = '';
    if (!state.events.length) {
      box.innerHTML = '<span class="muted">No events yet.</span>';
      return;
    }
    for (const event of state.events.slice(-80).reverse()) {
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

  function sendTurnText() {
    if (!state.view) { showError('Attach to a session first'); return; }
    const text = $('turn-text').value.trim();
    if (!text) { showError('Turn text required'); return; }
    ensureAudio();
    command({ command: 'turn_text', text }).then(() => {
      $('turn-text').value = '';
      refreshSnapshotAndSessions();
    }).catch((e) => showError(e.message));
  }

  function applySessionSettings() {
    if (!state.view) { showError('Attach to a session first'); return; }
    const voice = {};
    const id = $('voice-id').value.trim();
    const instructions = $('voice-instructions').value.trim();
    const speedRaw = $('voice-speed').value.trim();
    const seedRaw = $('voice-seed').value.trim();
    if (id) voice.id = id;
    if (instructions) voice.instructions = instructions;
    if (speedRaw) {
      const speed = Number(speedRaw);
      if (!Number.isFinite(speed)) { showError('Voice speed must be a number'); return; }
      voice.speed = speed;
    }
    if (seedRaw) {
      if (!/^[0-9]+$/.test(seedRaw)) { showError('Voice seed must be an unsigned integer'); return; }
      voice.seed = Number(seedRaw);
    }
    const signal = {};
    const style = $('signal-style').value;
    if (style) signal.response_style = style;
    const maxRaw = $('signal-max-sentences').value.trim();
    if (maxRaw) {
      if (!/^[0-9]+$/.test(maxRaw)) { showError('max_sentences must be an integer'); return; }
      signal.max_sentences = Number(maxRaw);
    }
    const modality = $('signal-modality').value;
    if (modality) signal.response_modality = modality;
    if ($('signal-close-mic').checked) signal.close_mic = true;
    const payload = { command: 'session_settings' };
    if (Object.keys(voice).length) payload.voice = voice;
    if (Object.keys(signal).length) payload.turn_signal = signal;
    if (!payload.voice && !payload.turn_signal) { showError('Set a voice tweak or turn signal option first'); return; }
    command(payload).then((view) => {
      if (view && view.session_id) { state.view = view; renderAll(); }
    }).catch((e) => showError(e.message));
  }

  function clearSessionSettings() {
    if (!state.view) { showError('Attach to a session first'); return; }
    command({ command: 'session_settings', voice: null, turn_signal: null })
      .then((view) => {
        if (view && view.session_id) { state.view = view; renderAll(); }
      }).catch((e) => showError(e.message));
  }

  function saveCue() {
    const cueId = $('cue-id').value.trim();
    if (!cueId) { showError('Cue id required'); return; }
    const spoken = $('cue-spoken').value.trim();
    const display = $('cue-display').value.trim();
    const earcon = $('cue-earcon').value;
    if (!spoken && !display && !earcon) { showError('Cue needs spoken text, display text, or an earcon'); return; }
    const payload = {
      command: 'feedback_set',
      cue_id: cueId,
      channels: $('cue-channels').value,
    };
    if (spoken) payload.spoken_text = spoken;
    if (display) payload.display_text = display;
    if (earcon) payload.earcon_id = earcon;
    command(payload).then(() => {
      $('cue-id').value = '';
      $('cue-spoken').value = '';
      $('cue-display').value = '';
      refreshCatalog();
    }).catch((e) => showError(e.message));
  }

  function deleteCue() {
    const cueId = $('cue-id').value.trim();
    if (!cueId) { showError('Cue id required'); return; }
    command({ command: 'feedback_delete', cue_id: cueId })
      .then(() => refreshCatalog())
      .catch((e) => showError(e.message));
  }

  function forkSession() {
    if (!state.selectedPersona) { showError('Select a persona first'); return; }
    const source = $('fork-source-id').value.trim() || (state.view && state.view.session_id);
    const newId = $('fork-new-id').value.trim();
    if (!source || !newId) { showError('Source and new session ids required'); return; }
    const payload = {
      command: 'session_fork',
      persona_id: state.selectedPersona,
      source_session_id: source,
      new_session_id: newId,
    };
    const rev = $('fork-rev').value.trim();
    if (rev) payload.context_rev = Number(rev);
    command(payload).then((record) => {
      $('fork-new-id').value = '';
      $('fork-rev').value = '';
      return command({ command: 'session_list', persona_id: state.selectedPersona }).then((list) => {
        state.sessions = list || [];
        renderSessions();
        return record;
      });
    }).catch((e) => showError(e.message));
  }

  function bootstrapSession() {
    if (!state.selectedPersona) { showError('Select a persona first'); return; }
    const newId = $('bootstrap-new-id').value.trim();
    const summary = $('bootstrap-summary').value.trim();
    if (!newId || !summary) { showError('New session id and summary required'); return; }
    command({
      command: 'session_bootstrap',
      persona_id: state.selectedPersona,
      new_session_id: newId,
      seed_kind: 'context_blob',
      summary_text: summary,
    }).then(() => {
      $('bootstrap-new-id').value = '';
      $('bootstrap-summary').value = '';
      return command({ command: 'session_list', persona_id: state.selectedPersona });
    }).then((list) => {
      state.sessions = list || [];
      renderSessions();
    }).catch((e) => showError(e.message));
  }

  function fetchLogTail() {
    const limit = Number($('log-limit').value) || 50;
    command({ command: 'log_tail', limit }).then((res) => {
      const records = (res && res.records) || [];
      $('log-tail').textContent = records.map((r) => JSON.stringify(r)).join('\n');
    }).catch((e) => showError(e.message));
  }

  function triggerCompaction() {
    const mode = $('compact-mode').value || 'cooperative';
    command({ command: 'context_compact', mode })
      .then(() => { refreshSnapshotAndSessions(); refreshStats(); })
      .catch((e) => showError(e.message));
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
  $('fork-session').onclick = forkSession;
  $('bootstrap-session').onclick = bootstrapSession;
  $('bind-surface').onclick = bindSurface;
  $('listen-start').onclick = startCapture;
  $('listen-stop').onclick = stopCapture;
  $('capture-abort').onclick = abortCapture;
  $('upload-wav').onclick = uploadWav;
  $('send-turn-text').onclick = sendTurnText;
  $('turn-text').addEventListener('keydown', (e) => { if (e.key === 'Enter') sendTurnText(); });
  $('cancel-turn').onclick = () => {
    command({
      command: 'turn_cancel',
      reason: 'debug ui',
      cancel_queued_group: $('cancel-queued-group').checked,
    })
      .then(() => refreshSnapshotAndSessions())
      .catch((e) => showError(e.message));
  };
  $('interrupt-turn').onclick = () => {
    command({
      command: 'interrupt',
      reason: 'debug ui',
      cancel_queued_group: $('cancel-queued-group').checked,
    }).then((res) => {
      if (res && res.partial) {
        showError('Interrupt partial: ' + (res.reason || 'non-cancellable phase finished'));
      }
      refreshSnapshotAndSessions();
    }).catch((e) => showError(e.message));
  };
  $('barge-in-send').onclick = () => {
    if (!state.view) { showError('Attach to a session first'); return; }
    const text = $('barge-in-text').value.trim();
    if (!text) { showError('Barge-in text required'); return; }
    ensureAudio();
    command({
      command: 'barge_in',
      text,
      cancel_queued_group: $('cancel-queued-group').checked,
    }).then((res) => {
      $('barge-in-text').value = '';
      if (res && res.queued_after_commit) {
        showError('Barge-in queued after current committed turn (commit race: after_commit)');
      }
      refreshSnapshotAndSessions();
    }).catch((e) => showError(e.message));
  };
  $('barge-in-text').addEventListener('keydown', (e) => { if (e.key === 'Enter') $('barge-in-send').click(); });
  $('apply-settings').onclick = applySessionSettings;
  $('clear-settings').onclick = clearSessionSettings;
  $('playback-muted').onchange = (e) => {
    state.muted = e.target.checked;
    if (state.muted && state.audioCtx) {
      for (const pb of state.playbacks.values()) {
        for (const src of pb.sources) { try { src.stop(); } catch (_) {} }
        pb.sources = [];
      }
    }
  };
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
  $('save-cue').onclick = saveCue;
  $('delete-cue').onclick = deleteCue;
  $('refresh-cues').onclick = refreshCatalog;
  $('refresh-stats').onclick = refreshStats;
  $('compact-trigger').onclick = triggerCompaction;
  $('refresh-log').onclick = fetchLogTail;

  connect();
})();
