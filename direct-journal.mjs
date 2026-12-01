// CoS event positions are journal order; seq is the revision/stream cursor.
export function eventKey(event) {
  return event.kind === 'assistant_message' && event.messageId ? 'message:' + event.messageId
    : event.kind === 'user_message' && event.messageId ? 'user:' + event.messageId
    : event.kind === 'tool_call' && event.tool?.callId ? 'tool:' + event.tool.callId
    : event.turnId && ['turn_start', 'turn_end'].includes(event.kind) ? event.kind + ':' + event.turnId
    : event.kind + ':' + event.seq;
}

export class DirectJournal {
  events = new Map();
  add(events) {
    for (const event of events) {
      const key = eventKey(event);
      const old = this.events.get(key);
      if (!old || (event.seq ?? 0) >= (old.seq ?? 0)) this.events.set(key, event);
    }
  }
  match(input, outbox) {
    const all = [...this.events.values()];
    const user = all.find(e => e.kind === 'user_message' &&
      ((e.inputId === input.id && e.inputDelivery === 'confirmed') ||
        (outbox?.messageId && e.messageId === outbox.messageId)));
    if (!user) return {};
    return this.matchUser(user);
  }
  matchUser(user) {
    const all = [...this.events.values()];
    const starts = all.filter(e => e.kind === 'turn_start');
    // Position is authoritative when available, including when the start was recorded
    // before its user echo. Do not attach an unrelated later user message's turn.
    const nextUser = all.filter(e => e.kind === 'user_message' && e.position > user.position)
      .sort((a,b) => a.position - b.position)[0];
    let start = starts.find(e => e.turnId === user.turnId);
    if (!start && Number.isFinite(user.position)) {
      start = starts.filter(e => e.position >= user.position &&
        (!nextUser || e.position < nextUser.position)).sort((a,b) => a.position - b.position)[0];
    }
    if (!start && !Number.isFinite(user.position)) {
      const next = all.filter(e => e.kind === 'user_message' && e.time > user.time)
        .sort((a,b) => a.time-b.time)[0];
      start = starts.filter(e => e.time >= user.time && (!next || e.time < next.time))
        .sort((a,b) => a.time-b.time)[0];
    }
    // A user event may be revised to carry its own message ID as a synthetic
    // turn ID. The actual turn_start is authoritative in that case.
    const turnId = start?.turnId ?? (user.turnId !== user.messageId ? user.turnId : undefined);
    if (!turnId) return { user };
    const events = all.filter(e => e.turnId === turnId)
      .sort((a,b) => (a.position ?? a.seq ?? 0) - (b.position ?? b.seq ?? 0));
    const end = events.find(e => e.kind === 'turn_end');
    const finals = events.filter(e => e.kind === 'assistant_message' && e.final === true);
    return { user, turnId, events, end, answer: finals.length ? finals.map(e => e.message?.text ?? '').join('\n\n') : undefined };
  }
  // A CoS compaction may stop the active turn, write an internal handoff, then
  // continue it in a new browser conversation under the SAME logical session.
  // Pair only the adjacent internal handoff/resume messages with the same marker
  // and a recorded compact-and-resume event; never adopt another user's prompt.
  continuation(match) {
    const position = e => e.position ?? e.seq ?? 0;
    const all = [...this.events.values()].sort((a,b) => position(a)-position(b));
    const nextUser = after => all.find(e => e.kind === 'user_message' && position(e) > position(after));
    const marker = (e, kind) => !e?.inputId && typeof e?.message?.text === 'string'
      ? e.message.text.match(new RegExp('^\\s*\\[\\[CLF-' + kind + ':([^\\]\\r\\n]+)\\]\\]'))?.[1] : undefined;
    let current = match, compacting = false, pending = false;
    const seen = new Set();
    while (current.end?.outcome === 'stopped') {
      const handoff = nextUser(current.user);
      const token = marker(handoff, 'HANDOFF');
      if (!token || seen.has(token)) break;
      seen.add(token);
      const resume = nextUser(handoff);
      const recorded = all.find(e => e.kind === 'handoff' && e.reason === 'compact and resume' && position(e) > position(handoff) && (!resume || position(e) < position(resume)));
      if (resume && marker(resume, 'RESUME') !== token) break;
      if (!resume || !recorded) { compacting = pending = true; break; }
      current = this.matchUser(resume);
      compacting = true;
    }
    return { ...current, compacting, pending, continued: current !== match };
  }
}

// SSE frames can be split across network chunks. The wake callback only fires for
// valid journal events. Consumers also reconcile snapshots when the stream closes.
export async function consumeJournalStream(response, onEvent, signal) {
  if (!response.ok || !response.headers.get('content-type')?.includes('text/event-stream'))
    throw new Error('CoS event stream unavailable');
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let pending = '';
  try {
    while (!signal.aborted) {
      const { done, value } = await reader.read();
      if (done) break;
      pending += decoder.decode(value, { stream: true });
      let match;
      while ((match = /\r?\n\r?\n/.exec(pending))) {
        const frame = pending.slice(0, match.index);
        pending = pending.slice(match.index + match[0].length);
        const data = frame.split(/\r?\n/).filter(l => l.startsWith('data:')).map(l => l.slice(5).trimStart()).join('\n');
        if (!data) continue;
        let event;
        try { event = JSON.parse(data); } catch { continue; }
        if (typeof event?.kind === 'string') onEvent(event);
      }
    }
  } finally { await reader.cancel().catch(() => {}); }
}
