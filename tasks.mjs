// Walk the session-owned tail in bounded batches, stopping as soon as all
// requested messages have been admitted. Never read the inherited prefix.
async function scanAdmissions(session, pending, match) {
  const start = session.inheritedEventCount ?? 0
  for (let end = session.seq; end > start && pending.size; ) {
    const from = Math.max(start, end - 512)
    const events = await session.readEvents(from, end)
    for (const event of events) {
      if (event.type === 'user/message' && event.data.source?.kind === 'session-link') match(event.data)
    }
    end = from
  }
}

// Only the caller's own task envelope, never a peer reply or surrounding events.
function preview(message, recipient) {
  try {
    const body = message.content[0].text
    const envelope = JSON.parse(body.slice(body.indexOf('\n') + 1))
    if (envelope.from !== message.source.from || envelope.to !== recipient || envelope.messageId !== message.id || typeof envelope.text !== 'string') return
    return envelope.text.length > 160 ? envelope.text.slice(0, 159) + '…' : envelope.text
  } catch { /* No matching structured envelope. */ }
}

async function outgoingDelivery(items, sender, lookupAgent, includePreview) {
  const peers = new Map()
  for (const item of items) {
    if (!peers.has(item.sessionId)) peers.set(item.sessionId, new Map())
    peers.get(item.sessionId).set(item.messageId, item)
  }
  for (const [id, pending] of peers) {
    const target = lookupAgent(id)
    if (!target || target.id !== id) continue
    function mark(message, state) {
      const item = pending.get(message.id)
      if (item && message.source?.kind === 'session-link' && message.source.from === sender) {
        item.delivery = state
        if (includePreview) item.preview = preview(message, id)
        pending.delete(message.id)
      }
    }
    for (const queue of [target.inbox?.nextStep, target.inbox?.nextTurn]) {
      for (const message of queue ?? []) mark(message, 'queued')
    }
    if (!pending.size || !target.session?.readEvents) continue
    try { await scanAdmissions(target.session, pending, message => mark(message, 'consumed')) }
    catch { /* Unavailable peer history leaves unmatched delivery unknown. */ }
  }
}

export async function listSessionTasks(receipts, self, args, lookupAgent) {
  const { direction, sessionId, status, offset = 0, limit = 25, includePreview = false } = args
  if (Object.keys(args).some(key => !['direction', 'sessionId', 'status', 'offset', 'limit', 'includePreview'].includes(key))) throw new Error('Unknown task filter.')
  if (typeof includePreview !== 'boolean') throw new Error('includePreview must be boolean.')
  if (!['incoming', 'outgoing'].includes(direction)) throw new Error('Set direction to incoming or outgoing.')
  if (sessionId !== undefined && (typeof sessionId !== 'string' || !sessionId.trim())) throw new Error('Expected an exact peer sessionId.')
  if (status !== undefined && !['pending', 'completed', 'blocked'].includes(status)) throw new Error('Expected pending, completed or blocked status.')
  if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isInteger(limit) || limit < 1 || limit > 100) throw new Error('Invalid page: offset >= 0 and limit 1..100 required.')

  const inbound = direction === 'incoming'
  const previews = new Map()
  let rows = receipts.tasks(self.id, direction, sessionId, status)
  if (inbound && rows.length) {
    // Never expose an unadmitted task, even via counts or pagination.
    const pending = new Map(rows.map(row => [row.id, row.sender]))
    await scanAdmissions(self.session, pending, message => {
      if (pending.has(message.id) && pending.get(message.id) === message.source.from) {
        pending.delete(message.id)
        if (includePreview) previews.set(message.id, preview(message, self.id))
      }
    })
    rows = rows.filter(row => !pending.has(row.id))
  }
  const items = rows.slice(offset, offset + limit).map(row => ({
    messageId: row.id, sessionId: inbound ? row.sender : row.recipient,
    kind: row.kind, createdAt: new Date(row.created).toISOString(),
    status: row.result ?? 'pending', receiptStatus: row.status, delivery: inbound ? 'consumed' : 'unknown',
    ...(inbound && { replyRef: row.ref ?? receipts.ensureRef(row.id) }),
    ...(previews.get(row.id) && { preview: previews.get(row.id) }),
    ...(row.report && { reportMessageId: row.report }),
    ...(inbound && !row.report && row.uncertain && { uncertainReportId: row.uncertain }),
  }))
  if (!inbound && lookupAgent) await outgoingDelivery(items, self.id, lookupAgent, includePreview)
  return { items, total: rows.length, ...(offset + limit < rows.length && { nextOffset: offset + limit }) }
}
