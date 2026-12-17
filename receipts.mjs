import { createHash, randomUUID } from 'node:crypto'
import { closeSync, mkdirSync, openSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'

const ttl = 30 * 86400_000
const hash = value => createHash('sha256').update(JSON.stringify(value)).digest('hex')
const validKey = value => typeof value === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(value)

// No payloads, titles, model settings or raw retry keys in this index. A durable
// unknown reservation precedes every side effect: ambiguity must not cause a resend.
export function createReceipts(dir, now = Date.now) {
  let db, closed = false
  function open() {
    if (closed) throw new Error('Session link has been unloaded.')
    if (db) return db
    let file = ':memory:'
    if (dir) {
      mkdirSync(dir, { recursive: true, mode: 0o700 })
      file = join(dir, 'receipts.sqlite')
      closeSync(openSync(file, 'a', 0o600))
    }
    const store = new DatabaseSync(file)
    try {
      store.exec(`PRAGMA busy_timeout=1000;
        CREATE TABLE IF NOT EXISTS receipts (
          id TEXT PRIMARY KEY, sender TEXT NOT NULL, recipient TEXT, kind TEXT NOT NULL,
          retry TEXT, fingerprint TEXT NOT NULL, created INTEGER NOT NULL,
          status TEXT NOT NULL DEFAULT 'unknown', checkpoint TEXT, wake INTEGER,
          reply_to TEXT, result TEXT, UNIQUE(sender, kind, retry));
        CREATE INDEX IF NOT EXISTS receipts_age ON receipts(created);
        CREATE INDEX IF NOT EXISTS receipts_reply ON receipts(reply_to);
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS message_types (
          message_id TEXT PRIMARY KEY REFERENCES receipts(id) ON DELETE CASCADE,
          type TEXT NOT NULL, root_id TEXT);
        CREATE TABLE IF NOT EXISTS reply_refs (
          ref INTEGER PRIMARY KEY AUTOINCREMENT,
          message_id TEXT NOT NULL UNIQUE REFERENCES receipts(id) ON DELETE CASCADE);`)
      db = store
      return db
    } catch (e) { store.close(); throw e }
  }
  function prior(sender, kind, args) {
    if (args.idempotencyKey === undefined) return undefined
    if (!validKey(args.idempotencyKey)) throw new Error('Use an idempotencyKey of 1–128 ASCII letters, digits, dot, colon, underscore or hyphen.')
    const row = open().prepare('SELECT * FROM receipts WHERE sender=? AND kind=? AND retry=? AND created>?').get(sender, kind, hash(args.idempotencyKey), now() - ttl)
    if (!row) return undefined
    if (row.fingerprint !== fingerprint(args)) throw new Error('This idempotencyKey was used with different arguments; check the original request.')
    return { ...view(row), replayed: true, ...(kind === 'spawn' && { title: args.title.trim() }) }
  }
  const fingerprint = args => hash(Object.keys(args).sort().filter(k => args[k] !== undefined).map(k => [k, args[k]]))
  function view(row) {
    return { messageId: row.id, status: row.status,
      ...(row.recipient && (row.kind === 'spawn' ? { sessionId: row.recipient } : { to: row.recipient })),
      ...(row.checkpoint && { checkpoint: row.checkpoint }), ...(row.wake !== null && { wakeRequested: !!row.wake }),
      ...(row.status === 'unknown' && { note: 'In progress or delivery unknown; do not repeat with a different key.' }) }
  }
  function reserve(sender, kind, args) {
    const store = open()
    store.exec('BEGIN IMMEDIATE')
    try {
      store.prepare('DELETE FROM receipts WHERE created<=?').run(now() - ttl)
      const cached = prior(sender, kind, args)
      if (cached) { store.exec('COMMIT'); return cached }
      if (args.replyTo !== undefined) {
        const original = store.prepare("SELECT id FROM receipts WHERE id=? AND sender=? AND recipient=? AND reply_to IS NULL AND status!='created'").get(args.replyTo, args.to, sender)
        if (!original) throw new Error('Cannot report on this message: use an original messageId sent to you by the destination within 30 days.')
      }
      const messageId = randomUUID()
      store.prepare('INSERT INTO receipts(id,sender,recipient,kind,retry,fingerprint,created,reply_to,result) VALUES(?,?,?,?,?,?,?,?,?)')
        .run(messageId, sender, args.to ?? null, kind, args.idempotencyKey === undefined ? null : hash(args.idempotencyKey), fingerprint(args), now(), args.replyTo ?? null, args.result ?? null)
      if (kind === 'relay' && args.replyTo === undefined) {
        store.prepare('INSERT INTO message_types(message_id,type,root_id) VALUES(?,?,?)')
          .run(messageId, args.task ? 'task' : args.clarificationOf ? 'clarification' : 'message', args.rootId ?? null)
      }
      // Never reuse a number after expiry, even when the receipts table empties.
      const ref = args.replyTo === undefined
        ? store.prepare('INSERT INTO reply_refs(message_id) VALUES(?)').run(messageId).lastInsertRowid
        : undefined
      store.exec('COMMIT')
      return { messageId, ref }
    } catch (e) { store.exec('ROLLBACK'); throw e }
  }
  function finish(receipt) {
    try {
      open().prepare('UPDATE receipts SET recipient=coalesce(?,recipient), status=?, checkpoint=?, wake=? WHERE id=?')
        .run(receipt.sessionId ?? null, receipt.status, receipt.checkpoint ?? null, receipt.wakeRequested === undefined ? null : Number(receipt.wakeRequested), receipt.messageId)
    } catch { return { ...receipt, note: 'Receipt update failed; delivery may have happened. Do not resend.' } }
    return receipt
  }
  function status(sender, messageId) {
    const store = open()
    const row = store.prepare('SELECT * FROM receipts WHERE id=? AND sender=? AND created>?').get(messageId, sender, now() - ttl)
    if (!row) throw new Error('No recent outgoing message with this id.')
    // A flush failure does not undo queuing. A mere turn ending, a plain reply,
    // or text claiming completion is never evidence of an explicit task report.
    const report = store.prepare(`SELECT id,result FROM receipts WHERE reply_to=? AND sender=? AND recipient=? AND status='queued'
      ORDER BY (result='completed') DESC, rowid DESC LIMIT 1`).get(messageId, row.recipient, sender)
    return { ...view(row), ...(report && { result: report.result, reportMessageId: report.id }) }
  }
  function incoming(recipient, message) {
    const numeric = Number.isSafeInteger(message) && message > 0
    if (!numeric && !(typeof message === 'string' && /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(message))) {
      throw new Error('Use the integer replyRef from the host header or the exact original messageId.')
    }
    const row = open().prepare(`SELECT id,sender,reply_to,type,coalesce(root_id,id) AS rootId,
      (SELECT ref FROM reply_refs WHERE message_id=coalesce(root_id,id)) AS rootRef
      FROM receipts LEFT JOIN message_types ON message_id=id
      WHERE recipient=? AND created>? AND status!='created' AND id=${numeric ? '(SELECT message_id FROM reply_refs WHERE ref=?)' : '?'}`)
      .get(recipient, now() - ttl, message)
    if (!row) throw new Error('No matching original messageId for this session within 30 days. Check list_pending_replies; never guess a ref.')
    if (row.reply_to) throw new Error('This is a report, not an original messageId. Do not acknowledge it. Use list_pending_replies for your own tasks.')
    return row
  }
  // Only backfill an admitted legacy message when its pending entry is shown.
  function ensureRef(id) {
    const store = open()
    store.prepare('INSERT INTO reply_refs(message_id) VALUES(?) ON CONFLICT(message_id) DO NOTHING').run(id)
    return store.prepare('SELECT ref FROM reply_refs WHERE message_id=?').get(id).ref
  }
  function pending(recipient, includeMessages) {
    return open().prepare(`SELECT r.id,r.sender,r.created,f.ref,
      (SELECT p.id FROM receipts p WHERE p.reply_to=r.id AND p.status='unknown' ORDER BY p.rowid DESC LIMIT 1) AS uncertain,
      CASE WHEN r.kind='spawn' THEN 'task' ELSE coalesce(t.type,'legacy') END AS category
      FROM receipts r LEFT JOIN message_types t ON t.message_id=r.id LEFT JOIN reply_refs f ON f.message_id=r.id
      WHERE r.recipient=? AND r.created>? AND r.reply_to IS NULL AND r.status IN ('queued','started')
        AND (r.kind='spawn' OR t.type='task' OR (? AND coalesce(t.type,'legacy')!='clarification'))
        AND NOT EXISTS (SELECT 1 FROM receipts p WHERE p.reply_to=r.id AND p.status='queued')
      ORDER BY r.created DESC,r.rowid DESC`).all(recipient, now() - ttl, Number(includeMessages))
  }
  function tasks(self, direction, peer, status) {
    const inbound = direction === 'incoming'
    // Scope to the caller before filtering by peer. As in status(), a confirmed
    // completion supersedes blocked reports; an unknown send is not a result.
    return open().prepare(`SELECT r.id,r.sender,r.recipient,r.kind,r.created,r.status,
        p.id AS report,p.result,f.ref,
        (SELECT u.id FROM receipts u WHERE u.reply_to=r.id AND u.status='unknown'
          AND u.sender=r.recipient AND u.recipient=r.sender ORDER BY u.rowid DESC LIMIT 1) AS uncertain
      FROM receipts r
      LEFT JOIN reply_refs f ON f.message_id=r.id
      LEFT JOIN receipts p ON p.id=(SELECT q.id FROM receipts q
        WHERE q.reply_to=r.id AND q.sender=r.recipient AND q.recipient=r.sender AND q.status='queued'
        ORDER BY (q.result='completed') DESC,q.rowid DESC LIMIT 1)
      WHERE r.${inbound ? 'recipient' : 'sender'}=? AND r.created>? AND r.reply_to IS NULL
        AND (? IS NULL OR r.${inbound ? 'sender' : 'recipient'}=?)
        AND ((r.kind='spawn' AND r.status='started') OR (r.kind='relay' AND r.status='queued'
          AND EXISTS (SELECT 1 FROM message_types WHERE message_id=r.id AND type='task')))
        AND (? IS NULL OR coalesce(p.result,'pending')=?)
      ORDER BY r.created DESC,r.rowid DESC`)
      .all(self, now() - ttl, peer ?? null, peer ?? null, status ?? null, status ?? null)
  }
  return { prior, reserve, finish, status, incoming, pending, tasks, ensureRef, close() { closed = true; db?.close(); db = undefined } }
}
