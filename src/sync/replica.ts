/**
 * `SyncReplica` is one page-data replica (one tab / one client).
 *
 * Invariants enforced here:
 * 1. **Ordering** — sequenced deltas are applied strictly by contiguous
 *    `seq`. Messages arriving out of order are buffered and flushed in order;
 *    a late high seq never overwrites the current document early.
 * 2. **Idempotency** — every delta `id` is remembered; a repeated delivery is
 *    a no-op and can never apply the same increment twice ("duplicate row").
 * 3. **Gap reporting** — when the next expected seq is missing, the engine
 *    reports the exact missing ranges (`gapStatus()` / `on("gap")`) and keeps
 *    buffering instead of skipping ahead. `SyncHub.replayMissing` repairs it.
 * 4. **Durability** — document, cursor, seen ids, buffer and conflicts are
 *    write-through persisted to a {@link StorageLike}; `restore()` continues
 *    after a refresh.
 * 5. **Explicit conflicts** — concurrent deltas (each based on an older
 *    `baseSeq`) that touch overlapping paths are parked as `ConflictRecord`s
 *    and emitted, never silently overwritten. `resolveConflict` decides
 *    local / remote / custom and then drains the queue.
 * 6. **Legacy tolerance** — old wire strings decode via `decodeWire` and are
 *    deduplicated and applied on arrival through the same patch pipeline.
 */

import {
	decodeWire,
	formatPath,
	randomId,
	SyncProtocolError,
	type DecodedWire,
	type DeltaProposal,
	type PathSegment,
	type SyncEnvelope,
	type SyncPatch
} from "./protocol"
import {
	applyPatchesToDoc,
	findPathOverlap,
	getValueAtPath,
	valueWrittenAtPath
} from "./patch"
import {MemoryStorage, type StorageLike} from "./storage"

export interface GapRange {
	from: number
	to: number
}

export interface GapStatus {
	appliedSeq: number
	nextSeq: number
	highestSeq: number
	missingSeqs: number[]
	missingRanges: GapRange[]
	blocked: Array<{seq: number; conflictId: string}>
}

export interface ConflictCandidate {
	seq: number
	deltaId: string
	author: string
	path: PathSegment[]
}

export type ConflictChoice = "local" | "remote" | "custom"

export type ConflictResolution =
	| {choice: "local"; at: number}
	| {choice: "remote"; at: number}
	| {choice: "custom"; at: number; value: unknown}

export interface ConflictRecord {
	id: string
	deltaId: string
	seq: number
	baseSeq: number
	author: string
	pathSegments: PathSegment[]
	path: string
	overlapWith: ConflictCandidate
	incomingPatches: SyncPatch[]
	currentValue: unknown
	incomingValue: unknown
	status: "open" | "resolved-local" | "resolved-remote" | "resolved-custom"
	resolution?: ConflictResolution
	detectedAt: number
}

export type ReceiveResult =
	| {status: "applied"; seq: number; drained: number[]; envelope: SyncEnvelope}
	| {status: "buffered"; seq: number; gap: GapStatus}
	| {status: "duplicate"; id: string; seq?: number}
	| {status: "stale"; seq: number}
	| {status: "conflict"; conflict: ConflictRecord; drained: number[]}
	| {status: "legacy-applied"; id: string; generation: string}

export interface SyncReplicaEvents<T = unknown> {
	applied: {seq: number; envelope: SyncEnvelope; doc: T}
	buffered: {seq: number; gap: GapStatus}
	duplicate: {id: string; seq?: number}
	gap: GapStatus
	conflict: ConflictRecord
	"conflict-resolved": {
		conflict: ConflictRecord
		drained: number[]
		nextConflict: ConflictRecord | null
	}
	"legacy-applied": {id: string; generation: string; patches: SyncPatch[]}
	restored: {appliedSeq: number; openConflicts: number}
	error: {error: unknown; context: string}
}

export interface SyncReplicaOptions<T> {
	id?: string
	initialDoc?: T
	/** Persistence backend; defaults to an in-memory store (no durability). */
	storage?: StorageLike | null
	storageKey?: string
	/** Override the patch applier (e.g. Immer's `applyPatches`). */
	applyPatches?: (doc: T, patches: readonly SyncPatch[]) => T
	now?: () => number
	idFactory?: (prefix?: string) => string
	/** Write through to storage on every transition. Defaults to true. */
	autoPersist?: boolean
}

/**
 * Non-generic surface used by the hub and transports. Making the hub depend on
 * this interface (instead of `SyncReplica<unknown>`) keeps strongly typed
 * replicas such as `SyncReplica<PageData>` assignable.
 */
export interface SyncReplicaLike {
	readonly id: string
	receive(input: string | SyncEnvelope | Record<string, unknown>): ReceiveResult
	gapStatus(upTo?: number): GapStatus
}

interface PendingEntry {
	seq: number
	envelope: SyncEnvelope
	state: "waiting" | "conflict"
	conflictId?: string
}

interface LegacyRecord {
	id: string
	generation: string
	at: number
}

interface PersistedReplicaState {
	kind: typeof STORAGE_KIND
	format: number
	replicaId: string
	savedAt: number
	doc: unknown
	appliedSeq: number
	seenIds: string[]
	appliedLog: SyncEnvelope[]
	pending: PendingEntry[]
	conflicts: ConflictRecord[]
	legacyLog: LegacyRecord[]
}

const STORAGE_KIND = "page-sync-replica" as const
const STORAGE_FORMAT = 1

type EventHandler<Payload> = (payload: Payload) => void

class ReplicaEmitter {
	private readonly handlers = new Map<
		keyof SyncReplicaEvents,
		Set<EventHandler<unknown>>
	>()

	on<K extends keyof SyncReplicaEvents>(
		event: K,
		handler: EventHandler<SyncReplicaEvents[K]>
	): () => void {
		let set = this.handlers.get(event)
		if (!set) {
			set = new Set()
			this.handlers.set(event, set)
		}
		set.add(handler as EventHandler<unknown>)
		return () => this.off(event, handler)
	}

	off<K extends keyof SyncReplicaEvents>(
		event: K,
		handler: EventHandler<SyncReplicaEvents[K]>
	): void {
		this.handlers.get(event)?.delete(handler as EventHandler<unknown>)
	}

	emit<K extends keyof SyncReplicaEvents>(
		event: K,
		payload: SyncReplicaEvents[K]
	): void {
		this.handlers.get(event)?.forEach(handler => handler(payload))
	}
}

function compressRanges(seqs: number[]): GapRange[] {
	const ranges: GapRange[] = []
	for (const seq of [...seqs].sort((a, b) => a - b)) {
		const last = ranges[ranges.length - 1]
		if (last && last.to === seq - 1) {
			last.to = seq
		} else {
			ranges.push({from: seq, to: seq})
		}
	}
	return ranges
}

export class SyncReplica<T = unknown> implements SyncReplicaLike {
	readonly id: string
	doc: T
	/** Highest contiguous seq applied (or explicitly processed after resolution). */
	appliedSeq = 0
	readonly storage: StorageLike | null
	readonly storageKey: string
	readonly events = new ReplicaEmitter()

	private readonly seenIds = new Set<string>()
	/** Indexed by `seq - 1`; holes mark sequence positions processed without an applied delta. */
	private appliedLog: Array<SyncEnvelope | null> = []
	private readonly pending = new Map<number, PendingEntry>()
	private readonly conflictsById = new Map<string, ConflictRecord>()
	private readonly legacyLog: LegacyRecord[] = []
	private readonly applyPatchFn: (doc: T, patches: readonly SyncPatch[]) => T
	private readonly now: () => number
	private readonly idFactory: (prefix?: string) => string
	private readonly autoPersist: boolean

	constructor(options: SyncReplicaOptions<T> = {}) {
		this.id = options.id ?? randomId("replica")
		this.doc = (options.initialDoc ?? {}) as T
		this.storage =
			options.storage === undefined ? new MemoryStorage() : options.storage
		this.storageKey = options.storageKey ?? `page-sync:replica:${this.id}`
		this.applyPatchFn =
			options.applyPatches ??
			((doc, patches) => applyPatchesToDoc(doc, patches) as T)
		this.now = options.now ?? Date.now
		this.idFactory = options.idFactory ?? randomId
		this.autoPersist = options.autoPersist ?? true
	}

	on<K extends keyof SyncReplicaEvents>(
		event: K,
		handler: EventHandler<SyncReplicaEvents[K]>
	): () => void {
		return this.events.on(event, handler)
	}

	/** Build an unsequenced proposal from patches; the hub assigns `seq`. */
	createProposal(
		patches: readonly SyncPatch[],
		options: {id?: string; label?: string; author?: string} = {}
	): DeltaProposal {
		return {
			id: options.id ?? this.idFactory("delta"),
			author: options.author ?? this.id,
			baseSeq: this.appliedSeq,
			patches: patches.map(patch => ({...patch, path: [...patch.path]})),
			createdAt: this.now(),
			...(options.label !== undefined ? {label: options.label} : {})
		}
	}

	/** Ingest one wire string / envelope. Never applies past a gap. */
	receive(
		input: string | SyncEnvelope | Record<string, unknown>
	): ReceiveResult {
		let decoded: DecodedWire
		try {
			decoded = decodeWire(input)
		} catch (error) {
			this.events.emit("error", {error, context: "decode"})
			throw error
		}
		if (decoded.kind === "legacy") return this.receiveLegacy(decoded)
		return this.receiveSequenced(decoded.envelope)
	}

	private receiveSequenced(envelope: SyncEnvelope): ReceiveResult {
		if (typeof envelope.id !== "string" || envelope.id === "") {
			throw new SyncProtocolError("envelope is missing an id")
		}
		if (!Array.isArray(envelope.patches)) {
			throw new SyncProtocolError(
				`envelope ${envelope.id} has no patches array`
			)
		}

		if (this.seenIds.has(envelope.id)) {
			this.events.emit("duplicate", {id: envelope.id, seq: envelope.seq})
			return {status: "duplicate", id: envelope.id, seq: envelope.seq}
		}
		if (envelope.seq <= this.appliedSeq) {
			// A replay of an already covered position is idempotent.
			this.events.emit("duplicate", {id: envelope.id, seq: envelope.seq})
			return {status: "stale", seq: envelope.seq}
		}
		const sameSeq = this.pending.get(envelope.seq)
		if (sameSeq) {
			if (sameSeq.envelope.id === envelope.id) {
				this.events.emit("duplicate", {id: envelope.id, seq: envelope.seq})
				return {status: "duplicate", id: envelope.id, seq: envelope.seq}
			}
			throw new SyncProtocolError(
				`seq ${envelope.seq} reused by delta ${sameSeq.envelope.id} and ${envelope.id}`
			)
		}

		this.seenIds.add(envelope.id)
		this.pending.set(envelope.seq, {
			seq: envelope.seq,
			envelope,
			state: "waiting"
		})
		this.persistIfNeeded()

		if (envelope.seq === this.appliedSeq + 1) {
			const outcome = this.drainQueue()
			if (outcome.conflict) {
				return {
					status: "conflict",
					conflict: outcome.conflict,
					drained: outcome.drained
				}
			}
			const seq = outcome.drained[outcome.drained.length - 1] ?? this.appliedSeq
			const appliedEnvelope = this.appliedLog[seq - 1] ?? envelope
			return {
				status: "applied",
				seq,
				drained: outcome.drained,
				envelope: appliedEnvelope
			}
		}

		const gap = this.gapStatus()
		this.events.emit("gap", gap)
		this.events.emit("buffered", {seq: envelope.seq, gap})
		return {status: "buffered", seq: envelope.seq, gap}
	}

	private receiveLegacy(
		legacy: Extract<DecodedWire, {kind: "legacy"}>
	): ReceiveResult {
		if (this.seenIds.has(legacy.id)) {
			this.events.emit("duplicate", {id: legacy.id})
			return {status: "duplicate", id: legacy.id}
		}
		this.seenIds.add(legacy.id)
		try {
			this.doc = this.applyPatchFn(this.doc, legacy.patches)
		} catch (error) {
			this.events.emit("error", {error, context: "legacy-apply"})
			throw error
		}
		this.legacyLog.push({
			id: legacy.id,
			generation: legacy.generation,
			at: this.now()
		})
		this.persistIfNeeded()
		this.events.emit("legacy-applied", {
			id: legacy.id,
			generation: legacy.generation,
			patches: legacy.patches
		})
		return {
			status: "legacy-applied",
			id: legacy.id,
			generation: legacy.generation
		}
	}

	/** Apply consecutive ready deltas, parking the first conflict as a barrier. */
	private drainQueue(): {drained: number[]; conflict: ConflictRecord | null} {
		const drained: number[] = []
		for (;;) {
			const nextSeq = this.appliedSeq + 1
			const entry = this.pending.get(nextSeq)
			if (!entry) break
			const conflict = this.detectConflict(entry.envelope)
			if (conflict) {
				entry.state = "conflict"
				entry.conflictId = conflict.id
				this.conflictsById.set(conflict.id, conflict)
				this.persistIfNeeded()
				this.events.emit("conflict", conflict)
				return {drained, conflict}
			}
			this.applyEnvelope(entry.envelope)
			drained.push(entry.envelope.seq)
		}
		return {drained, conflict: null}
	}

	private applyEnvelope(envelope: SyncEnvelope): void {
		this.doc = this.applyPatchFn(this.doc, envelope.patches)
		this.appliedLog[envelope.seq - 1] = envelope
		this.appliedSeq = envelope.seq
		this.pending.delete(envelope.seq)
		this.persistIfNeeded()
		this.events.emit("applied", {seq: envelope.seq, envelope, doc: this.doc})
	}

	/**
	 * Conflict = the incoming delta was authored against `baseSeq`, and one of
	 * the deltas in `(baseSeq, seq)` that this replica has since applied
	 * touches an overlapping path. Ancestor deltas (`<= baseSeq`) are already
	 * incorporated in the author's base and never conflict.
	 */
	private detectConflict(envelope: SyncEnvelope): ConflictRecord | null {
		const concurrent = this.appliedLog.filter(
			(candidate): candidate is SyncEnvelope =>
				!!candidate &&
				candidate.seq > envelope.baseSeq &&
				candidate.seq < envelope.seq
		)
		for (const prior of concurrent) {
			const overlap = findPathOverlap(envelope.patches, prior.patches)
			if (!overlap) continue
			const current = getValueAtPath(this.doc, overlap.incomingPath)
			const incoming = valueWrittenAtPath(
				envelope.patches,
				overlap.incomingPath
			)
			return {
				id: `conflict:${envelope.id}`,
				deltaId: envelope.id,
				seq: envelope.seq,
				baseSeq: envelope.baseSeq,
				author: envelope.author,
				pathSegments: overlap.incomingPath,
				path: formatPath(overlap.incomingPath),
				overlapWith: {
					seq: prior.seq,
					deltaId: prior.id,
					author: prior.author,
					path: overlap.priorPath
				},
				incomingPatches: envelope.patches,
				currentValue: current.found ? current.value : undefined,
				incomingValue: incoming.found ? incoming.value : undefined,
				status: "open",
				detectedAt: this.now()
			}
		}
		return null
	}

	/** Explicitly resolve a parked conflict, then drain everything queued. */
	resolveConflict(
		conflictId: string,
		decision:
			| {choice: "local"}
			| {choice: "remote"}
			| {choice: "custom"; value: unknown}
	): {
		conflict: ConflictRecord
		drained: number[]
		nextConflict: ConflictRecord | null
	} {
		const record = this.conflictsById.get(conflictId)
		if (!record) throw new SyncProtocolError(`unknown conflict ${conflictId}`)
		if (record.status !== "open") {
			throw new SyncProtocolError(
				`conflict ${conflictId} already resolved as ${record.status}`
			)
		}
		const entry = this.pending.get(record.seq)
		if (!entry || entry.state !== "conflict") {
			throw new SyncProtocolError(`conflict ${conflictId} is not parked`)
		}
		const at = this.now()

		if (decision.choice === "local") {
			record.status = "resolved-local"
			record.resolution = {choice: "local", at}
			this.pending.delete(record.seq)
			this.appliedSeq = record.seq
		} else if (decision.choice === "remote") {
			record.status = "resolved-remote"
			record.resolution = {choice: "remote", at}
			this.pending.delete(record.seq)
			this.applyEnvelope(entry.envelope)
		} else {
			const customPatch: SyncPatch = {
				op: "replace",
				path: record.pathSegments,
				value: decision.value
			}
			const nextDoc = this.applyPatchFn(this.doc, [customPatch])
			record.status = "resolved-custom"
			record.resolution = {choice: "custom", at, value: decision.value}
			this.doc = nextDoc
			this.pending.delete(record.seq)
			this.appliedSeq = record.seq
		}

		this.persistIfNeeded()
		const outcome = this.drainQueue()
		this.persistIfNeeded()
		this.events.emit("conflict-resolved", {
			conflict: record,
			drained: outcome.drained,
			nextConflict: outcome.conflict
		})
		return {
			conflict: record,
			drained: outcome.drained,
			nextConflict: outcome.conflict
		}
	}

	/** Current gap/blocker report; missing ranges are exact seq intervals. */
	gapStatus(upTo?: number): GapStatus {
		let highest = this.appliedSeq
		for (const seq of this.pending.keys()) {
			if (seq > highest) highest = seq
		}
		for (const envelope of this.appliedLog) {
			if (envelope && envelope.seq > highest) highest = envelope.seq
		}
		const upper = upTo ?? highest
		const missingSeqs: number[] = []
		for (let seq = this.appliedSeq + 1; seq <= upper; seq++) {
			if (!this.pending.has(seq)) missingSeqs.push(seq)
		}
		const blocked = [...this.pending.values()]
			.filter(entry => entry.state === "conflict" && entry.conflictId)
			.map(entry => ({seq: entry.seq, conflictId: entry.conflictId as string}))
		return {
			appliedSeq: this.appliedSeq,
			nextSeq: this.appliedSeq + 1,
			highestSeq: highest,
			missingSeqs,
			missingRanges: compressRanges(missingSeqs),
			blocked
		}
	}

	missingRanges(upTo?: number): GapRange[] {
		return this.gapStatus(upTo).missingRanges
	}

	listConflicts(): ConflictRecord[] {
		return [...this.conflictsById.values()]
	}

	getConflict(conflictId: string): ConflictRecord | undefined {
		return this.conflictsById.get(conflictId)
	}

	/** Serialize the full replica state to the storage backend. */
	persist(): void {
		if (!this.storage) return
		const state: PersistedReplicaState = {
			kind: STORAGE_KIND,
			format: STORAGE_FORMAT,
			replicaId: this.id,
			savedAt: this.now(),
			doc: this.doc,
			appliedSeq: this.appliedSeq,
			seenIds: [...this.seenIds],
			appliedLog: this.appliedLog.filter((e): e is SyncEnvelope => !!e),
			pending: [...this.pending.values()],
			conflicts: [...this.conflictsById.values()],
			legacyLog: [...this.legacyLog]
		}
		this.storage.setItem(this.storageKey, JSON.stringify(state))
	}

	private persistIfNeeded(): void {
		if (this.autoPersist) {
			try {
				this.persist()
			} catch (error) {
				this.events.emit("error", {error, context: "persist"})
				throw error
			}
		}
	}

	/**
	 * Reload persisted state after a refresh / new tab session. Returns false
	 * when there is no stored state under `storageKey`.
	 */
	restore(): boolean {
		if (!this.storage) return false
		const raw = this.storage.getItem(this.storageKey)
		if (raw === null || raw === "") return false
		let state: PersistedReplicaState
		try {
			state = JSON.parse(raw) as PersistedReplicaState
		} catch (error) {
			throw new SyncProtocolError(
				`Corrupt persisted sync state at ${this.storageKey}: ${String(error)}`
			)
		}
		if (state.kind !== STORAGE_KIND) {
			throw new SyncProtocolError(
				`Storage key ${this.storageKey} holds "${String(state.kind)}", not sync replica state`
			)
		}
		this.doc = state.doc as T
		this.appliedSeq = state.appliedSeq ?? 0
		this.seenIds.clear()
		for (const id of state.seenIds ?? []) this.seenIds.add(id)
		this.appliedLog = []
		for (const envelope of state.appliedLog ?? []) {
			this.appliedLog[envelope.seq - 1] = envelope
		}
		this.conflictsById.clear()
		for (const conflict of state.conflicts ?? []) {
			this.conflictsById.set(conflict.id, conflict)
		}
		this.pending.clear()
		for (const entry of state.pending ?? []) {
			this.pending.set(entry.seq, {...entry})
		}
		this.legacyLog.length = 0
		for (const record of state.legacyLog ?? []) this.legacyLog.push(record)
		const openConflicts = [...this.conflictsById.values()].filter(
			c => c.status === "open"
		).length
		this.events.emit("restored", {appliedSeq: this.appliedSeq, openConflicts})
		return true
	}

	/** Expose the current persisted snapshot as a plain object (testing/debug). */
	exportState(): PersistedReplicaState {
		return JSON.parse(
			JSON.stringify({
				kind: STORAGE_KIND,
				format: STORAGE_FORMAT,
				replicaId: this.id,
				savedAt: this.now(),
				doc: this.doc,
				appliedSeq: this.appliedSeq,
				seenIds: [...this.seenIds],
				appliedLog: this.appliedLog.filter((e): e is SyncEnvelope => !!e),
				pending: [...this.pending.values()],
				conflicts: [...this.conflictsById.values()],
				legacyLog: [...this.legacyLog]
			})
		) as PersistedReplicaState
	}
}

/** Create a replica backed by a fresh {@link MemoryStorage} (handy in tests). */
export function createMemoryReplica<T = unknown>(
	options: Omit<SyncReplicaOptions<T>, "storage"> & {storage?: StorageLike} = {}
): SyncReplica<T> {
	return new SyncReplica<T>({storage: new MemoryStorage(), ...options})
}
