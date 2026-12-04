/**
 * `SyncHub` is the reference sync authority for the multi-tab / multi-user
 * topology. It owns the single contiguous delta log: every submitted proposal
 * is assigned the next `seq`, appended once and broadcast as a v2 wire string
 * to every registered replica through a {@link HubTransport}.
 *
 * The transport is where the flaky network lives in tests/demos: the default
 * delivers immediately in-process; {@link QueueTransport} lets a test (or a
 * real adapter) reorder, duplicate and drop messages, and `replayMissing`
 * repairs exactly the ranges a replica reports as gaps.
 */

import {
	buildEnvelope,
	decodeWire,
	encodeWire,
	randomId,
	SyncProtocolError,
	type DeltaProposal,
	type SyncEnvelope,
	type SyncPatch
} from "./protocol"
import type {SyncReplicaLike} from "./replica"

export interface HubTransport {
	deliver(replica: SyncReplicaLike, wire: string, envelope: SyncEnvelope): void
}

/** Delivery that feeds the encoded string straight into the replica. */
export const directTransport: HubTransport = {
	deliver(replica, wire) {
		replica.receive(wire)
	}
}

export interface QueuedMessage {
	wire: string
	envelope: SyncEnvelope
}

/**
 * Records outbound messages per replica instead of delivering them. Tests can
 * then flush queues in any order, deliver a single index (to simulate a lost
 * middle segment), or deliver the same message twice.
 */
export class QueueTransport implements HubTransport {
	private readonly queues = new Map<string, QueuedMessage[]>()

	deliver(
		replica: SyncReplicaLike,
		wire: string,
		envelope: SyncEnvelope
	): void {
		this.queueFor(replica.id).push({wire, envelope})
	}

	queueFor(replicaId: string): QueuedMessage[] {
		let queue = this.queues.get(replicaId)
		if (!queue) {
			queue = []
			this.queues.set(replicaId, queue)
		}
		return queue
	}

	pendingCount(replica: SyncReplicaLike): number {
		return this.queueFor(replica.id).length
	}

	/** Deliver every queued message in FIFO order. */
	flush(replica: SyncReplicaLike, options: {limit?: number} = {}): number {
		const queue = this.queueFor(replica.id)
		const items =
			options.limit === undefined
				? queue.splice(0)
				: queue.splice(0, options.limit)
		for (const item of items) replica.receive(item.wire)
		return items.length
	}

	/** Deliver the message at `index` and remove it from the queue. */
	deliverAt(replica: SyncReplicaLike, index: number): QueuedMessage {
		const queue = this.queueFor(replica.id)
		const [message] = queue.splice(index, 1)
		if (!message)
			throw new SyncProtocolError(
				`queue for ${replica.id} has no message at ${index}`
			)
		replica.receive(message.wire)
		return message
	}

	/** Re-deliver an already queued message without removing it (duplicate). */
	redeliverAt(replica: SyncReplicaLike, index: number): void {
		const message = this.queueFor(replica.id)[index]
		if (!message)
			throw new SyncProtocolError(
				`queue for ${replica.id} has no message at ${index}`
			)
		replica.receive(message.wire)
	}

	/** Drop the message at `index` (simulates total loss of one increment). */
	dropAt(replica: SyncReplicaLike, index: number): QueuedMessage {
		const queue = this.queueFor(replica.id)
		const [message] = queue.splice(index, 1)
		if (!message)
			throw new SyncProtocolError(
				`queue for ${replica.id} has no message at ${index}`
			)
		return message
	}

	/** Return queued envelopes (for assertions / custom shuffle). */
	snapshot(replica: SyncReplicaLike): QueuedMessage[] {
		return [...this.queueFor(replica.id)]
	}
}

export type SubmitInput =
	| DeltaProposal
	| string
	| {
			patches: readonly SyncPatch[]
			author?: string
			baseSeq?: number
			id?: string
			label?: string
	  }

export interface SyncHubOptions {
	transport?: HubTransport
	now?: () => number
	idFactory?: (prefix?: string) => string
}

type ProposalWithUpgrade = DeltaProposal & {
	upgradedFrom?: SyncEnvelope["upgradedFrom"]
}

export class SyncHub {
	/** Authoritative contiguous log; `log[seq - 1]` is the envelope for `seq`. */
	readonly log: SyncEnvelope[] = []
	private readonly replicas = new Set<SyncReplicaLike>()
	private readonly transport: HubTransport
	private readonly now: () => number
	private readonly idFactory: (prefix?: string) => string

	constructor(options: SyncHubOptions = {}) {
		this.transport = options.transport ?? directTransport
		this.now = options.now ?? Date.now
		this.idFactory = options.idFactory ?? randomId
	}

	register(replica: SyncReplicaLike): this {
		this.replicas.add(replica)
		return this
	}

	unregister(replica: SyncReplicaLike): this {
		this.replicas.delete(replica)
		return this
	}

	get replicaCount(): number {
		return this.replicas.size
	}

	get lastSeq(): number {
		return this.log.length
	}

	/**
	 * Accept a proposal (or any supported wire string), assign the next global
	 * `seq`, append it to the log and broadcast it to all replicas.
	 * Legacy strings are decoded and upgraded into sequenced v2 envelopes so
	 * they gain ordering, dedup and conflict guarantees on the new protocol.
	 */
	submit(input: SubmitInput, authorFallback = "unknown"): SyncEnvelope {
		const proposal = this.toProposal(input, authorFallback)
		const seq = this.log.length + 1
		const envelope = buildEnvelope(
			{
				id: proposal.id,
				author: proposal.author,
				seq,
				baseSeq: proposal.baseSeq,
				patches: proposal.patches,
				createdAt: proposal.createdAt,
				label: proposal.label,
				upgradedFrom: proposal.upgradedFrom
			},
			this.now
		)
		this.log.push(envelope)
		const wire = encodeWire(envelope)
		for (const replica of this.replicas) {
			this.transport.deliver(replica, wire, envelope)
		}
		return envelope
	}

	private toProposal(
		input: SubmitInput,
		authorFallback: string
	): ProposalWithUpgrade {
		if (typeof input === "string") {
			const decoded = decodeWire(input)
			if (decoded.kind === "sequenced") {
				const {
					seq: _seq,
					protocol: _protocol,
					v: _v,
					...proposal
				} = decoded.envelope
				return proposal
			}
			return {
				id: decoded.id,
				author: decoded.author || authorFallback,
				baseSeq: 0,
				patches: decoded.patches,
				createdAt: this.now(),
				upgradedFrom: decoded.generation
			}
		}
		if (
			"patches" in input &&
			Array.isArray(input.patches) &&
			!("seq" in input)
		) {
			return {
				id: input.id ?? this.idFactory("delta"),
				author: input.author ?? authorFallback,
				baseSeq: input.baseSeq ?? 0,
				patches: input.patches.map(patch => ({
					...patch,
					path: [...patch.path]
				})),
				createdAt: this.now(),
				...(input.label !== undefined ? {label: input.label} : {})
			}
		}
		return {...(input as DeltaProposal)}
	}

	/** Re-send an inclusive seq range to one replica (catch-up / repair). */
	replay(replica: SyncReplicaLike, fromSeq: number, toSeq: number): number {
		let sent = 0
		for (let seq = fromSeq; seq <= toSeq; seq++) {
			const envelope = this.log[seq - 1]
			if (!envelope) continue
			this.transport.deliver(replica, encodeWire(envelope), envelope)
			sent++
		}
		return sent
	}

	/**
	 * Repair exactly the ranges the replica reports as missing. Returns the
	 * seq numbers that were re-sent (re-delivery is idempotent on receive).
	 */
	replayMissing(replica: SyncReplicaLike): number[] {
		const gap = replica.gapStatus()
		const seqs = gap.missingSeqs.filter(
			seq => seq >= 1 && seq <= this.log.length
		)
		for (const seq of seqs) {
			const envelope = this.log[seq - 1]
			if (envelope)
				this.transport.deliver(replica, encodeWire(envelope), envelope)
		}
		return seqs
	}

	/** Broadcast the whole log to a freshly registered replica (catch-up). */
	catchUp(replica: SyncReplicaLike): number {
		return this.replay(replica, 1, this.log.length)
	}

	/** Encode a log envelope for custom transports / real network adapters. */
	static encode(envelope: SyncEnvelope): string {
		return encodeWire(envelope)
	}
}
