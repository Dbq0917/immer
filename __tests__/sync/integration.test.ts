import {describe, expect, it} from "vitest"
import {
	ImmerSyncReplica,
	MemoryStorage,
	QueueTransport,
	SyncHub,
	applyPatchesToDoc,
	encodeWire,
	type HubTransport,
	type QueuedMessage,
	type SyncEnvelope,
	type SyncReplicaLike
} from "../../src/sync"

interface PageData {
	title: string
	note: string
	meta: {owner: string}
	rows: Array<{id: string; name: string; qty?: number}>
}

const initialPage: PageData = {
	title: "订单页",
	note: "备注",
	meta: {owner: "team"},
	rows: [{id: "r1", name: "苹果", qty: 1}]
}

const clonePage = (): PageData => structuredClone(initialPage)

function createTab(id: string, storage = new MemoryStorage()) {
	return new ImmerSyncReplica<PageData>({
		id,
		initialDoc: clonePage(),
		storage,
		storageKey: `page-sync:${id}`
	})
}

describe("multi-tab ordered sync with a flaky network", () => {
	it("reorders, dedups, reports the lost segment and repairs it to convergence", () => {
		const transport = new QueueTransport()
		const hub = new SyncHub({transport})
		const author = createTab("tab-author")
		const badNetworkTab = createTab("tab-bad-network")
		hub.register(author)
		hub.register(badNetworkTab)

		// The author makes three sequential edits, catching its own queue up so
		// every proposal is based on the latest document.
		const authorEdit = (recipe: (draft: PageData) => void) => {
			const proposal = author.edit(recipe)
			hub.submit(proposal)
			transport.flush(author)
		}
		authorEdit(draft => {
			draft.title = "需求 v1"
		})
		authorEdit(draft => {
			draft.rows.push({id: "r2", name: "香蕉", qty: 2})
		})
		authorEdit(draft => {
			draft.rows[0].qty = 9
		})

		expect(transport.pendingCount(badNetworkTab)).toBe(3)

		// Slow network: seq 3 arrives first. It must be buffered, not applied.
		const deliveredLate = transport.deliverAt(badNetworkTab, 2)
		expect(deliveredLate.envelope.seq).toBe(3)
		expect(badNetworkTab.doc.title).toBe("订单页")
		let gap = badNetworkTab.gapStatus()
		expect(gap.missingRanges).toEqual([{from: 1, to: 2}])
		expect(gap.missingSeqs).toEqual([1, 2])

		// The same increment is redelivered: no extra effect.
		const duplicateResult = badNetworkTab.receive(encodeWire(hub.log[2]))
		expect(duplicateResult.status).toBe("duplicate")
		expect(badNetworkTab.doc.rows).toHaveLength(1)

		// seq 1 arrives; seq 2 is still the missing middle segment.
		transport.deliverAt(badNetworkTab, 0)
		expect(badNetworkTab.appliedSeq).toBe(1)
		expect(badNetworkTab.doc.title).toBe("需求 v1")
		gap = badNetworkTab.gapStatus()
		expect(gap.missingRanges).toEqual([{from: 2, to: 2}])

		// seq 2 is fully lost (dropped from the queue).
		transport.dropAt(badNetworkTab, 0)
		expect(badNetworkTab.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])

		// The hub repairs exactly the reported missing segment.
		const repairedSeqs = hub.replayMissing(badNetworkTab)
		expect(repairedSeqs).toEqual([2])
		transport.flush(badNetworkTab)

		expect(badNetworkTab.appliedSeq).toBe(3)
		const canonical = applyPatchesToDoc(
			clonePage(),
			hub.log.flatMap(envelope => envelope.patches)
		)
		expect(badNetworkTab.doc).toEqual(canonical)
		expect(badNetworkTab.doc.rows).toEqual([
			{id: "r1", name: "苹果", qty: 9},
			{id: "r2", name: "香蕉", qty: 2}
		])
		expect(badNetworkTab.gapStatus().missingRanges).toEqual([])
	})

	it("keeps each add-row increment exactly once under heavy redelivery", () => {
		const transport = new QueueTransport()
		const hub = new SyncHub({transport})
		const tab = createTab("tab-rows")
		hub.register(tab)

		for (let i = 0; i < 4; i++) {
			const proposal = tab.edit(draft => {
				draft.rows.push({id: `r${i + 2}`, name: `商品${i + 2}`, qty: i + 1})
			})
			hub.submit(proposal)
			// Deliver every message several times, in scrambled-looking repeats.
			const queued = transport.snapshot(tab)
			for (const message of queued) {
				tab.receive(message.wire)
				tab.receive(message.wire)
			}
		}

		expect(tab.doc.rows).toHaveLength(5)
		expect(tab.doc.rows.map(row => row.id)).toEqual([
			"r1",
			"r2",
			"r3",
			"r4",
			"r5"
		])
		expect(tab.appliedSeq).toBe(4)
	})

	it("survives a refresh mid-gap and resumes from persisted state", () => {
		const storage = new MemoryStorage()
		const transport = new QueueTransport()
		const hub = new SyncHub({transport})
		const author = createTab("tab-author-2", new MemoryStorage())
		const tab = createTab("tab-refresh", storage)
		hub.register(author)
		hub.register(tab)

		const authorEdit = (recipe: (draft: PageData) => void) => {
			hub.submit(author.edit(recipe))
			transport.flush(author)
		}
		authorEdit(draft => {
			draft.title = "第一段"
		})
		authorEdit(draft => {
			draft.note = "第二段"
		})
		authorEdit(draft => {
			draft.meta.owner = "第三段组"
		})

		// Tab receives seq 1 and the early-but-buffered seq 3; seq 2 missing.
		transport.deliverAt(tab, 0)
		transport.deliverAt(tab, 1)
		expect(tab.appliedSeq).toBe(1)
		expect(tab.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])

		// Refresh: a new replica instance on the same persisted storage key.
		const reloaded = createTab("tab-refresh", storage)
		expect(reloaded.restore()).toBe(true)
		expect(reloaded.appliedSeq).toBe(1)
		expect(reloaded.doc.title).toBe("第一段")
		expect(reloaded.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])
		expect(reloaded.gapStatus().highestSeq).toBe(3)

		// Server repairs the exact gap; restored buffer drains in order.
		const missing = hub.replayMissing(reloaded)
		expect(missing).toEqual([2])
		transport.flush(reloaded)

		expect(reloaded.appliedSeq).toBe(3)
		expect(reloaded.doc).toMatchObject({
			title: "第一段",
			note: "第二段",
			meta: {owner: "第三段组"}
		})
	})

	it("reports a same-spot collision between two tabs and only applies after decision", () => {
		const transport = new QueueTransport()
		const hub = new SyncHub({transport})
		const alice = createTab("alice")
		const bob = createTab("bob")
		hub.register(alice)
		hub.register(bob)

		const aliceTitle = alice.edit(draft => {
			draft.title = "Alice 的标题"
		})
		hub.submit(aliceTitle)
		const bobTitle = bob.edit(draft => {
			draft.title = "Bob 的标题"
		})
		hub.submit(bobTitle)

		// Neither tab has drained its queue yet: both edits were based on the
		// same base revision, so this is a true concurrent collision.
		const bobConflicts: unknown[] = []
		bob.on("conflict", conflict => bobConflicts.push(conflict))

		transport.flush(bob)
		expect(bobConflicts).toHaveLength(1)
		const bobConflict = bob.listConflicts()[0]
		expect(bobConflict.path).toBe("/title")
		expect(bobConflict.currentValue).toBe("Alice 的标题")
		expect(bobConflict.incomingValue).toBe("Bob 的标题")
		// Bob's screen must not be silently overwritten by network order.
		expect(bob.doc.title).toBe("Alice 的标题")

		transport.flush(alice)
		const aliceConflict = alice.listConflicts()[0]
		expect(aliceConflict).toBeTruthy()
		expect(alice.doc.title).toBe("Alice 的标题")

		// Explicit, different resolutions are recorded per replica.
		bob.resolveConflict(bobConflict.id, {choice: "remote"})
		expect(bob.doc.title).toBe("Bob 的标题")
		alice.resolveConflict(aliceConflict.id, {choice: "local"})
		expect(alice.doc.title).toBe("Alice 的标题")
		expect(bob.getConflict(bobConflict.id)?.status).toBe("resolved-remote")
		expect(alice.getConflict(aliceConflict.id)?.status).toBe("resolved-local")
	})

	it("recognizes and upgrades legacy strings submitted to the hub", () => {
		const transport = new QueueTransport()
		const hub = new SyncHub({transport})
		const legacyTab = createTab("legacy-tab")
		hub.register(legacyTab)

		const asArray = hub.submit(
			JSON.stringify([{op: "replace", path: ["title"], value: "旧数组串"}])
		)
		expect(asArray.seq).toBe(1)
		expect(asArray.upgradedFrom).toBe("patch-array")

		const asLine = hub.submit('PSYNC0\told-client\treplace\tnote\t"旧行协议串"')
		expect(asLine.seq).toBe(2)
		expect(asLine.upgradedFrom).toBe("legacy-line")

		const asV1 = hub.submit(
			JSON.stringify({
				v: 1,
				id: "v1-fixed-id",
				author: "old-v1",
				patches: [{op: "replace", path: ["meta", "owner"], value: "旧版主"}]
			})
		)
		expect(asV1.seq).toBe(3)
		expect(asV1.id).toBe("v1-fixed-id")
		expect(asV1.upgradedFrom).toBe("v1")

		transport.flush(legacyTab)
		expect(legacyTab.doc).toMatchObject({
			title: "旧数组串",
			note: "旧行协议串",
			meta: {owner: "旧版主"}
		})
		expect(legacyTab.appliedSeq).toBe(3)
	})

	it("lets a freshly opened tab catch up the whole log", () => {
		const hub = new SyncHub()
		const first = createTab("first")
		hub.register(first)
		hub.submit({patches: [{op: "replace", path: ["title"], value: "第一条"}]})
		hub.submit({patches: [{op: "replace", path: ["note"], value: "第二条"}]})
		expect(first.doc).toMatchObject({title: "第一条", note: "第二条"})

		const lateTab = createTab("late-tab")
		hub.register(lateTab)
		const sent = hub.catchUp(lateTab)
		expect(sent).toBe(2)
		expect(lateTab.doc).toEqual(first.doc)
	})
})

describe("chaos convergence", () => {
	function mulberry32(seed: number): () => number {
		let state = seed
		return () => {
			state += 0x6d2b79f5
			let t = state
			t = Math.imul(t ^ (t >>> 15), t | 1)
			t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
			return ((t ^ (t >>> 14)) >>> 0) / 4294967296
		}
	}

	interface FlatDoc {
		[key: string]: string
	}

	it("converges every replica after shuffle, duplication and loss plus gap repair", () => {
		const fieldCount = 24
		const fields = Array.from({length: fieldCount}, (_, index) => `f${index}`)
		const initialFlat: FlatDoc = Object.fromEntries(
			fields.map(field => [field, "init"])
		)

		class ChaosTransport implements HubTransport {
			private readonly outbox = new Map<string, QueuedMessage[]>()

			deliver(
				replica: SyncReplicaLike,
				wire: string,
				envelope: SyncEnvelope
			): void {
				const queue = this.outbox.get(replica.id) ?? []
				queue.push({wire, envelope})
				this.outbox.set(replica.id, queue)
			}

			messagesFor(replicaId: string): QueuedMessage[] {
				return this.outbox.get(replicaId) ?? []
			}
		}

		const transport = new ChaosTransport()
		const hub = new SyncHub({transport})
		const replicas = Array.from({length: 4}, (_, index) => {
			const replica = new ImmerSyncReplica<FlatDoc>({
				id: `chaos-${index}`,
				initialDoc: structuredClone(initialFlat),
				storage: new MemoryStorage()
			})
			hub.register(replica)
			return replica
		})

		// One unique leaf per increment: no two deltas ever collide.
		fields.forEach((field, index) => {
			hub.submit({
				author: `client-${index % 4}`,
				baseSeq: 0,
				patches: [{op: "replace", path: [field], value: `value-${index}`}]
			})
		})

		const rng = mulberry32(20261205)
		let sawBuffered = false
		let totalDrops = 0

		for (const replica of replicas) {
			replica.on("buffered", () => {
				sawBuffered = true
			})
			const messages = transport.messagesFor(replica.id)
			const originalCount = messages.length
			const order = messages.map((_, index) => index)
			for (let i = order.length - 1; i > 0; i--) {
				const j = Math.floor(rng() * (i + 1))
				;[order[i], order[j]] = [order[j], order[i]]
			}
			for (const index of order) {
				const roll = rng()
				if (roll < 0.12) {
					totalDrops++
					continue
				}
				const message = messages[index]
				replica.receive(message.wire)
				if (rng() < 0.25) replica.receive(message.wire)
			}

			const gapBeforeRepair = replica.gapStatus()
			const repaired = hub.replayMissing(replica)
			expect(repaired).toEqual(gapBeforeRepair.missingSeqs)
			// Deliver exactly the repair messages the hub just queued.
			const all = transport.messagesFor(replica.id)
			for (const message of all.slice(originalCount)) {
				replica.receive(message.wire)
			}
		}

		expect(totalDrops).toBeGreaterThan(0)
		expect(sawBuffered).toBe(true)

		const canonical = applyPatchesToDoc(
			structuredClone(initialFlat),
			hub.log.flatMap(envelope => envelope.patches)
		)
		for (const replica of replicas) {
			expect(replica.appliedSeq).toBe(fieldCount)
			expect(replica.gapStatus().missingRanges).toEqual([])
			expect(replica.doc).toEqual(canonical)
		}
		expect(replicas[0].doc).toEqual(replicas[3].doc)
	})
})
