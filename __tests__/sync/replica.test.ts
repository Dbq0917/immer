import {describe, expect, it, vi} from "vitest"
import {
	MemoryStorage,
	SyncReplica,
	buildEnvelope,
	encodeWire,
	SyncProtocolError,
	type ConflictRecord,
	type GapStatus,
	type SyncEnvelope,
	type SyncPatch
} from "../../src/sync"

interface PageDoc {
	title: string
	note: string
	rows: Array<{id: string; name: string; qty?: number}>
}

const initialDoc: PageDoc = {
	title: "初始标题",
	note: "初始备注",
	rows: [{id: "r1", name: "苹果", qty: 1}]
}

let clock = 1_000
const now = () => {
	clock += 1
	return clock
}

function makeEnv(
	seq: number,
	patches: SyncPatch[],
	options: {id?: string; author?: string; baseSeq?: number} = {}
): SyncEnvelope {
	return buildEnvelope(
		{
			id: options.id ?? `delta-seq-${seq}`,
			author: options.author ?? "author-1",
			seq,
			baseSeq: options.baseSeq ?? seq - 1,
			patches,
			createdAt: now()
		},
		now
	)
}

const setTitle = (value: string): SyncPatch[] => [
	{op: "replace", path: ["title"], value}
]
const setNote = (value: string): SyncPatch[] => [
	{op: "replace", path: ["note"], value}
]
const setRowName = (index: number, value: string): SyncPatch[] => [
	{op: "replace", path: ["rows", index, "name"], value}
]

function createReplica(
	storage: MemoryStorage = new MemoryStorage(),
	id = "tab-test"
) {
	return new SyncReplica<PageDoc>({
		id,
		initialDoc: structuredClone(initialDoc),
		storage,
		storageKey: `sync:${id}`,
		now,
		idFactory: prefix => `${prefix}-fixed`
	})
}

function expectConflict(result: unknown): ConflictRecord {
	const outcome = result as {status?: string; conflict?: ConflictRecord} | null
	if (!outcome || outcome.status !== "conflict" || !outcome.conflict) {
		throw new Error(`expected conflict result, got ${JSON.stringify(result)}`)
	}
	return outcome.conflict
}

describe("SyncReplica ordering", () => {
	it("applies a contiguous stream in seq order", () => {
		const replica = createReplica()
		const r1 = replica.receive(makeEnv(1, setTitle("第一版")))
		const r2 = replica.receive(makeEnv(2, setTitle("第二版"), {baseSeq: 1}))
		expect(r1.status).toBe("applied")
		expect(r2.status).toBe("applied")
		expect(replica.appliedSeq).toBe(2)
		expect(replica.doc.title).toBe("第二版")
	})

	it("reorders out-of-order arrivals and never applies a late head early", () => {
		const replica = createReplica()
		const gaps: GapStatus[] = []
		replica.on("gap", gap => gaps.push(gap))

		const late = replica.receive(makeEnv(2, setTitle("第二版"), {baseSeq: 1}))
		expect(late.status).toBe("buffered")
		if (late.status !== "buffered") throw new Error()
		expect(late.gap.missingRanges).toEqual([{from: 1, to: 1}])
		expect(replica.doc.title).toBe("初始标题")
		expect(replica.appliedSeq).toBe(0)
		expect(gaps).toHaveLength(1)
		expect(gaps[0].missingSeqs).toEqual([1])

		const first = replica.receive(makeEnv(1, setTitle("第一版")))
		expect(first.status).toBe("applied")
		if (first.status !== "applied") throw new Error()
		expect(first.drained).toEqual([1, 2])
		expect(replica.appliedSeq).toBe(2)
		expect(replica.doc.title).toBe("第二版")
		expect(replica.gapStatus().missingRanges).toEqual([])
	})

	it("reports every missing segment and flushes the buffer when the gap closes", () => {
		const replica = createReplica()
		replica.receive(makeEnv(3, setNote("c"), {baseSeq: 2}))
		expect(replica.gapStatus().missingRanges).toEqual([{from: 1, to: 2}])
		expect(replica.doc.note).toBe("初始备注")

		replica.receive(makeEnv(1, setTitle("a")))
		// seq 2 still missing: seq 3 stays buffered, nothing beyond 1 applies.
		expect(replica.appliedSeq).toBe(1)
		expect(replica.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])
		expect(replica.doc.title).toBe("a")

		const result = replica.receive(makeEnv(2, setNote("b"), {baseSeq: 1}))
		expect(result.status).toBe("applied")
		if (result.status !== "applied") throw new Error()
		expect(result.drained).toEqual([2, 3])
		expect(replica.doc).toMatchObject({title: "a", note: "c"})
	})

	it("reports fragmented gaps as exact ranges", () => {
		const replica = createReplica()
		replica.receive(makeEnv(2, setTitle("2")))
		replica.receive(makeEnv(4, setTitle("4")))
		expect(replica.missingRanges()).toEqual([
			{from: 1, to: 1},
			{from: 3, to: 3}
		])
	})

	it("does not let a later version overwrite an earlier one on arrival order", () => {
		const replica = createReplica()
		// "newer" seq arrives first with a flashy value; it must wait.
		replica.receive(makeEnv(2, setTitle("后发的第二版"), {baseSeq: 1}))
		expect(replica.doc.title).toBe("初始标题")
		replica.receive(makeEnv(1, setTitle("先发的第一版")))
		expect(replica.doc.title).toBe("后发的第二版")
	})
})

describe("SyncReplica idempotency", () => {
	it("applies the same delta idempotently on repeated delivery", () => {
		const replica = createReplica()
		const envelope = makeEnv(1, [
			{op: "add", path: ["rows", 1], value: {id: "r2", name: "香蕉", qty: 2}}
		])
		const wire = encodeWire(envelope)

		expect(replica.receive(wire).status).toBe("applied")
		const repeatByWire = replica.receive(wire)
		const repeatByObject = replica.receive(envelope)
		expect(repeatByWire.status).toBe("duplicate")
		expect(repeatByObject.status).toBe("duplicate")
		expect(replica.doc.rows).toHaveLength(2)
		expect(replica.doc.rows.map(row => row.id)).toEqual(["r1", "r2"])
	})

	it("ignores duplicate arrivals of a buffered (not yet applied) delta", () => {
		const replica = createReplica()
		const envelope = makeEnv(3, setTitle("三"), {baseSeq: 2})
		expect(replica.receive(envelope).status).toBe("buffered")
		const again = replica.receive(envelope)
		expect(again.status).toBe("duplicate")
		expect(replica.gapStatus().missingSeqs).toEqual([1, 2])
	})

	it("treats delivery of an already covered seq as stale", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("一")))
		const stale = replica.receive(
			makeEnv(1, setTitle("不同内容"), {id: "other-id"})
		)
		// Same seq but a different id after the position is applied: the id was
		// not seen, but the position is covered; report stale and never apply.
		expect(stale.status).toBe("stale")
		expect(replica.doc.title).toBe("一")
	})

	it("throws on seq reuse by two different delta ids while pending", () => {
		const replica = createReplica()
		replica.receive(makeEnv(2, setTitle("二"), {id: "first"}))
		expect(() =>
			replica.receive(makeEnv(2, setTitle("冒名"), {id: "second"}))
		).toThrow(SyncProtocolError)
	})

	it("never adds an extra row when an add-row increment is redelivered", () => {
		const replica = createReplica()
		const addRow = makeEnv(1, [
			{op: "add", path: ["rows", 1], value: {id: "r2", name: "香蕉"}}
		])
		for (let i = 0; i < 5; i++) replica.receive(addRow)
		expect(replica.doc.rows).toHaveLength(2)
	})
})

describe("SyncReplica persistence and refresh", () => {
	it("writes through to storage after every transition", () => {
		const storage = new MemoryStorage()
		const replica = createReplica(storage)
		replica.receive(makeEnv(1, setTitle("持久化")))
		const raw = storage.getItem("sync:tab-test")
		expect(raw).not.toBeNull()
		const persisted = JSON.parse(raw as string)
		expect(persisted.kind).toBe("page-sync-replica")
		expect(persisted.appliedSeq).toBe(1)
		expect(persisted.doc.title).toBe("持久化")
		expect(persisted.seenIds).toContain("delta-seq-1")
	})

	it("restores document, cursor and buffer after refresh and continues", () => {
		const storage = new MemoryStorage()
		const firstSession = createReplica(storage, "tab-refresh")
		firstSession.receive(makeEnv(1, setTitle("刷新前"), {id: "d1"}))
		// seq 3 is buffered while seq 2 is missing.
		firstSession.receive(
			makeEnv(3, setNote("缓冲的备注"), {id: "d3", baseSeq: 2})
		)
		expect(firstSession.appliedSeq).toBe(1)
		expect(firstSession.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])

		// Simulate a page refresh: a brand new replica on the same storage key.
		const refreshed = createReplica(storage, "tab-refresh")
		const restored = refreshed.restore()
		expect(restored).toBe(true)
		expect(refreshed.appliedSeq).toBe(1)
		expect(refreshed.doc.title).toBe("刷新前")
		expect(refreshed.gapStatus().missingRanges).toEqual([{from: 2, to: 2}])
		expect(refreshed.gapStatus().highestSeq).toBe(3)

		// Duplicates from before refresh are still recognized.
		expect(
			refreshed.receive(makeEnv(1, setTitle("刷新前"), {id: "d1"})).status
		).toBe("duplicate")

		// The missing middle segment arrives; the restored buffer drains.
		const result = refreshed.receive(
			makeEnv(2, setTitle("补上的中段"), {id: "d2", baseSeq: 1})
		)
		expect(result.status).toBe("applied")
		if (result.status !== "applied") throw new Error()
		expect(result.drained).toEqual([2, 3])
		expect(refreshed.doc).toMatchObject({
			title: "补上的中段",
			note: "缓冲的备注"
		})
		expect(refreshed.appliedSeq).toBe(3)
	})

	it("returns false when there is no stored state", () => {
		const replica = createReplica(new MemoryStorage(), "fresh-tab")
		expect(replica.restore()).toBe(false)
	})

	it("persists an open conflict and lets the refreshed replica resolve it", () => {
		const storage = new MemoryStorage()
		const session = createReplica(storage, "tab-conflict-refresh")
		session.receive(
			makeEnv(1, setTitle("A的标题"), {id: "c1", author: "alice"})
		)
		session.receive(
			makeEnv(2, setTitle("B的标题"), {id: "c2", author: "bob", baseSeq: 0})
		)
		expect(session.listConflicts()).toHaveLength(1)

		const reloaded = createReplica(storage, "tab-conflict-refresh")
		expect(reloaded.restore()).toBe(true)
		const open = reloaded.listConflicts().filter(c => c.status === "open")
		expect(open).toHaveLength(1)
		expect(open[0].currentValue).toBe("A的标题")
		expect(open[0].incomingValue).toBe("B的标题")

		const resolution = reloaded.resolveConflict(open[0].id, {choice: "remote"})
		expect(resolution.conflict.status).toBe("resolved-remote")
		expect(reloaded.doc.title).toBe("B的标题")
	})
})

describe("SyncReplica conflicts", () => {
	it("reports a same-field collision instead of silently overwriting", () => {
		const replica = createReplica()
		const conflictEvents: ConflictRecord[] = []
		replica.on("conflict", c => conflictEvents.push(c))

		replica.receive(
			makeEnv(1, setTitle("Alice"), {id: "a1", author: "alice", baseSeq: 0})
		)
		const result = replica.receive(
			makeEnv(2, setTitle("Bob"), {id: "b1", author: "bob", baseSeq: 0})
		)
		const conflict = expectConflict(result)
		expect(conflict.path).toBe("/title")
		expect(conflict.author).toBe("bob")
		expect(conflict.overlapWith).toMatchObject({
			seq: 1,
			deltaId: "a1",
			author: "alice"
		})
		expect(conflict.currentValue).toBe("Alice")
		expect(conflict.incomingValue).toBe("Bob")
		expect(conflict.status).toBe("open")
		// The current document keeps the first writer's value until a decision.
		expect(replica.doc.title).toBe("Alice")
		expect(conflictEvents).toHaveLength(1)
		expect(replica.gapStatus().blocked).toEqual([
			{seq: 2, conflictId: conflict.id}
		])
	})

	it("does not conflict on concurrent edits to different fields", () => {
		const replica = createReplica()
		replica.receive(
			makeEnv(1, setTitle("新标题"), {id: "t1", author: "a", baseSeq: 0})
		)
		const result = replica.receive(
			makeEnv(2, setNote("新备注"), {id: "n1", author: "b", baseSeq: 0})
		)
		expect(result.status).toBe("applied")
		expect(replica.doc.title).toBe("新标题")
		expect(replica.doc.note).toBe("新备注")
		expect(replica.listConflicts()).toHaveLength(0)
	})

	it("does not conflict on different leaves of the same row", () => {
		const replica = createReplica()
		replica.receive(
			makeEnv(1, setRowName(0, "红富士"), {id: "rn", author: "a", baseSeq: 0})
		)
		const result = replica.receive(
			makeEnv(2, [{op: "replace", path: ["rows", 0, "qty"], value: 42}], {
				id: "rq",
				author: "b",
				baseSeq: 0
			})
		)
		expect(result.status).toBe("applied")
		expect(replica.doc.rows[0]).toMatchObject({name: "红富士", qty: 42})
	})

	it("flags container-vs-leaf overlap", () => {
		const replica = createReplica()
		replica.receive(
			makeEnv(
				1,
				[{op: "replace", path: ["rows"], value: [{id: "x", name: "整表"}]}],
				{
					id: "whole",
					author: "a",
					baseSeq: 0
				}
			)
		)
		const result = replica.receive(
			makeEnv(2, setRowName(0, "叶子改"), {id: "leaf", author: "b", baseSeq: 0})
		)
		expect(result.status).toBe("conflict")
	})

	it("resolves with local choice and then drains queued deltas", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("A"), {id: "a1", baseSeq: 0}))
		replica.receive(
			makeEnv(2, setTitle("B"), {id: "b1", author: "bob", baseSeq: 0})
		)
		// seq 3 arrives while seq 2 is parked as a conflict.
		replica.receive(makeEnv(3, setNote("第三段"), {id: "n3", baseSeq: 0}))

		const conflict = replica.listConflicts()[0]
		const resolved = replica.resolveConflict(conflict.id, {choice: "local"})
		expect(resolved.conflict.status).toBe("resolved-local")
		expect(resolved.drained).toEqual([3])
		expect(replica.doc.title).toBe("A")
		expect(replica.doc.note).toBe("第三段")
		expect(replica.appliedSeq).toBe(3)
	})

	it("resolves with remote choice and applies the parked increment", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("A"), {id: "a1", baseSeq: 0}))
		replica.receive(
			makeEnv(2, setTitle("B"), {id: "b1", author: "bob", baseSeq: 0})
		)
		const conflict = replica.listConflicts()[0]
		const resolved = replica.resolveConflict(conflict.id, {choice: "remote"})
		expect(resolved.conflict.status).toBe("resolved-remote")
		expect(replica.doc.title).toBe("B")
		expect(replica.appliedSeq).toBe(2)
	})

	it("resolves with an explicit custom value at the conflict path", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("A"), {id: "a1", baseSeq: 0}))
		replica.receive(
			makeEnv(2, setTitle("B"), {id: "b1", author: "bob", baseSeq: 0})
		)
		const conflict = replica.listConflicts()[0]
		replica.resolveConflict(conflict.id, {
			choice: "custom",
			value: "人工合并值"
		})
		expect(replica.doc.title).toBe("人工合并值")
		expect(conflict.resolution).toMatchObject({
			choice: "custom",
			value: "人工合并值"
		})
	})

	it("refuses to resolve an unknown or already resolved conflict", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("A"), {id: "a1", baseSeq: 0}))
		replica.receive(makeEnv(2, setTitle("B"), {id: "b1", baseSeq: 0}))
		const id = replica.listConflicts()[0].id
		replica.resolveConflict(id, {choice: "local"})
		expect(() => replica.resolveConflict(id, {choice: "remote"})).toThrow(
			SyncProtocolError
		)
		expect(() =>
			replica.resolveConflict("conflict-missing", {choice: "local"})
		).toThrow(SyncProtocolError)
	})

	it("treats sequential edits (author saw the prior version) as non-conflicting", () => {
		const replica = createReplica()
		replica.receive(makeEnv(1, setTitle("A"), {id: "a1", baseSeq: 0}))
		// seq 2 is based on seq 1: the author already incorporated A.
		const result = replica.receive(
			makeEnv(2, setTitle("A+B"), {id: "b1", baseSeq: 1})
		)
		expect(result.status).toBe("applied")
		expect(replica.doc.title).toBe("A+B")
		expect(replica.listConflicts()).toHaveLength(0)
	})
})

describe("SyncReplica legacy payloads", () => {
	it("applies legacy strings through the same pipeline and dedups them", () => {
		const replica = createReplica()
		const legacyArray = JSON.stringify([
			{op: "replace", path: ["title"], value: "旧串标题"}
		])
		const first = replica.receive(legacyArray)
		expect(first.status).toBe("legacy-applied")
		expect(replica.doc.title).toBe("旧串标题")
		const second = replica.receive(legacyArray)
		expect(second.status).toBe("duplicate")
		expect(replica.doc.title).toBe("旧串标题")

		const line = 'PSYNC0\told\treplace\tnote\t"旧行备注"'
		const lineResult = replica.receive(line)
		expect(lineResult.status).toBe("legacy-applied")
		expect(replica.doc.note).toBe("旧行备注")
		expect(replica.receive(line).status).toBe("duplicate")
	})

	it("emits error and rethrows undecodable payloads", () => {
		const replica = createReplica()
		const errors: unknown[] = []
		replica.on("error", ({error}) => errors.push(error))
		expect(() => replica.receive("@@@not-a-sync-payload@@@")).toThrow()
		expect(errors).toHaveLength(1)
	})
})

it("supports event unsubscribe", () => {
	const replica = createReplica()
	const handler = vi.fn()
	const unsubscribe = replica.on("applied", handler)
	replica.receive(makeEnv(1, setTitle("x")))
	expect(handler).toHaveBeenCalledTimes(1)
	unsubscribe()
	replica.receive(makeEnv(2, setTitle("y"), {baseSeq: 1}))
	expect(handler).toHaveBeenCalledTimes(1)
})
