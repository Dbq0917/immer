import {describe, expect, it} from "vitest"
import {
	buildEnvelope,
	decodeWire,
	encodeWire,
	formatPath,
	pathKey,
	parsePathSegments,
	WireFormatError,
	SyncProtocolError,
	type SyncPatch
} from "../../src/sync"

const patch = (
	op: string,
	path: (string | number)[],
	value?: unknown
): SyncPatch => ({
	op,
	path,
	...(value !== undefined ? {value} : {})
})

describe("sync wire protocol", () => {
	it("round-trips a v2 sequenced envelope", () => {
		const envelope = buildEnvelope(
			{
				id: "delta-1",
				author: "tab-a",
				seq: 7,
				baseSeq: 5,
				patches: [patch("replace", ["title"], "你好")],
				createdAt: 1234
			},
			() => 1234
		)
		const wire = encodeWire(envelope)
		const decoded = decodeWire(wire)
		expect(decoded.kind).toBe("sequenced")
		if (decoded.kind !== "sequenced") throw new Error("expected sequenced")
		expect(decoded.envelope).toEqual(envelope)
		expect(decoded.envelope.seq).toBe(7)
	})

	it("accepts envelope objects as well as strings", () => {
		const envelope = buildEnvelope({
			id: "d",
			author: "a",
			seq: 1,
			baseSeq: 0,
			patches: [patch("add", ["rows", 0], {id: "r1"})]
		})
		const decoded = decodeWire(envelope)
		expect(decoded.kind).toBe("sequenced")
	})

	it("recognizes a legacy v1 envelope without a seq marker", () => {
		const legacy = JSON.stringify({
			v: 1,
			id: "old-delta-9",
			author: "old-client",
			patches: [patch("replace", ["title"], "旧版标题")]
		})
		const decoded = decodeWire(legacy)
		expect(decoded.kind).toBe("legacy")
		if (decoded.kind !== "legacy") throw new Error("expected legacy")
		expect(decoded.generation).toBe("v1")
		expect(decoded.id).toBe("old-delta-9")
		expect(decoded.author).toBe("old-client")
		expect(decoded.patches).toEqual([patch("replace", ["title"], "旧版标题")])
	})

	it("synthesizes a stable id for a v1 envelope without id", () => {
		const legacy = JSON.stringify({v: 1, patches: [patch("replace", ["a"], 1)]})
		const first = decodeWire(legacy)
		const second = decodeWire(legacy)
		expect(first.kind).toBe("legacy")
		expect(second.kind).toBe("legacy")
		if (first.kind !== "legacy" || second.kind !== "legacy") throw new Error()
		expect(first.id).toBe(second.id)
		expect(first.id.startsWith("v1_")).toBe(true)
	})

	it("recognizes a bare Immer-style patch array as the oldest string form", () => {
		const raw = JSON.stringify([
			patch("replace", ["rows", 0, "name"], "苹果"),
			patch("add", ["rows", 1], {id: "r2", name: "香蕉"})
		])
		const decoded = decodeWire(raw)
		expect(decoded.kind).toBe("legacy")
		if (decoded.kind !== "legacy") throw new Error()
		expect(decoded.generation).toBe("patch-array")
		expect(decoded.patches).toHaveLength(2)
		expect(decoded.id.startsWith("patch-array_")).toBe(true)
	})

	it("recognizes a single patch object", () => {
		const decoded = decodeWire(JSON.stringify(patch("remove", ["rows", 0])))
		expect(decoded.kind).toBe("legacy")
		if (decoded.kind !== "legacy") throw new Error()
		expect(decoded.patches).toHaveLength(1)
		expect(decoded.patches[0].op).toBe("remove")
	})

	it("parses the PSYNC0 line format with escaped paths and JSON values", () => {
		const line = [
			"PSYNC0",
			"alice",
			"replace",
			"a~1b/0/name",
			JSON.stringify("路径里有/和~")
		].join("\t")
		const decoded = decodeWire(line)
		expect(decoded.kind).toBe("legacy")
		if (decoded.kind !== "legacy") throw new Error()
		expect(decoded.generation).toBe("legacy-line")
		expect(decoded.author).toBe("alice")
		expect(decoded.patches[0].path).toEqual(["a/b", 0, "name"])
		expect(decoded.patches[0].value).toBe("路径里有/和~")
	})

	it("parses multi-line PSYNC0 batches", () => {
		const text = [
			'PSYNC0\tbob\treplace\ttitle\t"一"',
			'PSYNC0\tbob\tadd\trows/0\t{"id":"x"}'
		].join("\n")
		const decoded = decodeWire(text)
		if (decoded.kind !== "legacy") throw new Error()
		expect(decoded.patches).toHaveLength(2)
		expect(decoded.patches[1].path).toEqual(["rows", 0])
		expect(decoded.patches[1].value).toEqual({id: "x"})
	})

	it("still recognizes old strings after a v2 decode round-trip family", () => {
		const oldStrings = [
			JSON.stringify({v: 1, patches: [patch("replace", ["x"], 1)]}),
			JSON.stringify([patch("replace", ["x"], 1)]),
			"PSYNC0\tc\treplace\tx\t1"
		]
		for (const raw of oldStrings) {
			const decoded = decodeWire(raw)
			expect(decoded.kind).toBe("legacy")
			// Re-decoding the normalized legacy raw stays stable and idempotent.
			expect(decodeWire(raw).kind).toBe("legacy")
		}
	})

	it("throws WireFormatError for unrecognized garbage", () => {
		expect(() => decodeWire("not a sync payload at all")).toThrow(
			WireFormatError
		)
		expect(() => decodeWire(JSON.stringify({hello: "world"}))).toThrow(
			WireFormatError
		)
		expect(() => decodeWire("")).toThrow(WireFormatError)
	})

	it("rejects a v2 envelope without id or with bad seq", () => {
		expect(() =>
			decodeWire(
				JSON.stringify({protocol: "page-sync", v: 2, seq: 1, patches: []})
			)
		).toThrow(SyncProtocolError)
		expect(() =>
			decodeWire(
				JSON.stringify({
					protocol: "page-sync",
					v: 2,
					id: "d",
					seq: 0,
					patches: []
				})
			)
		).toThrow(SyncProtocolError)
	})

	it("formats and keys paths consistently", () => {
		expect(formatPath(["rows", 0, "a/b"])).toBe("/rows/0/a~1b")
		expect(parsePathSegments("/rows/0/a~1b")).toEqual(["rows", 0, "a/b"])
		expect(pathKey(["rows", 0, "name"])).toBe(
			JSON.stringify(["rows", "0", "name"])
		)
	})
})
