/**
 * Versioned wire protocol for incremental page-data sync.
 *
 * A sequenced increment is a {@link SyncEnvelope} (protocol v2). It carries:
 * - `id`: a globally unique delta id, used for idempotent delivery so a
 *   retransmitted increment is applied at most once;
 * - `seq`: a contiguous, comparable 1-based log position assigned by the sync
 *   authority (the server / hub). Receivers reorder by `seq` and never apply
 *   past a gap;
 * - `baseSeq`: the log position the author replica had applied when it made
 *   the edit, used to detect concurrent edits on the same path.
 *
 * Payloads emitted by older clients are still recognized by
 * {@link decodeWire}: v1 envelopes (no `seq` marker), bare Immer patch arrays
 * and the legacy `PSYNC0` line format are normalized into legacy deltas.
 */

export const SYNC_PROTOCOL_NAME = "page-sync" as const
export const SYNC_PROTOCOL_VERSION = 2 as const
export const LEGACY_LINE_PREFIX = "PSYNC0"

export type PathSegment = string | number

export interface SyncPatch {
	op: string
	path: PathSegment[]
	value?: unknown
}

/** An increment authored by a replica, before the authority assigns `seq`. */
export interface DeltaProposal {
	id: string
	author: string
	/** Contiguous log position the author had applied when editing. */
	baseSeq: number
	patches: SyncPatch[]
	createdAt?: number
	label?: string
}

/** The on-wire v2 envelope: a proposal plus the authority-assigned position. */
export interface SyncEnvelope extends DeltaProposal {
	protocol: typeof SYNC_PROTOCOL_NAME
	v: typeof SYNC_PROTOCOL_VERSION
	seq: number
	/** Set when a legacy payload was upgraded into the ordered log. */
	upgradedFrom?: WireGeneration
}

export type WireGeneration = "v2" | "v1" | "patch-array" | "legacy-line"

export interface LegacyDelta {
	kind: "legacy"
	generation: Exclude<WireGeneration, "v2">
	id: string
	author: string
	patches: SyncPatch[]
	raw: string
}

export interface SequencedWire {
	kind: "sequenced"
	generation: "v2"
	envelope: SyncEnvelope
}

export type DecodedWire = SequencedWire | LegacyDelta

export class SyncProtocolError extends Error {
	constructor(message: string) {
		super(message)
		this.name = "SyncProtocolError"
	}
}

export class WireFormatError extends SyncProtocolError {
	constructor(raw: unknown, reason: string) {
		const preview =
			typeof raw === "string" ? raw.slice(0, 160) : safeJsonPreview(raw)
		super(`Unrecognized sync payload (${reason}): ${preview}`)
		this.name = "WireFormatError"
	}
}

function safeJsonPreview(value: unknown): string {
	try {
		return JSON.stringify(value)?.slice(0, 160) ?? String(value)
	} catch {
		return String(value).slice(0, 160)
	}
}

/** Deterministic FNV-1a hash, used to derive ids for legacy payloads. */
export function fnv1aHex(input: string): string {
	let hash = 0x811c9dc5
	for (let i = 0; i < input.length; i++) {
		hash ^= input.charCodeAt(i)
		hash = Math.imul(hash, 0x01000193)
	}
	return (hash >>> 0).toString(16).padStart(8, "0")
}

export function contentId(prefix: string, raw: string): string {
	return `${prefix}_${fnv1aHex(raw)}`
}

export function randomId(prefix = "id"): string {
	const cryptoObj = globalThis.crypto as {randomUUID?: () => string} | undefined
	if (cryptoObj?.randomUUID) return `${prefix}_${cryptoObj.randomUUID()}`
	return `${prefix}_${Date.now().toString(36)}_${Math.random()
		.toString(36)
		.slice(2, 10)}`
}

/** RFC 6901-ish escaping for the legacy line format. */
export function escapePathSegment(segment: PathSegment): string {
	return String(segment).replace(/~/g, "~0").replace(/\//g, "~1")
}

export function parsePathSegments(encoded: string): PathSegment[] {
	if (encoded === "") return []
	const body = encoded.startsWith("/") ? encoded.slice(1) : encoded
	if (body === "") return []
	return body.split("/").map(segment => {
		const unescaped = segment.replace(/~1/g, "/").replace(/~0/g, "~")
		return /^\d+$/.test(unescaped) ? Number(unescaped) : unescaped
	})
}

export function formatPath(path: readonly PathSegment[]): string {
	if (path.length === 0) return ""
	return "/" + path.map(escapePathSegment).join("/")
}

/** Collision-free structured key for a patch path (used by conflict checks). */
export function pathKey(path: readonly PathSegment[]): string {
	return JSON.stringify(path.map(segment => String(segment)))
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value)
}

function requireInteger(value: unknown, name: string): number {
	if (typeof value !== "number" || !Number.isInteger(value)) {
		throw new SyncProtocolError(`${name} must be an integer`)
	}
	return value
}

export function normalizePatches(value: unknown): SyncPatch[] {
	if (!Array.isArray(value)) {
		throw new SyncProtocolError("delta.patches must be an array")
	}
	return value.map((rawPatch, index) => {
		if (!isRecord(rawPatch) || typeof rawPatch.op !== "string") {
			throw new SyncProtocolError(`patch #${index} is missing a string "op"`)
		}
		if (!Array.isArray(rawPatch.path)) {
			throw new SyncProtocolError(`patch #${index} is missing a "path" array`)
		}
		const path = rawPatch.path.map(segment =>
			typeof segment === "string" || typeof segment === "number"
				? segment
				: String(segment)
		) as PathSegment[]
		const patch: SyncPatch = {op: rawPatch.op, path}
		if (Object.prototype.hasOwnProperty.call(rawPatch, "value")) {
			patch.value = rawPatch.value
		}
		return patch
	})
}

export function encodeWire(envelope: SyncEnvelope): string {
	return JSON.stringify(envelope)
}

export interface BuildEnvelopeInput {
	id: string
	author: string
	seq: number
	baseSeq: number
	patches: SyncPatch[]
	createdAt?: number
	label?: string
	upgradedFrom?: WireGeneration
}

export function buildEnvelope(
	input: BuildEnvelopeInput,
	now: () => number = Date.now
): SyncEnvelope {
	const envelope: SyncEnvelope = {
		protocol: SYNC_PROTOCOL_NAME,
		v: SYNC_PROTOCOL_VERSION,
		id: input.id,
		author: input.author,
		seq: input.seq,
		baseSeq: input.baseSeq,
		patches: input.patches,
		createdAt: input.createdAt ?? now()
	}
	if (input.label !== undefined) envelope.label = input.label
	if (input.upgradedFrom !== undefined)
		envelope.upgradedFrom = input.upgradedFrom
	return envelope
}

function normalizeV2(obj: Record<string, unknown>): SyncEnvelope {
	if (typeof obj.id !== "string" || obj.id === "") {
		throw new SyncProtocolError("v2 envelope requires a non-empty string id")
	}
	const seq = requireInteger(obj.seq, "seq")
	if (seq < 1) throw new SyncProtocolError("seq must be >= 1")
	const baseSeq = requireInteger(obj.baseSeq ?? 0, "baseSeq")
	if (baseSeq < 0) throw new SyncProtocolError("baseSeq must be >= 0")
	const patches = normalizePatches(obj.patches)
	const envelope = buildEnvelope({
		id: obj.id,
		author:
			typeof obj.author === "string" && obj.author !== ""
				? obj.author
				: "unknown",
		seq,
		baseSeq,
		patches,
		createdAt: typeof obj.createdAt === "number" ? obj.createdAt : undefined,
		label: typeof obj.label === "string" ? obj.label : undefined,
		upgradedFrom: isWireGeneration(obj.upgradedFrom)
			? obj.upgradedFrom
			: undefined
	})
	return envelope
}

function isWireGeneration(value: unknown): value is WireGeneration {
	return (
		value === "v2" ||
		value === "v1" ||
		value === "patch-array" ||
		value === "legacy-line"
	)
}

function looksLikePatch(value: unknown): boolean {
	return (
		isRecord(value) && typeof value.op === "string" && Array.isArray(value.path)
	)
}

/**
 * Decode any supported sync payload — current v2 envelopes as well as the
 * legacy strings already in flight from older clients. Throws
 * {@link WireFormatError} when the payload cannot be recognized at all.
 */
export function decodeWire(input: string | unknown): DecodedWire {
	if (typeof input === "string") {
		const text = input.trim()
		if (text === "") throw new WireFormatError(input, "empty payload")
		if (text.startsWith(`${LEGACY_LINE_PREFIX}\t`)) {
			return decodeLegacyLine(text)
		}
		let parsed: unknown
		try {
			parsed = JSON.parse(text)
		} catch {
			throw new WireFormatError(
				input,
				"not valid JSON and not a " + LEGACY_LINE_PREFIX + " line record"
			)
		}
		return decodeJson(parsed, text)
	}
	if (isRecord(input) || Array.isArray(input)) {
		return decodeJson(input, safeJsonPreview(input))
	}
	throw new WireFormatError(input, "payload must be a string or a JSON value")
}

function decodeJson(parsed: unknown, rawText: string): DecodedWire {
	if (
		isRecord(parsed) &&
		parsed.protocol === SYNC_PROTOCOL_NAME &&
		(parsed.v === SYNC_PROTOCOL_VERSION ||
			parsed.version === SYNC_PROTOCOL_VERSION)
	) {
		return {kind: "sequenced", generation: "v2", envelope: normalizeV2(parsed)}
	}

	if (
		isRecord(parsed) &&
		(parsed.v === 1 || parsed.version === 1) &&
		Array.isArray(parsed.patches)
	) {
		const patches = normalizePatches(parsed.patches)
		const id =
			typeof parsed.id === "string" && parsed.id !== ""
				? parsed.id
				: contentId("v1", rawText)
		return {
			kind: "legacy",
			generation: "v1",
			id,
			author:
				typeof parsed.author === "string" && parsed.author !== ""
					? parsed.author
					: "legacy-v1",
			patches,
			raw: rawText
		}
	}

	if (Array.isArray(parsed) && parsed.length > 0 && looksLikePatch(parsed[0])) {
		return {
			kind: "legacy",
			generation: "patch-array",
			id: contentId("patch-array", rawText),
			author: "legacy-array",
			patches: normalizePatches(parsed),
			raw: rawText
		}
	}

	if (looksLikePatch(parsed)) {
		return {
			kind: "legacy",
			generation: "patch-array",
			id: contentId("patch-object", rawText),
			author: "legacy-patch",
			patches: normalizePatches([parsed]),
			raw: rawText
		}
	}

	throw new WireFormatError(rawText, "unsupported envelope shape")
}

/**
 * Old line protocol: one or more tab-separated records
 * `PSYNC0\t<author>\t<op>\t<escaped-path>\t<json-value>`.
 * It has no sequence marker, which is exactly why v2 added `seq`.
 */
function decodeLegacyLine(text: string): LegacyDelta {
	const lines = text
		.split(/\r?\n/)
		.map(line => line.trim())
		.filter(line => line.length > 0)
	const patches: SyncPatch[] = []
	let author = "legacy-line"
	for (const line of lines) {
		const parts = line.split("\t")
		if (parts.length < 4 || parts[0] !== LEGACY_LINE_PREFIX) {
			throw new WireFormatError(
				text,
				"malformed " + LEGACY_LINE_PREFIX + " record"
			)
		}
		if (parts[1]) author = parts[1]
		const op = parts[2]
		const path = parsePathSegments(parts[3] ?? "")
		const valueText = parts.slice(4).join("\t")
		const patch: SyncPatch = {op, path}
		if (op === "add" || op === "replace") {
			try {
				patch.value = JSON.parse(valueText)
			} catch {
				patch.value = valueText
			}
		}
		patches.push(patch)
	}
	return {
		kind: "legacy",
		generation: "legacy-line",
		id: contentId("legacy-line", text),
		author,
		patches,
		raw: text
	}
}
