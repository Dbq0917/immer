/**
 * Small, dependency-free applier for the JSON-Patch-shaped increments used by
 * the sync engine (the same shape Immer's `enablePatches` plugin emits).
 *
 * The engine stays usable without Immer; the optional Immer adapter in
 * `./immer.ts` can both generate these patches from draft mutations and apply
 * them through `applyPatches`.
 */

import {formatPath, pathKey, type PathSegment, type SyncPatch} from "./protocol"

export class PatchApplyError extends Error {
	constructor(
		readonly patch: SyncPatch,
		reason: string
	) {
		super(
			`Cannot apply ${patch.op} patch at ${formatPath(patch.path) || "<root>"}: ${reason}`
		)
		this.name = "PatchApplyError"
	}
}

export function cloneJson<T>(value: T): T {
	if (typeof structuredClone === "function") return structuredClone(value)
	return JSON.parse(JSON.stringify(value)) as T
}

function isContainer(
	value: unknown
): value is Record<string, unknown> | unknown[] {
	return typeof value === "object" && value !== null
}

function segmentIndex(segment: PathSegment): number {
	const index = typeof segment === "number" ? segment : Number(segment)
	if (!Number.isInteger(index) || index < 0) {
		throw new PatchApplyError(
			{op: "?", path: []},
			`invalid array index ${String(segment)}`
		)
	}
	return index
}

interface ParentRef {
	parent: Record<string, unknown> | unknown[]
	key: PathSegment
}

function resolveParent(
	root: unknown,
	path: readonly PathSegment[],
	patch: SyncPatch
): ParentRef {
	if (path.length === 0) {
		throw new PatchApplyError(patch, "root patch is handled separately")
	}
	let cursor: unknown = root
	for (let i = 0; i < path.length - 1; i++) {
		const segment = path[i]
		if (!isContainer(cursor) || !(String(segment) in (cursor as object))) {
			throw new PatchApplyError(
				patch,
				`path doesn't resolve at ${formatPath(path.slice(0, i + 1))}`
			)
		}
		cursor = (cursor as Record<string | number, unknown>)[
			segment as string | number
		]
	}
	const key = path[path.length - 1]
	if (!isContainer(cursor)) {
		throw new PatchApplyError(
			patch,
			`parent at ${formatPath(path.slice(0, -1))} is not an object or array`
		)
	}
	return {parent: cursor, key}
}

/** Apply one patch to a mutable root clone. Returns the (possibly new) root. */
function applyOne(root: unknown, patch: SyncPatch): unknown {
	const {op, path} = patch
	if (path.length === 0) {
		if (op === "replace") return cloneJson(patch.value)
		throw new PatchApplyError(
			patch,
			`${op} is not supported on the root document`
		)
	}
	const {parent, key} = resolveParent(root, path, patch)

	if (Array.isArray(parent)) {
		const index = segmentIndex(key)
		switch (op) {
			case "add":
				if (index > parent.length) {
					throw new PatchApplyError(
						patch,
						`add index ${index} is out of range (length ${parent.length})`
					)
				}
				parent.splice(index, 0, cloneJson(patch.value))
				return root
			case "replace":
				if (index >= parent.length) {
					throw new PatchApplyError(
						patch,
						`replace index ${index} is out of range (length ${parent.length})`
					)
				}
				parent[index] = cloneJson(patch.value)
				return root
			case "remove":
				if (index >= parent.length) {
					throw new PatchApplyError(
						patch,
						`remove index ${index} is out of range (length ${parent.length})`
					)
				}
				parent.splice(index, 1)
				return root
			default:
				throw new PatchApplyError(patch, `unsupported patch operation "${op}"`)
		}
	}

	const objectParent = parent as Record<string, unknown>
	const objectKey = String(key)
	switch (op) {
		case "add":
		case "replace":
			if (
				op === "replace" &&
				!Object.prototype.hasOwnProperty.call(objectParent, objectKey)
			) {
				throw new PatchApplyError(
					patch,
					`replace target ${formatPath(path)} does not exist`
				)
			}
			objectParent[objectKey] = cloneJson(patch.value)
			return root
		case "remove":
			if (!Object.prototype.hasOwnProperty.call(objectParent, objectKey)) {
				throw new PatchApplyError(
					patch,
					`remove target ${formatPath(path)} does not exist`
				)
			}
			delete objectParent[objectKey]
			return root
		default:
			throw new PatchApplyError(patch, `unsupported patch operation "${op}"`)
	}
}

/** Apply a batch of patches to an immutable document, returning the next doc. */
export function applyPatchesToDoc<T>(doc: T, patches: readonly SyncPatch[]): T {
	let root: unknown = cloneJson(doc)
	for (const patch of patches) {
		root = applyOne(root, patch)
	}
	return root as T
}

export function patchPaths(patches: readonly SyncPatch[]): PathSegment[][] {
	return patches.map(patch => [...patch.path])
}

/**
 * Two patch paths collide when they name the same leaf or one targets a
 * container that contains the other's target (segment-aware prefix match).
 * `title` vs `subtitle` do not collide; `rows/0/name` vs `rows/0/age` do not;
 * `rows` (whole-array replace) vs `rows/0/name` do.
 */
export function pathsOverlap(
	a: readonly PathSegment[],
	b: readonly PathSegment[]
): boolean {
	if (a.length === 0 || b.length === 0) return true
	const common = Math.min(a.length, b.length)
	for (let i = 0; i < common; i++) {
		if (String(a[i]) !== String(b[i])) return false
	}
	return true
}

export interface PathOverlap {
	incomingPath: PathSegment[]
	priorPath: PathSegment[]
}

/** Find the first overlapping path pair between two patch batches. */
export function findPathOverlap(
	incoming: readonly SyncPatch[],
	prior: readonly SyncPatch[]
): PathOverlap | null {
	for (const incomingPatch of incoming) {
		for (const priorPatch of prior) {
			if (pathsOverlap(incomingPatch.path, priorPatch.path)) {
				return {
					incomingPath: [...incomingPatch.path],
					priorPath: [...priorPatch.path]
				}
			}
		}
	}
	return null
}

export function getValueAtPath(
	doc: unknown,
	path: readonly PathSegment[]
): {found: boolean; value: unknown} {
	let cursor: unknown = doc
	for (const segment of path) {
		if (!isContainer(cursor) || !(String(segment) in (cursor as object))) {
			return {found: false, value: undefined}
		}
		cursor = (cursor as Record<string | number, unknown>)[
			segment as string | number
		]
	}
	return {found: true, value: cursor}
}

/** Value an increment writes at a given path (for conflict reporting). */
export function valueWrittenAtPath(
	patches: readonly SyncPatch[],
	path: readonly PathSegment[]
): {found: boolean; value: unknown} {
	const key = pathKey(path)
	for (const patch of patches) {
		if (
			pathKey(patch.path) === key &&
			(patch.op === "add" || patch.op === "replace")
		) {
			return {found: true, value: patch.value}
		}
	}
	return {found: false, value: undefined}
}
