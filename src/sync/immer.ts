/**
 * Immer adapter for the sync engine. Immer's `produceWithPatches` turns a
 * draft mutation into the exact patch batch carried by a sync envelope, and
 * `applyPatches` can apply received batches against the replica document.
 *
 * The core engine itself has no Immer dependency (it ships a small compatible
 * applier), so the protocol/ordering/conflict logic is testable in isolation;
 * this adapter is the convenient entry point for apps already using Immer.
 */

import {applyPatches, enablePatches, produceWithPatches} from "../immer"
import type {DeltaProposal, SyncPatch} from "./protocol"
import {SyncReplica, type SyncReplicaOptions} from "./replica"

enablePatches()

type ProduceWithPatchesFn = <T>(
	base: T,
	recipe: (draft: T) => void
) => readonly [T, SyncPatch[], SyncPatch[]]

// The public Immer type has curried overloads; pin the two-argument form.
const produceWithPatchesSync =
	produceWithPatches as unknown as ProduceWithPatchesFn

/** Produce Immer patches for a mutation without changing the original doc. */
export function patchesFromMutation<T>(
	doc: T,
	recipe: (draft: T) => void
): SyncPatch[] {
	const [, patches] = produceWithPatchesSync(doc, recipe)
	return patches
}

/** Apply a sync patch batch with Immer's own patch applier. */
export function applyImmerPatches<T>(doc: T, patches: readonly SyncPatch[]): T {
	return applyPatches(doc as any, patches as any) as T
}

export interface ImmerSyncReplicaOptions<T> extends SyncReplicaOptions<T> {
	/** Use Immer's `applyPatches` for incoming deltas. Defaults to true. */
	useImmerApply?: boolean
}

export class ImmerSyncReplica<T = unknown> extends SyncReplica<T> {
	constructor(options: ImmerSyncReplicaOptions<T> = {}) {
		const {useImmerApply = true, applyPatches: customApplier, ...rest} = options
		super({
			...rest,
			applyPatches:
				customApplier ??
				(useImmerApply
					? (doc, patches) => applyImmerPatches(doc, patches)
					: undefined)
		})
	}

	/**
	 * Run an Immer draft mutation on the current document and return the
	 * proposal to submit to the hub. The local document is NOT mutated here;
	 * it advances when the sequenced envelope is broadcast back, so every
	 * replica (including the author) applies deltas in the same total order.
	 */
	edit(
		recipe: (draft: T) => void,
		options: {id?: string; label?: string} = {}
	): DeltaProposal {
		const patches = patchesFromMutation(this.doc, recipe)
		return this.createProposal(patches, options)
	}
}
