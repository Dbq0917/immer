/**
 * Self-consistent incremental sync for shared page data.
 *
 * See `README.md` in this folder for the protocol contract and the mapping
 * from each sync failure mode to the guarantee that fixes it.
 */

export {
	SYNC_PROTOCOL_NAME,
	SYNC_PROTOCOL_VERSION,
	LEGACY_LINE_PREFIX,
	SyncProtocolError,
	WireFormatError,
	decodeWire,
	encodeWire,
	buildEnvelope,
	normalizePatches,
	randomId,
	fnv1aHex,
	contentId,
	formatPath,
	parsePathSegments,
	escapePathSegment,
	pathKey,
	type SyncPatch,
	type PathSegment,
	type DeltaProposal,
	type SyncEnvelope,
	type WireGeneration,
	type DecodedWire,
	type LegacyDelta,
	type SequencedWire,
	type BuildEnvelopeInput
} from "./protocol"

export {
	PatchApplyError,
	applyPatchesToDoc,
	cloneJson,
	patchPaths,
	pathsOverlap,
	findPathOverlap,
	getValueAtPath,
	valueWrittenAtPath,
	type PathOverlap
} from "./patch"

export {
	MemoryStorage,
	localStorageStorage,
	sessionStorageStorage,
	type StorageLike
} from "./storage"

export {
	SyncReplica,
	createMemoryReplica,
	type SyncReplicaLike,
	type ReceiveResult,
	type GapStatus,
	type GapRange,
	type ConflictRecord,
	type ConflictCandidate,
	type ConflictChoice,
	type ConflictResolution,
	type SyncReplicaEvents,
	type SyncReplicaOptions
} from "./replica"

export {
	SyncHub,
	QueueTransport,
	directTransport,
	type HubTransport,
	type QueuedMessage,
	type SubmitInput,
	type SyncHubOptions
} from "./hub"

export {
	ImmerSyncReplica,
	patchesFromMutation,
	applyImmerPatches,
	type ImmerSyncReplicaOptions
} from "./immer"
