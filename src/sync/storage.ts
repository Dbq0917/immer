/**
 * Storage abstraction for replica persistence. The engine is synchronous and
 * write-through: every applied increment, buffered gap message and open
 * conflict is serialized immediately, so a refresh (or a new tab opening with
 * the same key) restores the exact sync position and can continue instead of
 * falling back to a full-document resave.
 */

export interface StorageLike {
	getItem(key: string): string | null
	setItem(key: string, value: string): void
	removeItem?(key: string): void
}

/** In-memory storage used by tests, Node scripts and SSR. */
export class MemoryStorage implements StorageLike {
	private readonly store = new Map<string, string>()

	getItem(key: string): string | null {
		return this.store.has(key) ? (this.store.get(key) as string) : null
	}

	setItem(key: string, value: string): void {
		this.store.set(key, value)
	}

	removeItem(key: string): void {
		this.store.delete(key)
	}

	clear(): void {
		this.store.clear()
	}

	keys(): string[] {
		return [...this.store.keys()]
	}
}

/** Wrap the browser `localStorage` when available; `null` elsewhere. */
export function localStorageStorage(): StorageLike | null {
	try {
		const storage = globalThis.localStorage as Storage | undefined
		if (!storage) return null
		return {
			getItem: key => storage.getItem(key),
			setItem: (key, value) => storage.setItem(key, value),
			removeItem: key => storage.removeItem(key)
		}
	} catch {
		return null
	}
}

/** Wrap `sessionStorage` (survives a refresh of the same tab). */
export function sessionStorageStorage(): StorageLike | null {
	try {
		const storage = globalThis.sessionStorage as Storage | undefined
		if (!storage) return null
		return {
			getItem: key => storage.getItem(key),
			setItem: (key, value) => storage.setItem(key, value),
			removeItem: key => storage.removeItem(key)
		}
	} catch {
		return null
	}
}
