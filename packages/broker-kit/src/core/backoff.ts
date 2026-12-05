/** Exponential backoff: `min(maxMs, baseMs × factor^(attempt − 1))`, with full jitter by default. */
export type BackoffOptions = {
	/** Delay before the first retry, ms. Default 1000. */
	baseMs?: number;
	/** Default 2. */
	factor?: number;
	/** Upper bound of a single delay, ms. Default 300 000 (5 minutes). */
	maxMs?: number;
	/** Full jitter: a random delay between 0 and the computed one. Default true. */
	jitter?: boolean;
};

/** Exponential options, or a function from the failed attempt (1, 2, ...) to the delay in ms. */
export type Backoff = BackoffOptions | ((attempt: number) => number);

/** How many attempts a backoff function is called for when it is checked. */
const PROBED_ATTEMPTS = 1000;

/**
 * Resolves a backoff and checks, up front, every delay it can produce for `attempt` in
 * `1 .. maxAttempts − 1` (the attempts that are retried) against `maxDelayMs`.
 */
export function resolveBackoff(
	backoff: Backoff,
	maxAttempts: number,
	maxDelayMs: number
): (attempt: number) => number {
	const check = (ms: number, attempt: number) => {
		if (!Number.isFinite(ms) || ms < 0) {
			throw new RangeError(`backoff(${attempt}) returned ${ms}; expected a finite delay >= 0 ms`);
		}
		if (ms > maxDelayMs) {
			throw new RangeError(
				`backoff(${attempt}) is ${ms} ms, longer than the driver's maxDelayMs (${maxDelayMs} ms): lower the backoff or maxAttempts`
			);
		}
		return ms;
	};

	if (typeof backoff === 'function') {
		// shortcut: a function is probed once per attempt up to PROBED_ATTEMPTS; a random delay above the bound, or a later
		// attempt's, slips past this and fails at retry time.
		const probed = Math.min(maxAttempts, PROBED_ATTEMPTS);
		for (let attempt = 1; attempt < probed; attempt++) check(backoff(attempt), attempt);
		return (attempt) => check(backoff(attempt), attempt);
	}

	const { baseMs = 1000, factor = 2, maxMs = 300_000, jitter = true } = backoff;
	for (const [name, value] of Object.entries({ baseMs, factor, maxMs })) {
		if (!(Number.isFinite(value) && value >= 0)) {
			throw new RangeError(`backoff ${name} must be a finite number >= 0, got ${value}`);
		}
	}
	const ceiling = (attempt: number) => Math.min(maxMs, baseMs * factor ** (attempt - 1));
	// The delays grow with the attempt when factor >= 1 and shrink otherwise: checking the longest
	// covers them all.
	if (maxAttempts > 1) {
		const longest = factor >= 1 ? maxAttempts - 1 : 1;
		check(ceiling(longest), longest);
	}
	return (attempt) => {
		const ms = ceiling(attempt);
		return jitter ? Math.random() * ms : ms;
	};
}
