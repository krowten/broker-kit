/** The longest a timer waits: longer delays fire at once in every runtime. */
const MAX_TIMER_MS = 2_147_483_647;

/**
 * Throws unless a driver's duration option is a whole number of ms from 1 to `2^31 − 1`: a timer
 * fires at once past that, and Redis and NATS take only whole numbers.
 */
export function assertDurationOption(name: string, value: number): void {
	if (!Number.isInteger(value) || value <= 0 || value > MAX_TIMER_MS) {
		throw new RangeError(
			`${name} must be a whole number of ms above 0 and up to ${MAX_TIMER_MS}, got ${value}`
		);
	}
}
