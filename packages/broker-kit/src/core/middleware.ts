import type { Contract } from '../contract.ts';
import type { Headers } from '../driver.ts';
import type { DecodedMessage } from '../message.ts';

/** What a publish middleware sees: the message before it is sent. */
export type PublishContext = {
	/** The job or event being sent. */
	readonly contract: Contract;
	/** The validated payload (the schema's output). */
	readonly payload: unknown;
	/**
	 * Headers of the outgoing message; changes are sent. The send fails with a `TypeError` on a name
	 * that is not lowercase letters, digits, `.`, `_` and `-`, or a value with a line break, another
	 * control character or a space at its edges: some broker would refuse or change it.
	 */
	headers: Headers;
};

/** What a consume middleware sees: the delivery before the handler runs. */
export type ConsumeContext = {
	/** The job or event being handled. */
	readonly contract: Contract;
	/** The decoded message; `payload` is validated against the contract's schema. */
	readonly message: Omit<DecodedMessage, 'data'> & {
		/** The payload after validation: the schema's output. */
		readonly payload: unknown;
	};
	/** 1 for the first delivery to this group. */
	readonly attempt: number;
	/** The group handling it; `default` for jobs. */
	readonly group: string;
};

/**
 * Wraps publishing and handling. The first middleware in the list is the outermost one. Not
 * calling `next` skips the send (or the handler); throwing counts as a failure.
 */
export type Middleware = {
	/** Runs around every send; `next` sends the message. */
	publish?(ctx: PublishContext, next: () => Promise<void>): Promise<void>;
	/** Runs around every handler call; `next` runs the handler. */
	consume?(ctx: ConsumeContext, next: () => Promise<void>): Promise<void>;
};

type Step<C> = (ctx: C, next: () => Promise<void>) => Promise<void>;

/** Runs `steps` in onion order around `inner`. */
export function compose<C>(steps: Step<C>[], ctx: C, inner: () => Promise<void>): Promise<void> {
	let reached = -1;
	const dispatch = (i: number): Promise<void> => {
		// A second `next()` would send the message, or run the handler, twice.
		if (i <= reached) return Promise.reject(new Error('A middleware called next() more than once'));
		reached = i;
		const step = steps[i];
		return step ? step(ctx, () => dispatch(i + 1)) : inner();
	};
	return dispatch(0);
}
