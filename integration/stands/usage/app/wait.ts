/** Polls until `check` is true; the stand's programs wait for effects instead of sleeping. */
export async function until(check: () => boolean, what: string, ms = 5000) {
	const deadline = Date.now() + ms;
	while (!check()) {
		if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 5));
	}
}
