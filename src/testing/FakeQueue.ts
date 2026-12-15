/**
 * In-memory `QueueDriver` for tests — captures every dispatched
 * job and exposes Adonis/Laravel-style `assertPushed` /
 * `assertNotPushed` helpers in the same shape as Rover's
 * `FakeMail`.
 *
 * Not re-exported from the main barrel; reach via
 * `@c9up/bay/testing` so production code never accidentally pulls
 * the fake into a runtime build.
 */

import { AssertionError } from "node:assert";
import { E_BAY_DUPLICATE_JOB_ID, E_BAY_FAKE_JOB_NOT_FOUND } from "../errors.js";
import { DEFAULT_QUEUE } from "../Job.js";
import { type JobRecord, type QueueDriver, queueOf } from "../QueueManager.js";
import { snapshot } from "../record.js";

export interface FakeQueuePredicate {
	/** Custom payload predicate — receives the job's `payload` and
	 *  returns `true` to match. The job name is always taken from the
	 *  positional `name` argument of `assertPushed` / `assertNotPushed`
	 *  — there is no `name` field on the predicate (would create a
	 *  silent override footgun where `assertPushed('a', { name: 'b' })`
	 *  matches 'b' but the error message says 'a'). */
	payloadMatches?: (payload: unknown) => boolean;
}

export type FakeQueuePredicateArg =
	| FakeQueuePredicate
	| ((job: JobRecord) => boolean);

export class FakeQueue implements QueueDriver {
	#pushed: JobRecord[] = [];
	/** Dedup id → the id of the job holding it, as the memory driver keeps it. */
	#dedup: Map<string, { jobId: string; expiresAt: number | undefined }> =
		new Map();

	/**
	 * Captured as a JSON copy and deduplicated, the way both real drivers
	 * store a job. By reference, a payload changed after dispatch changed the
	 * captured job, and two dispatches under one dedup id captured two jobs:
	 * `assertPushed` passed on behaviour production does not have.
	 */
	async push(job: JobRecord): Promise<string | undefined> {
		// Reject duplicate ids to surface the most common test-fixture
		// mistake — two `makeJob({ id: 'x' })` reused across pushes
		// silently corrupts later `fail`/`complete`/`retry` lookups.
		if (this.#pushed.some((j) => j.id === job.id)) {
			throw new E_BAY_DUPLICATE_JOB_ID([job.id]);
		}
		// Copied before the dedup id is taken, as the memory driver does: a
		// refused job must not hold the id against its corrected retry.
		const captured = snapshot(job);
		const dedup = captured.dedup;
		if (dedup !== undefined) {
			const now = Date.now();
			const held = this.#dedup.get(dedup.id);
			if (held && (held.expiresAt === undefined || held.expiresAt > now)) {
				if (dedup.extend && dedup.ttl !== undefined) {
					held.expiresAt = now + dedup.ttl;
				}
				return held.jobId;
			}
			this.#dedup.set(dedup.id, {
				jobId: captured.id,
				expiresAt: dedup.ttl === undefined ? undefined : now + dedup.ttl,
			});
		}
		this.#pushed.push(captured);
		return undefined;
	}

	/** Let the next job with this dedup id be captured. */
	#release(job: JobRecord): void {
		const id = job.dedup?.id;
		if (id !== undefined && this.#dedup.get(id)?.jobId === job.id) {
			this.#dedup.delete(id);
		}
	}

	/** Always returns `null` — fake queues never auto-dispatch.
	 *  Tests that need handler execution should use the memory
	 *  driver directly. */
	/**
	 * Always empty: this fake captures what was dispatched, it does not run it.
	 *
	 * The parameter is declared so the queue names a caller asks for are part of
	 * the signature a test reads, even though nothing here serves them.
	 */
	async pop(_queues?: readonly string[]): Promise<JobRecord | null> {
		return null;
	}

	async fail(job: JobRecord, error: string): Promise<void> {
		const found = this.#requireJob(job, "fail");
		found.status = "failed";
		found.error = error;
		this.#release(found);
	}

	async complete(job: JobRecord): Promise<void> {
		const found = this.#requireJob(job, "complete");
		found.status = "completed";
		found.processedAt = Date.now();
		this.#release(found);
	}

	async retry(job: JobRecord): Promise<void> {
		const found = this.#requireJob(job, "retry");
		// `attempts` is the WORKER's counter, not the driver's: `processOne`
		// increments it before it calls this, and neither real driver touches it
		// again. Incrementing here counted the same attempt twice, so a fake
		// exhausted `maxAttempts` in half the tries the real queue takes — a
		// test double that disagrees with what it stands in for. The capture
		// is a copy now, so the worker's count is taken from the record it
		// hands back, as a real driver stores it.
		found.attempts = job.attempts;
		found.unknownCount = job.unknownCount;
		found.status = "pending";
		// Reset transient state from the prior failure so a retried
		// job's invariants match a fresh push (a real driver would
		// either drop these on requeue or rely on the worker to clear
		// them — we mirror "drop").
		found.error = undefined;
		found.processedAt = undefined;
		// The backoff the worker computed: a real driver parks the job until
		// then, and a test reads it here.
		found.runAt = job.runAt;
	}

	/** Look up the captured copy of a job by id. Throws when the id
	 *  isn't present — silent no-op on a missing job is the most
	 *  insidious test bug (caller's local job ref shows the new
	 *  status while the FakeQueue's internal capture is unchanged). */
	#requireJob(job: JobRecord, verb: string): JobRecord {
		const found = this.#pushed.find((j) => j.id === job.id);
		if (!found) {
			throw new E_BAY_FAKE_JOB_NOT_FOUND([verb, job.id]);
		}
		return found;
	}

	async failed(): Promise<JobRecord[]> {
		return this.#pushed.filter((j) => j.status === "failed").map(snapshot);
	}

	/** Pending jobs on the default queue, like the real drivers. */
	async size(): Promise<number> {
		return this.sizeOf(DEFAULT_QUEUE);
	}

	/** Pending jobs on `queue`. */
	async sizeOf(queue: string): Promise<number> {
		return this.#pushed.filter(
			(j) => j.status === "pending" && queueOf(j) === queue,
		).length;
	}

	/**
	 * Defensive snapshot of every captured job. Each entry is a deep
	 * copy so test-side mutations, payload included, can't bleed back
	 * into the internal capture store — avoids cross-test contamination.
	 */
	getPushed(): JobRecord[] {
		return this.#pushed.map(snapshot);
	}

	reset(): void {
		this.#pushed = [];
		this.#dedup.clear();
	}

	assertPushed(name: string, predicate?: FakeQueuePredicateArg): void {
		const match = makeMatcher(name, predicate);
		if (this.#pushed.some(match)) return;
		// node:assert's error, as the library's fake throws: a test runner
		// reports it as a failed assertion, not as a crash.
		throw new AssertionError({
			message: `queue.assertPushed('${name}'${describePredicate(predicate)}) failed — no captured job matches.\n${describeCaptured(this.#pushed)}`,
			stackStartFn: this.assertPushed,
		});
	}

	assertNotPushed(name: string, predicate?: FakeQueuePredicateArg): void {
		const match = makeMatcher(name, predicate);
		const found = this.#pushed.find(match);
		if (!found) return;
		throw new AssertionError({
			message: `queue.assertNotPushed('${name}'${describePredicate(predicate)}) failed — at least one captured job matches.\n${describeCaptured(this.#pushed)}`,
			stackStartFn: this.assertNotPushed,
		});
	}
}

function makeMatcher(
	name: string,
	predicate: FakeQueuePredicateArg | undefined,
): (j: JobRecord) => boolean {
	// Function-form predicate — caller does ALL the matching, the
	// `name` arg is still a hard prerequisite.
	if (typeof predicate === "function") {
		return (j) => j.name === name && predicate(j);
	}
	if (predicate === undefined) {
		return (j) => j.name === name;
	}
	// Object-form: positional `name` is the contract; the predicate
	// narrows further via `payloadMatches`.
	return (j) => {
		if (j.name !== name) return false;
		if (predicate.payloadMatches && !predicate.payloadMatches(j.payload)) {
			return false;
		}
		return true;
	};
}

function describePredicate(
	predicate: FakeQueuePredicateArg | undefined,
): string {
	if (predicate === undefined) return "";
	if (typeof predicate === "function") return ", <function predicate>";
	// Empty object collapses to a name-only match — say so explicitly
	// so a mistaken `assertPushed('x', {})` is not mistaken for "I'm
	// narrowing by some predicate I forgot to fill in".
	if (Object.keys(predicate).length === 0)
		return ", <empty predicate (name-only)>";
	return `, ${JSON.stringify(predicate)}`;
}

function describeCaptured(captured: JobRecord[]): string {
	if (captured.length === 0) return "Captured: (none)";
	const lines = captured.map(
		(j, i) =>
			`  [${i}] name="${j.name}" status=${j.status} attempts=${j.attempts}/${j.maxAttempts}`,
	);
	return `Captured (${captured.length}):\n${lines.join("\n")}`;
}
