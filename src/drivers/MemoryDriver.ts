/**
 * Memory queue driver — in-process queue for development and tests.
 */

import type { ResolvedRetention } from "../Job.js";
import { DEFAULT_PRIORITY, DEFAULT_QUEUE } from "../Job.js";
import {
	type JobLookup,
	type JobRecord,
	type QueueDriver,
	queueOf,
} from "../QueueManager.js";
import { snapshot } from "../record.js";

function priorityOf(job: JobRecord): number {
	return job.priority ?? DEFAULT_PRIORITY;
}

/** Taken slots a lane may hold before it lets go of them. */
const COMPACT_FROM = 1024;

/** The waiting jobs of one priority, oldest first. */
interface Lane {
	readonly priority: number;
	jobs: Array<JobRecord | undefined>;
	/** Where the oldest job is: the slots before it were taken already. */
	head: number;
}

/**
 * The waiting jobs of one queue. A pop takes the oldest job of the lowest
 * priority number without reading the others: looking through the whole queue
 * and moving what follows made draining it quadratic.
 */
class PendingQueue {
	/** Lowest priority number first. A lane left empty is dropped. */
	#lanes: Lane[] = [];
	#size = 0;

	get size(): number {
		return this.#size;
	}

	push(job: JobRecord): void {
		const priority = priorityOf(job);
		let index = 0;
		while (index < this.#lanes.length) {
			const lane = this.#lanes[index];
			if (lane === undefined || lane.priority >= priority) break;
			index++;
		}
		const found = this.#lanes[index];
		if (found !== undefined && found.priority === priority) {
			found.jobs.push(job);
		} else {
			this.#lanes.splice(index, 0, { priority, jobs: [job], head: 0 });
		}
		this.#size++;
	}

	pop(): JobRecord | undefined {
		const lane = this.#lanes[0];
		if (lane === undefined) return undefined;
		const job = lane.jobs[lane.head];
		// Let go of now: the job must not stay in memory until the lane is.
		lane.jobs[lane.head] = undefined;
		lane.head++;
		this.#size--;
		if (lane.head === lane.jobs.length) {
			this.#lanes.shift();
		} else if (lane.head >= COMPACT_FROM && lane.head * 2 >= lane.jobs.length) {
			lane.jobs = lane.jobs.slice(lane.head);
			lane.head = 0;
		}
		return job;
	}
}

export class MemoryDriver implements QueueDriver {
	/** One per named queue, created on first use. */
	#pending: Map<string, PendingQueue> = new Map();
	/**
	 * Jobs whose `runAt` has not arrived, oldest deadline first.
	 *
	 * Kept apart from the queues rather than filtered on the way out: a delayed
	 * job at the head of a list would otherwise be skipped over on every poll,
	 * and a queue whose head is not due would look empty while it is not.
	 */
	#delayed: JobRecord[] = [];
	#failedJobs: JobRecord[] = [];
	#maxFailedJobs: number;
	/** Dedup id → the job holding it, and until when (epoch ms) if it expires. */
	#dedup: Map<string, { jobId: string; expiresAt?: number }> = new Map();
	/**
	 * Every job `getJob` can answer: those waiting or running, and the finished
	 * ones their retention keeps.
	 */
	#lookup: Map<string, JobLookup> = new Map();
	/**
	 * Finished job ids kept by a retention, oldest first, per status and queue
	 * — the set a `count` or an `age` prunes, as upstream prunes a queue's
	 * history whatever the job class.
	 */
	#history: Map<string, string[]> = new Map();

	constructor(options?: { maxFailedJobs?: number }) {
		this.#maxFailedJobs = options?.maxFailedJobs ?? 1000;
	}

	#queue(name: string): PendingQueue {
		const existing = this.#pending.get(name);
		if (existing !== undefined) return existing;
		const created = new PendingQueue();
		this.#pending.set(name, created);
		return created;
	}

	/** Move everything whose delay has elapsed into its queue. */
	#promoteDue(now = Date.now()): void {
		// Sorted by deadline: those due are the first ones.
		const due = this.#delayedUntil(now);
		if (due === 0) return;
		for (const job of this.#delayed.splice(0, due)) {
			job.runAt = undefined;
			this.#queue(queueOf(job)).push(job);
		}
	}

	/** How many delayed jobs have their deadline at `time` or before. */
	#delayedUntil(time: number): number {
		let low = 0;
		let high = this.#delayed.length;
		while (low < high) {
			const middle = (low + high) >>> 1;
			if ((this.#delayed[middle]?.runAt ?? 0) <= time) low = middle + 1;
			else high = middle;
		}
		return low;
	}

	/**
	 * Stored as a JSON copy, the way Redis stores it. By reference, a dispatcher
	 * that changed its object after dispatch changed the queued job, and a Date
	 * or a BigInt survived here and nowhere else — tests passed on behaviour
	 * production does not have.
	 */
	async push(job: JobRecord): Promise<string | undefined> {
		// Copied before the dedup id is taken: a job JSON cannot carry is
		// refused, and a refused job must not hold the id against its retry.
		const stored = snapshot(job);
		const dedup = stored.dedup;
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
				jobId: stored.id,
				expiresAt: dedup.ttl === undefined ? undefined : now + dedup.ttl,
			});
		}
		this.#store(stored);
		return undefined;
	}

	/** Queue a JSON copy made by `snapshot`, or park it until its `runAt`. */
	#store(stored: JobRecord): void {
		this.#lookup.set(stored.id, { status: "pending", data: stored });
		if (stored.runAt !== undefined && stored.runAt > Date.now()) {
			// After those with the same deadline: the oldest of them goes first.
			this.#delayed.splice(this.#delayedUntil(stored.runAt), 0, stored);
			return;
		}
		this.#queue(queueOf(stored)).push(stored);
	}

	/** Let the next job with this dedup id be queued. */
	#release(job: JobRecord): void {
		const id = job.dedup?.id;
		if (id !== undefined && this.#dedup.get(id)?.jobId === job.id) {
			this.#dedup.delete(id);
		}
	}

	async pop(
		queues: readonly string[] = [DEFAULT_QUEUE],
	): Promise<JobRecord | null> {
		this.#promoteDue();
		// In the order given: naming `['critical', 'default']` is how a worker
		// says which queue it would rather drain first.
		// Within a queue the lowest priority number first, and the oldest of
		// those.
		for (const name of queues) {
			const next = this.#pending.get(name)?.pop();
			if (next !== undefined) {
				this.#lookup.set(next.id, { status: "active", data: next });
				return next;
			}
		}
		return null;
	}

	async fail(job: JobRecord, error: string): Promise<void> {
		job.error = error;
		job.status = "failed";
		// Copied before the dedup id is let go: a job JSON cannot carry is
		// refused here, as Redis refuses it, while it still holds its id.
		const failed = snapshot(job);
		this.#release(job);
		this.#failedJobs.push(failed);
		if (this.#failedJobs.length > this.#maxFailedJobs) {
			this.#failedJobs.splice(0, this.#failedJobs.length - this.#maxFailedJobs);
		}
		this.#finish(job, "failed", job.removeOnFail, error);
	}

	async complete(job: JobRecord): Promise<void> {
		this.#release(job);
		this.#finish(job, "completed", job.removeOnComplete);
	}

	/**
	 * Forget a finished job, or keep it for `getJob` and prune its queue's
	 * history by the retention's age and count — upstream's `#storeHistory`.
	 */
	#finish(
		job: JobRecord,
		status: "completed" | "failed",
		retention: ResolvedRetention | undefined,
		error?: string,
	): void {
		if (retention === undefined) {
			this.#lookup.delete(job.id);
			return;
		}
		const now = Date.now();
		this.#lookup.set(job.id, {
			status,
			data: snapshot(job),
			finishedAt: now,
			...(error === undefined ? {} : { error }),
		});
		const key = `${status}:${queueOf(job)}`;
		const ids = this.#history.get(key) ?? [];
		ids.push(job.id);
		this.#history.set(key, ids);
		const prune = (id: string | undefined): void => {
			if (id !== undefined) this.#lookup.delete(id);
		};
		if (retention.maxAge > 0) {
			const cutoff = now - retention.maxAge;
			while (ids.length > 0) {
				const oldest = this.#lookup.get(ids[0] ?? "");
				if (oldest !== undefined && (oldest.finishedAt ?? 0) >= cutoff) break;
				prune(ids.shift());
			}
		}
		if (retention.maxCount > 0) {
			while (ids.length > retention.maxCount) prune(ids.shift());
		}
	}

	async getJob(jobId: string): Promise<JobLookup | null> {
		const found = this.#lookup.get(jobId);
		if (found === undefined) return null;
		const data = snapshot(found.data);
		// Promoted lazily on a pop: a waiting job whose delay is not over is
		// delayed, whichever list it sits in.
		const status =
			found.status === "pending" &&
			data.runAt !== undefined &&
			data.runAt > Date.now()
				? "delayed"
				: found.status;
		return { ...found, status, data };
	}

	/**
	 * Back in its queue, or with the delayed jobs when it carries a backoff.
	 * Its dedup id stays held: the job still exists.
	 */
	async retry(job: JobRecord): Promise<void> {
		job.status = "pending";
		this.#store(snapshot(job));
	}

	async failed(): Promise<JobRecord[]> {
		return this.#failedJobs.map(snapshot);
	}

	/**
	 * The default queue, a delayed job included — the same answer the Redis
	 * driver gives, so a check written against one holds against the other.
	 * Counting every queue here made a drain-before-shutdown loop that passed
	 * in tests wait on the wrong number in production.
	 */
	async size(): Promise<number> {
		return this.sizeOf(DEFAULT_QUEUE);
	}

	/**
	 * One queue, a delayed job included: it is queued, simply not due, and
	 * leaving it out reports an empty queue to anything draining one.
	 */
	async sizeOf(queue: string): Promise<number> {
		const delayed = this.#delayed.filter((job) => queueOf(job) === queue);
		return (this.#pending.get(queue)?.size ?? 0) + delayed.length;
	}
}
