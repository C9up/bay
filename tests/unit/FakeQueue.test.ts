import { describe, expect, it } from "vitest";
import { type JobRecord, QueueManager } from "../../src/QueueManager.js";
import { FakeQueue } from "../../src/testing/FakeQueue.js";

/** Narrow away null/undefined without a `!` assertion (which lies to the compiler). */
function defined<T>(value: T | null | undefined): T {
	if (value == null) throw new Error("expected a defined value");
	return value;
}

function makeJob(overrides: Partial<JobRecord> = {}): JobRecord {
	return {
		id: overrides.id ?? `job_${Math.random().toString(36).slice(2)}`,
		name: overrides.name ?? "send-email",
		payload: overrides.payload ?? { to: "user@x.com" },
		attempts: overrides.attempts ?? 0,
		maxAttempts: overrides.maxAttempts ?? 3,
		status: overrides.status ?? "pending",
		error: overrides.error,
		createdAt: overrides.createdAt ?? Date.now(),
		processedAt: overrides.processedAt,
	};
}

describe("FakeQueue — QueueDriver surface", () => {
	it("push captures the job", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "send-email" }));
		expect(q.getPushed()).toHaveLength(1);
		expect(defined(q.getPushed()[0]).name).toBe("send-email");
	});

	it("pop always returns null (fakes never auto-dispatch)", async () => {
		const q = new FakeQueue();
		await q.push(makeJob());
		expect(await q.pop()).toBeNull();
	});

	it("fail mutates the captured copy to status=failed", async () => {
		const q = new FakeQueue();
		const job = makeJob({ id: "job_1" });
		await q.push(job);
		await q.fail(job, "boom");
		const captured = defined(q.getPushed()[0]);
		expect(captured.status).toBe("failed");
		expect(captured.error).toBe("boom");
	});

	it("complete sets status=completed + processedAt", async () => {
		const q = new FakeQueue();
		const job = makeJob({ id: "job_2" });
		await q.push(job);
		await q.complete(job);
		const captured = defined(q.getPushed()[0]);
		expect(captured.status).toBe("completed");
		expect(typeof captured.processedAt).toBe("number");
	});

	it("retry resets to pending and clears error/processedAt, leaving attempts alone", async () => {
		const q = new FakeQueue();
		const job = makeJob({
			id: "job_3",
			attempts: 1,
			status: "failed",
			error: "prior failure",
			processedAt: 12345,
		});
		await q.push(job);
		await q.retry(job);
		const captured = defined(q.getPushed()[0]);
		// The worker owns this counter — `processOne` has already incremented it
		// by the time a driver sees the job, and neither real driver adds to it.
		expect(captured.attempts).toBe(1);
		expect(captured.status).toBe("pending");
		// M2 review fix: a pending job carrying a stale `error` string
		// and `processedAt` violates the job state-machine invariant.
		expect(captured.error).toBeUndefined();
		expect(captured.processedAt).toBeUndefined();
	});

	it("push refuses a record Redis could not store", async () => {
		const q = new FakeQueue();
		await expect(q.push(makeJob({ maxAttempts: 0 }))).rejects.toMatchObject({
			code: "E_BAY_UNSERIALIZABLE_JOB",
		});
	});

	it("push rejects duplicate ids", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ id: "dup" }));
		await expect(q.push(makeJob({ id: "dup" }))).rejects.toThrow(
			expect.objectContaining({
				code: "E_BAY_DUPLICATE_JOB_ID",
				message: expect.stringMatching(/duplicate job id/),
			}),
		);
	});

	it("fail throws when job id is not in the queue", async () => {
		const q = new FakeQueue();
		const orphan = makeJob({ id: "never-pushed" });
		await expect(q.fail(orphan, "oops")).rejects.toThrow(
			expect.objectContaining({
				code: "E_BAY_FAKE_JOB_NOT_FOUND",
				message: expect.stringMatching(/not in the queue/),
			}),
		);
	});

	it("complete throws when job id is not in the queue", async () => {
		const q = new FakeQueue();
		const orphan = makeJob({ id: "never-pushed" });
		await expect(q.complete(orphan)).rejects.toThrow(/not in the queue/);
	});

	it("retry throws when job id is not in the queue", async () => {
		const q = new FakeQueue();
		const orphan = makeJob({ id: "never-pushed" });
		await expect(q.retry(orphan)).rejects.toThrow(/not in the queue/);
	});

	it("failed returns only failed jobs", async () => {
		const q = new FakeQueue();
		const a = makeJob({ id: "a" });
		const b = makeJob({ id: "b" });
		await q.push(a);
		await q.push(b);
		await q.fail(a, "oops");
		const failed = await q.failed();
		expect(failed).toHaveLength(1);
		expect(defined(failed[0]).id).toBe("a");
	});

	it("size counts only pending jobs", async () => {
		const q = new FakeQueue();
		const a = makeJob({ id: "a" });
		const b = makeJob({ id: "b" });
		await q.push(a);
		await q.push(b);
		expect(await q.size()).toBe(2);
		await q.complete(a);
		expect(await q.size()).toBe(1);
	});
});

describe("FakeQueue — testing helpers", () => {
	it("getPushed returns a defensive snapshot (mutations do not leak back)", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "a" }));
		const snapshot = q.getPushed();
		defined(snapshot[0]).name = "mutated";
		expect(defined(q.getPushed()[0]).name).toBe("a");
	});

	it("reset clears the captured array", async () => {
		const q = new FakeQueue();
		await q.push(makeJob());
		await q.push(makeJob());
		expect(q.getPushed()).toHaveLength(2);
		q.reset();
		expect(q.getPushed()).toHaveLength(0);
	});
});

describe("FakeQueue — assertPushed", () => {
	it("passes when a job with the given name was pushed", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "send-email" }));
		expect(() => q.assertPushed("send-email")).not.toThrow();
	});

	it("throws when no job matches the name", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "send-email" }));
		expect(() => q.assertPushed("process-payment")).toThrow(
			expect.objectContaining({
				name: "AssertionError",
				code: "ERR_ASSERTION",
				message: expect.stringMatching(/no captured job matches/),
			}),
		);
	});

	it("payloadMatches narrows further", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "notify", payload: { userId: 1 } }));
		await q.push(makeJob({ name: "notify", payload: { userId: 2 } }));
		expect(() =>
			q.assertPushed("notify", {
				payloadMatches: (p) => Reflect.get(Object(p), "userId") === 2,
			}),
		).not.toThrow();
		expect(() =>
			q.assertPushed("notify", {
				payloadMatches: (p) => Reflect.get(Object(p), "userId") === 99,
			}),
		).toThrow(/no captured job matches/);
	});

	it("function predicate gives full job access", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "retry-me", attempts: 3 }));
		expect(() =>
			q.assertPushed("retry-me", (j) => j.attempts >= 3),
		).not.toThrow();
		expect(() => q.assertPushed("retry-me", (j) => j.attempts > 10)).toThrow(
			/no captured job matches/,
		);
	});

	it("error message includes captured job summary", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "send-email" }));
		let err: unknown;
		try {
			q.assertPushed("does-not-exist");
		} catch (e) {
			err = e;
		}
		expect(String(err)).toContain("Captured (1)");
		expect(String(err)).toContain("send-email");
	});

	it("error message flags an empty-object predicate as name-only", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "send-email" }));
		let err: unknown;
		try {
			q.assertPushed("does-not-exist", {});
		} catch (e) {
			err = e;
		}
		// FakeQueue.ts describePredicate() empty-object branch — clarifies
		// to the reader that {} predicate collapses to name-only match.
		expect(String(err)).toContain("empty predicate (name-only)");
	});
});

describe("FakeQueue — assertNotPushed", () => {
	it("passes when no job matches the name", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "a" }));
		expect(() => q.assertNotPushed("b")).not.toThrow();
	});

	it("throws when at least one job matches", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "a" }));
		expect(() => q.assertNotPushed("a")).toThrow(
			expect.objectContaining({
				name: "AssertionError",
				code: "ERR_ASSERTION",
				message: expect.stringMatching(/at least one captured job matches/),
			}),
		);
	});

	it("payloadMatches narrows the negative assertion", async () => {
		const q = new FakeQueue();
		await q.push(makeJob({ name: "notify", payload: { userId: 1 } }));
		expect(() =>
			q.assertNotPushed("notify", {
				payloadMatches: (p) => Reflect.get(Object(p), "userId") === 99,
			}),
		).not.toThrow();
		expect(() =>
			q.assertNotPushed("notify", {
				payloadMatches: (p) => Reflect.get(Object(p), "userId") === 1,
			}),
		).toThrow(/at least one captured job matches/);
	});
});

describe("FakeQueue — agrees with the real drivers", () => {
	it("queues one job for two dispatches under the same dedup id", async () => {
		const fake = new FakeQueue();
		const queue = new QueueManager(fake);
		const first = await queue.dispatch(
			"mail",
			{ n: 1 },
			{ dedup: { id: "x" } },
		);
		const second = await queue.dispatch(
			"mail",
			{ n: 2 },
			{ dedup: { id: "x" } },
		);

		// Both real drivers answer the holder's id and queue nothing new.
		expect(second).toBe(first);
		expect(fake.getPushed()).toHaveLength(1);
		expect(() =>
			fake.assertNotPushed("mail", {
				payloadMatches: (payload) =>
					typeof payload === "object" &&
					payload !== null &&
					Reflect.get(payload, "n") === 2,
			}),
		).not.toThrow();
	});

	it("frees the dedup id once the holder completes", async () => {
		const fake = new FakeQueue();
		const queue = new QueueManager(fake);
		const first = await queue.dispatch("mail", {}, { dedup: { id: "x" } });
		const held = defined(fake.getPushed()[0]);
		await fake.complete(held);
		const second = await queue.dispatch("mail", {}, { dedup: { id: "x" } });

		expect(second).not.toBe(first);
		expect(fake.getPushed()).toHaveLength(2);
	});

	it("leaves the dedup id free when it refuses a dispatch", async () => {
		const fake = new FakeQueue();
		const queue = new QueueManager(fake);
		await expect(
			queue.dispatch("mail", { n: 1n }, { dedup: { id: "x" } }),
		).rejects.toThrow(/BigInt/);

		const id = await queue.dispatch("mail", { n: 1 }, { dedup: { id: "x" } });

		expect(fake.getPushed().map((job) => job.id)).toEqual([id]);
		fake.assertPushed("mail", {
			payloadMatches: (payload) =>
				typeof payload === "object" &&
				payload !== null &&
				Reflect.get(payload, "n") === 1,
		});
	});

	it("captures the payload as dispatched, not as later mutated", async () => {
		const fake = new FakeQueue();
		const queue = new QueueManager(fake);
		const payload = { a: 1 };
		await queue.dispatch("mail", payload);
		payload.a = 2;

		expect(defined(fake.getPushed()[0]).payload).toEqual({ a: 1 });
		const nested = defined(fake.getPushed()[0]).payload;
		if (typeof nested === "object" && nested !== null) {
			Reflect.set(nested, "a", 3);
		}
		expect(defined(fake.getPushed()[0]).payload).toEqual({ a: 1 });
	});

	it("keeps the runAt a retry carries, so a backoff can be observed", async () => {
		const fake = new FakeQueue();
		const job = makeJob({ id: "r" });
		await fake.push(job);
		const later = Date.now() + 60_000;
		await fake.retry({ ...job, attempts: 1, runAt: later });

		const captured = defined(fake.getPushed()[0]);
		expect(captured.runAt).toBe(later);
		expect(captured.attempts).toBe(1);
	});
});
