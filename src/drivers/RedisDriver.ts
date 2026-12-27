/**
 * Redis queue driver — FIFO job queue with a visibility lease.
 *
 * Every move of a job between two places is ONE server-side script, so it
 * happens entirely or not at all:
 * - pop() promotes due delayed jobs, takes the head of a queue into
 *   `processing` and writes its lease, in one step
 * - complete()/fail()/retry() check the caller still holds the lease, then
 *   remove the entry and put it where it goes next, in one step
 * - recoverStale() re-checks the lease and moves an orphaned entry back to
 *   pending (or to failed), in one step per entry
 *
 * Done as separate commands, a job was removed from one list before being
 * written to the next, and a single dropped connection in between lost it for
 * good. Scripts need nothing newer than Redis 2.6.
 *
 * A lease is a token unique to one pop. Only the worker holding that token may
 * renew or settle the job: a worker whose lease lapsed — its job recovered and
 * taken by somebody else — can no longer touch the new owner's claim.
 *
 * Every key a script touches reaches it through KEYS, never ARGV: a key a
 * script builds itself (a lease, a dedup id, a lookup hash) is built from a
 * prefix passed in KEYS. The client applies a connection's `keyPrefix` to
 * KEYS only, and Redis Cluster routes on KEYS only; a key taken from ARGV
 * landed outside the connection's prefix, where no other command looked for
 * it. "None" is an empty ARGV, never an empty key, which the client would turn
 * into the bare connection prefix.
 */

import { createHash, randomUUID } from "node:crypto";
import {
	E_BAY_INCOMPLETE_CONNECTION,
	E_BAY_UNEXPECTED_REPLY,
	E_CONFIGURATION_ERROR,
	E_JOB_STALLED,
} from "../errors.js";
import { DEFAULT_PRIORITY, DEFAULT_QUEUE } from "../Job.js";

/** Priorities run from 1 to this, upstream's scale. */
const PRIORITY_LEVELS = 10;

import type { ResolvedRetention } from "../Job.js";
import {
	type JobLookup,
	type JobRecord,
	type JobStatus,
	type QueueDriver,
	queueOf,
	type StaleRecovery,
} from "../QueueManager.js";
import { parseJob, type Unreadable } from "../record.js";
import { hasEnded } from "../vendor/quasarConnection.js";

/**
 * The commands this driver issues. ioredis and a `@c9up/quasar` connection
 * have every one of them.
 *
 * Scripts run only through EVALSHA, loaded with SCRIPT LOAD when the server
 * does not know them yet, so a client must answer both: EVAL alone is no
 * longer enough. Supply-chain scanners report a `.eval` call as dynamic code
 * execution, and EVALSHA also avoids resending the script on every move.
 */
export interface RedisClient {
	evalsha(
		sha1: string,
		numKeys: number,
		...args: (string | number)[]
	): Promise<unknown>;
	script(subcommand: "LOAD", script: string): Promise<unknown>;
	rpush(key: string, ...values: string[]): Promise<number>;
	zadd(key: string, score: number, member: string): Promise<number | string>;
	lrange(key: string, start: number, stop: number): Promise<string[]>;
}

/** Options for {@link RedisDriver}, reachable from `drivers.redis()` too. */
export interface RedisDriverOptions {
	/** Prefix of every key. A separator is added when missing. Default `queue:`. */
	prefix?: string;
	/** How long a worker owns a job it took, in ms. Default `30_000`. */
	visibilityTimeoutMs?: number;
	/**
	 * How many times a job may be reclaimed from a stalled worker before it is
	 * filed as failed instead of pushed round again. Default `1`, upstream's
	 * default for the same setting.
	 *
	 * Unbounded recovery is a job that kills its worker taking the whole queue
	 * down with it, forever: the crash never reaches the failure path, so
	 * `attempts` never moves and `maxAttempts` never applies.
	 */
	maxStalledCount?: number;
	/** How many failed jobs to keep. Default `1000`. `0` keeps every one. */
	maxFailedJobs?: number;
}

/** A script, with the digest `EVALSHA` addresses it by. */
interface Script {
	lua: string;
	sha: string;
}

/** How many times one call loads its script before giving up. */
const MAX_SCRIPT_LOADS = 5;

function script(lua: string): Script {
	return { lua, sha: createHash("sha1").update(lua).digest("hex") };
}

/**
 * Promote the due delayed jobs of each queue, take the first job found, and
 * lease it — one step, so a recovery pass can never see the job in
 * `processing` without its lease.
 *
 * The id is read straight off the record (`dispatch` writes it first); the
 * decoder is the fallback for a record written in another key order. A record
 * neither can read is taken without a lease, and the caller files it as failed.
 *
 * KEYS: processing, lease prefix, lookup-hash prefix, then the queues' levels.
 * ARGV: now, token, ttl, levels per queue.
 */
const ACQUIRE = script(String.raw`
local processing = KEYS[1]
local lease_prefix = KEYS[2]
local job_prefix = KEYS[3]
local now = ARGV[1]
local token = ARGV[2]
local ttl = ARGV[3]

local function job_id(raw)
  local id = string.match(raw, '^{"id":"([^"\\]+)"')
  if id then return id end
  local ok, decoded = pcall(cjson.decode, raw)
  if ok and type(decoded) == 'table' and type(decoded.id) == 'string' and decoded.id ~= '' then
    return decoded.id
  end
  return nil
end

-- Each queue brings one pending list and one delayed set per priority,
-- most urgent first.
local levels = tonumber(ARGV[4])
for q = 4, #KEYS, levels * 2 do
  for l = 0, levels - 1 do
    local pending = KEYS[q + l * 2]
    local delayed = KEYS[q + l * 2 + 1]
    local due = redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, 100)
    for _, raw in ipairs(due) do
      redis.call('ZREM', delayed, raw)
      redis.call('RPUSH', pending, raw)
    end
  end
  for l = 0, levels - 1 do
    local raw = redis.call('LPOP', KEYS[q + l * 2])
    if raw then
      redis.call('RPUSH', processing, raw)
      local id = job_id(raw)
      if id then
        redis.call('SET', lease_prefix .. id, token, 'PX', ttl)
        if redis.call('EXISTS', job_prefix .. id) == 1 then
          redis.call('HSET', job_prefix .. id, 'status', 'active')
        end
        return { raw, id }
      end
      return { raw }
    end
  end
end
return false
`);

/**
 * A dedup id is stored as `<ttl>:<job id>` — the ttl so `extend` restarts the
 * window the first dispatch opened, the id so only that job releases it. The
 * key is the dedup prefix (a KEYS entry) and the id (an ARGV, empty for none).
 */
const RELEASE_DEDUP = `
local function release_dedup(dedup_prefix, dedup_id, job_id)
  if dedup_id == '' then return end
  local key = dedup_prefix .. dedup_id
  local held = redis.call('GET', key)
  if held and string.match(held, '^%d+:(.*)$') == job_id then
    redis.call('DEL', key)
  end
end
`;

/**
 * What `getJob` reads: a hash per job (`<prefix>job:<id>`) holding its status
 * and its record as last stored. A waiting job's hash follows it through every
 * move; a finished one is deleted, or kept by its retention and pruned with
 * its queue's history (`<prefix>history:<status>:<queue>`, ids oldest first)
 * by age and count — upstream's retention. HMSET, not a multi-field HSET, so
 * Redis 2.6 still runs it.
 */
const JOB_STATE = `
local function waiting(job_prefix, job_id, status, entry)
  if job_id == '' then return end
  local job_key = job_prefix .. job_id
  if redis.call('EXISTS', job_key) == 0 then return end
  redis.call('HMSET', job_key, 'status', status, 'data', entry)
end

local function finish(job_prefix, job_id, history_key, status, entry, keep, max_age, max_count, now, err)
  if job_id == '' then return end
  local job_key = job_prefix .. job_id
  redis.call('DEL', job_key)
  if keep ~= '1' then return end
  redis.call('HMSET', job_key, 'status', status, 'data', entry, 'finishedAt', now)
  if err ~= '' then redis.call('HSET', job_key, 'error', err) end
  max_age = tonumber(max_age)
  max_count = tonumber(max_count)
  if max_age <= 0 and max_count <= 0 then return end
  redis.call('RPUSH', history_key, job_id)
  if max_age > 0 then
    local cutoff = tonumber(now) - max_age
    while true do
      local oldest = redis.call('LINDEX', history_key, 0)
      if not oldest then break end
      local at = redis.call('HGET', job_prefix .. oldest, 'finishedAt')
      if at and tonumber(at) >= cutoff then break end
      redis.call('LPOP', history_key)
      redis.call('DEL', job_prefix .. oldest)
    end
  end
  if max_count > 0 then
    while redis.call('LLEN', history_key) > max_count do
      local oldest = redis.call('LPOP', history_key)
      redis.call('DEL', job_prefix .. oldest)
    end
  end
end
`;

/** A job's lookup hash, flat as HGETALL answers it. */
const GET_JOB = script(`return redis.call('HGETALL', KEYS[1])`);

/**
 * Queue a job unless another holds its dedup id — one step, so two
 * dispatches racing on one id queue one job — and open its lookup hash.
 *
 * KEYS: dedup prefix, destination, lookup hash. ARGV: job id, entry, mode
 * (`list` | `zset`), score, ttl (0 for none), extend (`1` | `0`), status
 * (`pending` | `delayed`), dedup id (empty for none). Answers the holder's id,
 * or false when this job was queued.
 */
const PUSH = script(`
if ARGV[8] ~= '' then
  local dedup_key = KEYS[1] .. ARGV[8]
  local held = redis.call('GET', dedup_key)
  if held then
    local ttl, holder = string.match(held, '^(%d+):(.*)$')
    if holder then
      if ARGV[6] == '1' and tonumber(ttl) > 0 then
        redis.call('PEXPIRE', dedup_key, ttl)
      end
      return holder
    end
  end
  local ttl = tonumber(ARGV[5])
  if ttl > 0 then
    redis.call('SET', dedup_key, ARGV[5] .. ':' .. ARGV[1], 'PX', ttl)
  else
    redis.call('SET', dedup_key, '0:' .. ARGV[1])
  end
end
if ARGV[3] == 'zset' then
  redis.call('ZADD', KEYS[2], ARGV[4], ARGV[2])
else
  redis.call('RPUSH', KEYS[2], ARGV[2])
end
redis.call('DEL', KEYS[3])
redis.call('HMSET', KEYS[3], 'status', ARGV[7], 'data', ARGV[2])
return false
`);

/** Jobs waiting: KEYS alternate a pending list and its delayed set. */
const SIZE = script(`
local total = 0
for i = 1, #KEYS, 2 do
  total = total + redis.call('LLEN', KEYS[i]) + redis.call('ZCARD', KEYS[i + 1])
end
return total
`);

/** Extend a lease, only for the worker that holds it. */
const RENEW = script(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
`);

/**
 * Settle a job the caller holds: drop its entry and lease, and put it where it
 * goes next. A caller whose lease is gone changes nothing.
 *
 * KEYS: lease, processing, destination, dedup prefix, lookup-hash prefix,
 * history list. ARGV: token, stored entry, mode (`complete` | `list` | `zset`
 * | `failed`), new entry, score or failed cap, job id (empty when the entry
 * has no lookup hash), dedup id (empty for none), then the lookup's: record,
 * kept (`1` | `0`), max age, max count, now, error. A job that is done or
 * finally failed lets its dedup id go; a retried one still holds it.
 */
const SETTLE = script(`
${RELEASE_DEDUP}
${JOB_STATE}
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('LREM', KEYS[2], 1, ARGV[2])
redis.call('DEL', KEYS[1])
local mode = ARGV[3]
if mode == 'list' then
  redis.call('RPUSH', KEYS[3], ARGV[4])
elseif mode == 'zset' then
  redis.call('ZADD', KEYS[3], ARGV[5], ARGV[4])
elseif mode == 'failed' then
  redis.call('RPUSH', KEYS[3], ARGV[4])
  local keep = tonumber(ARGV[5])
  if keep > 0 then
    redis.call('LTRIM', KEYS[3], -keep, -1)
  end
end
if mode == 'complete' or mode == 'failed' then
  release_dedup(KEYS[4], ARGV[7], ARGV[6])
  finish(KEYS[5], ARGV[6], KEYS[6], mode == 'complete' and 'completed' or 'failed', ARGV[8], ARGV[9], ARGV[10], ARGV[11], ARGV[12], ARGV[13])
elseif mode == 'zset' then
  waiting(KEYS[5], ARGV[6], 'delayed', ARGV[8])
else
  waiting(KEYS[5], ARGV[6], 'pending', ARGV[8])
end
return 1
`);

/**
 * Move one orphaned entry out of `processing`, unless it is leased after all.
 * The LREM is the claim: of two passes over the same entry, one moves it.
 *
 * KEYS: processing, destination, lease prefix, dedup prefix, lookup-hash
 * prefix, history list. ARGV: stored entry, mode (`list` | `failed`), new
 * entry, failed cap, job id (empty when the entry has no lookup hash), lease
 * id (empty when the record has no id), dedup id (empty for none), then the
 * lookup's: kept (`1` | `0`), max age, max count, now, error.
 */
const RECOVER = script(`
${RELEASE_DEDUP}
${JOB_STATE}
if ARGV[6] ~= '' and redis.call('EXISTS', KEYS[3] .. ARGV[6]) == 1 then
  return 0
end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then
  return 0
end
redis.call('RPUSH', KEYS[2], ARGV[3])
if ARGV[2] == 'failed' then
  local keep = tonumber(ARGV[4])
  if keep > 0 then
    redis.call('LTRIM', KEYS[2], -keep, -1)
  end
  release_dedup(KEYS[4], ARGV[7], ARGV[5])
  finish(KEYS[5], ARGV[5], KEYS[6], 'failed', ARGV[3], ARGV[8], ARGV[9], ARGV[10], ARGV[11], ARGV[12])
else
  waiting(KEYS[5], ARGV[5], 'pending', ARGV[3])
end
return 1
`);

/** What a pop holds: its lease token, and the exact entry it put in processing. */
interface Claim {
	token: string;
	raw: string;
	id: string;
}

/**
 * Where the client comes from. A resolver is what lets a queue name its
 * connection (`quasarConnection("jobs")`) instead of being handed a client:
 * the driver is built synchronously, the first command that needs the client
 * is not.
 */
export type RedisClientSource =
	| RedisClient
	| (() => RedisClient | Promise<RedisClient>);

function checkClient(client: RedisClient): void {
	if (
		typeof client.evalsha === "function" &&
		typeof client.script === "function"
	)
		return;
	throw new E_BAY_INCOMPLETE_CONNECTION([
		"[bay] RedisDriver needs EVALSHA and SCRIPT LOAD (Redis 2.6+): every move of a job is one server-side script, " +
			"so that a dropped connection can never leave it half-moved. ioredis and @c9up/quasar connections have them.",
	]);
}

/**
 * A key prefix that ends in a separator.
 *
 * `:` is Redis's conventional namespace separator; a prefix already ending in
 * one of the usual separators is left alone.
 */
function withSeparator(prefix: string): string {
	if (prefix.length === 0) return prefix;
	return /[:.\-_/]$/.test(prefix) ? prefix : `${prefix}:`;
}

function isNoScript(err: unknown): boolean {
	return err instanceof Error && err.message.startsWith("NOSCRIPT");
}

/** The entry and id the acquire script answered with, or `null` for none. */
function readAcquired(reply: unknown): { raw: string; id?: string } | null {
	if (reply === null || reply === false || reply === undefined) return null;
	if (!Array.isArray(reply) || typeof reply[0] !== "string") {
		throw new E_BAY_UNEXPECTED_REPLY(["acquire"]);
	}
	const id: unknown = reply[1];
	return { raw: reply[0], id: typeof id === "string" ? id : undefined };
}

const JOB_STATUSES: readonly JobStatus[] = [
	"pending",
	"active",
	"delayed",
	"completed",
	"failed",
];

function toJobStatus(value: string | undefined): JobStatus | undefined {
	return JOB_STATUSES.find((status) => status === value);
}

/** A stable id for a record that has none of its own. */
function digestId(raw: string): string {
	return `invalid_${createHash("sha1").update(raw).digest("hex").slice(0, 16)}`;
}

export class RedisDriver implements QueueDriver {
	#source: RedisClientSource;
	#resolved: RedisClient | undefined;
	#pending: Promise<RedisClient> | undefined;
	#prefix: string;
	#visibilityTimeout: number;
	#maxStalledCount: number;
	#maxFailedJobs: number;
	/** This driver instance, as a lease owner. */
	#workerId = randomUUID();
	/**
	 * The lease each record this driver popped is held under. Keyed by the
	 * record object, which is what `QueueManager` hands back to settle it.
	 */
	#claims = new WeakMap<JobRecord, Claim>();

	/**
	 * The client, resolved once. Two workers racing on a cold queue must not
	 * each open their own connection, so the in-flight promise is shared.
	 *
	 * Resolved AGAIN once the client it holds has ended for good: quasar
	 * retires a connection whose retry strategy gave up and hands out a fresh
	 * one, and keeping the dead client failed every queue operation with
	 * "Connection is closed." until restart. NAMED DEVIATION, better than
	 * upstream: Adonis' queue and lock capture `ioConnection` once and keep the
	 * same hole. A client handed in directly is kept whatever its state.
	 */
	async #client(): Promise<RedisClient> {
		if (
			this.#resolved &&
			typeof this.#source === "function" &&
			hasEnded(this.#resolved)
		) {
			this.#resolved = undefined;
		}
		if (this.#resolved) return this.#resolved;
		if (typeof this.#source !== "function") {
			checkClient(this.#source);
			this.#resolved = this.#source;
			return this.#resolved;
		}
		if (!this.#pending) {
			const resolver = this.#source;
			this.#pending = Promise.resolve(resolver())
				.then((client) => {
					checkClient(client);
					this.#resolved = client;
					return client;
				})
				// Cleared on failure too. Clearing only on success left the
				// REJECTED promise cached forever, so one transient outage at
				// startup broke every later call for the life of the process.
				.finally(() => {
					this.#pending = undefined;
				});
		}
		return this.#pending;
	}

	constructor(source: RedisClientSource, options?: RedisDriverOptions) {
		this.#source = source;
		// A client handed in directly can be checked now. A named connection
		// has no client yet — it is checked when the connection resolves.
		if (typeof source !== "function") checkClient(source);
		// Normalised rather than documented: every key is built by concatenation
		// (`${prefix}pending`), so a prefix without a trailing separator yields
		// "myapppending" — unreadable, and able to collide with a neighbouring
		// prefix.
		this.#prefix = withSeparator(options?.prefix ?? "queue:");
		const visibilityTimeout = options?.visibilityTimeoutMs ?? 30_000;
		// `SET … PX <ms>` refuses anything but a positive integer, and a pop that
		// cannot lease would take a job and drop it. Fail closed at config time.
		if (!Number.isInteger(visibilityTimeout) || visibilityTimeout <= 0) {
			throw new E_CONFIGURATION_ERROR([
				`RedisDriver visibilityTimeoutMs must be a positive integer (ms), got ${visibilityTimeout}`,
			]);
		}
		this.#visibilityTimeout = visibilityTimeout;

		const maxStalled = options?.maxStalledCount ?? 1;
		if (!Number.isInteger(maxStalled) || maxStalled < 0) {
			throw new E_CONFIGURATION_ERROR([
				`RedisDriver maxStalledCount must be a non-negative integer, got ${maxStalled}`,
			]);
		}
		this.#maxStalledCount = maxStalled;

		const maxFailed = options?.maxFailedJobs ?? 1000;
		if (!Number.isInteger(maxFailed) || maxFailed < 0) {
			throw new E_CONFIGURATION_ERROR([
				`RedisDriver maxFailedJobs must be a non-negative integer, got ${maxFailed}`,
			]);
		}
		this.#maxFailedJobs = maxFailed;
	}

	/**
	 * Renew a lease at half its length: two chances to be heard before the
	 * deadline, so one slow round-trip does not hand a running job to somebody
	 * else. Read by `QueueManager` while a handler runs.
	 */
	get renewIntervalMs(): number {
		return Math.max(1, Math.floor(this.#visibilityTimeout / 2));
	}

	/**
	 * Where one queue's jobs wait.
	 *
	 * The default queue keeps the key it always had: renaming it would orphan
	 * every job already sitting in `queue:pending` at the moment of an upgrade.
	 */
	#pendingKey(queue: string, priority: number): string {
		const base =
			queue === DEFAULT_QUEUE
				? `${this.#prefix}pending`
				: `${this.#prefix}q:${queue}:pending`;
		// The default priority keeps the bare key, for the same reason.
		return priority === DEFAULT_PRIORITY ? base : `${base}:p${priority}`;
	}
	#delayedKey(queue: string, priority: number): string {
		const base =
			queue === DEFAULT_QUEUE
				? `${this.#prefix}delayed`
				: `${this.#prefix}q:${queue}:delayed`;
		return priority === DEFAULT_PRIORITY ? base : `${base}:p${priority}`;
	}
	/** Where `job` waits: its queue's list at its priority. */
	#pendingOf(job: JobRecord): string {
		return this.#pendingKey(queueOf(job), job.priority ?? DEFAULT_PRIORITY);
	}
	#delayedOf(job: JobRecord): string {
		return this.#delayedKey(queueOf(job), job.priority ?? DEFAULT_PRIORITY);
	}
	/** Every pending list and delayed set of `queue`, most urgent first. */
	#levels(queue: string): string[] {
		const keys: string[] = [];
		for (let priority = 1; priority <= PRIORITY_LEVELS; priority++) {
			keys.push(
				this.#pendingKey(queue, priority),
				this.#delayedKey(queue, priority),
			);
		}
		return keys;
	}
	/** Where dedup ids live; a script appends the id. */
	#dedupPrefix(): string {
		return `${this.#prefix}dedup:`;
	}
	/** The job's dedup id, empty for none — what a script appends. */
	#dedupId(job: JobRecord): string {
		return job.dedup?.id ?? "";
	}
	#processingKey(): string {
		return `${this.#prefix}processing`;
	}
	#failedKey(): string {
		return `${this.#prefix}failed`;
	}
	#leasePrefix(): string {
		return `${this.#prefix}lease:`;
	}
	#leaseKey(jobId: string): string {
		return `${this.#leasePrefix()}${jobId}`;
	}
	#jobPrefix(): string {
		return `${this.#prefix}job:`;
	}
	#jobKey(jobId: string): string {
		return `${this.#jobPrefix()}${jobId}`;
	}
	#historyKey(status: "completed" | "failed", queue: string): string {
		return `${this.#prefix}history:${status}:${queue}`;
	}

	/**
	 * The lookup arguments of a finishing move: kept, max age, max count, now,
	 * error.
	 */
	#retentionArgs(
		retention: ResolvedRetention | undefined,
		error: string,
	): (string | number)[] {
		return [
			retention === undefined ? "0" : "1",
			retention?.maxAge ?? 0,
			retention?.maxCount ?? 0,
			Date.now(),
			error,
		];
	}

	/** Run a script by digest, loading it first only when the server lacks it. */
	async #run(
		client: RedisClient,
		{ lua, sha }: Script,
		keys: string[],
		args: (string | number)[],
	): Promise<unknown> {
		for (let loads = 0; ; loads++) {
			try {
				return await client.evalsha(sha, keys.length, ...keys, ...args);
			} catch (err) {
				// Only "unknown script" is tried again: it means the script did not
				// run, so loading it and running it again is safe. Every other error
				// may have come after the script ran, and running it twice is not.
				// More than once, because the server can forget the script again
				// between the two calls (a restart, a SCRIPT FLUSH).
				if (!isNoScript(err) || loads === MAX_SCRIPT_LOADS) throw err;
			}
			await client.script("LOAD", lua);
		}
	}

	async push(job: JobRecord): Promise<string | undefined> {
		const client = await this.#client();
		const raw = JSON.stringify(job);
		const delayed = job.runAt !== undefined && job.runAt > Date.now();
		// One script, dedup or not: the entry and its lookup hash are written
		// together or not at all.
		const holder = await this.#run(
			client,
			PUSH,
			[
				this.#dedupPrefix(),
				delayed ? this.#delayedOf(job) : this.#pendingOf(job),
				this.#jobKey(job.id),
			],
			[
				job.id,
				raw,
				delayed ? "zset" : "list",
				job.runAt ?? 0,
				job.dedup?.ttl ?? 0,
				job.dedup?.extend ? "1" : "0",
				delayed ? "delayed" : "pending",
				this.#dedupId(job),
			],
		);
		return typeof holder === "string" ? holder : undefined;
	}

	async pop(
		queues: readonly string[] = [DEFAULT_QUEUE],
	): Promise<JobRecord | null> {
		if (queues.length === 0) return null;
		const client = await this.#client();
		const keys = [
			this.#processingKey(),
			this.#leasePrefix(),
			this.#jobPrefix(),
		];
		for (const queue of queues) keys.push(...this.#levels(queue));
		// A record that cannot run is filed and the next one taken, so a run of
		// bad entries does not cost a full idle delay each. Bounded, so a queue
		// of nothing else still returns.
		for (let tries = 0; tries < 100; tries++) {
			const token = `${this.#workerId}:${randomUUID()}`;
			const reply = readAcquired(
				await this.#run(client, ACQUIRE, keys, [
					Date.now(),
					token,
					this.#visibilityTimeout,
					PRIORITY_LEVELS,
				]),
			);
			if (reply === null) return null;
			const parsed = parseJob(reply.raw);
			if (parsed.ok && reply.id !== undefined && parsed.job.id === reply.id) {
				// A promoted job keeps the `runAt` it was delayed with; it is due.
				parsed.job.runAt = undefined;
				this.#claims.set(parsed.job, {
					token,
					raw: reply.raw,
					id: reply.id,
				});
				return parsed.job;
			}
			const unreadable: Unreadable = parsed.ok
				? { reason: "an id the queue could not read", id: parsed.job.id }
				: parsed;
			await this.#quarantine(
				client,
				reply.raw,
				unreadable,
				reply.id === undefined ? undefined : { token, id: reply.id },
			);
		}
		return null;
	}

	/**
	 * File an entry that can never run as failed, with what is wrong with it.
	 *
	 * Deleting it was silent data loss: a record written by a newer version, or
	 * by hand, vanished with nothing to read about it anywhere.
	 */
	async #quarantine(
		client: RedisClient,
		raw: string,
		unreadable: Unreadable,
		held: { token: string; id: string } | undefined,
	): Promise<void> {
		const record = JSON.stringify(this.#deadLetter(raw, unreadable));
		process.stderr.write(
			`[bay] RedisDriver: filed an unreadable job record as failed (${unreadable.reason})\n`,
		);
		if (held) {
			await this.#run(
				client,
				SETTLE,
				[
					this.#leaseKey(held.id),
					this.#processingKey(),
					this.#failedKey(),
					this.#dedupPrefix(),
					this.#jobPrefix(),
					this.#historyKey("failed", DEFAULT_QUEUE),
				],
				[
					held.token,
					raw,
					"failed",
					record,
					this.#maxFailedJobs,
					// No lookup hash and no dedup id: neither can be trusted on
					// a record the queue cannot read.
					"",
					"",
					"",
					...this.#retentionArgs(undefined, ""),
				],
			);
			return;
		}
		await this.#run(
			client,
			RECOVER,
			[
				this.#processingKey(),
				this.#failedKey(),
				this.#leasePrefix(),
				this.#dedupPrefix(),
				this.#jobPrefix(),
				this.#historyKey("failed", DEFAULT_QUEUE),
			],
			[
				raw,
				"failed",
				record,
				this.#maxFailedJobs,
				"",
				"",
				"",
				...this.#retentionArgs(undefined, ""),
			],
		);
	}

	#deadLetter(raw: string, unreadable: Unreadable): JobRecord {
		return {
			id: unreadable.id ?? digestId(raw),
			name: unreadable.name ?? "(unreadable)",
			payload: raw,
			attempts: 0,
			maxAttempts: 1,
			status: "failed",
			error: `Unreadable job record (${unreadable.reason}); the stored entry is the payload`,
			createdAt: Date.now(),
			queue: unreadable.queue ?? DEFAULT_QUEUE,
		};
	}

	/**
	 * Say the job is still being worked on, and push its deadline back.
	 *
	 * Answers `false` when this driver no longer holds the lease — it expired,
	 * or the job was recovered and taken by another worker, whose claim this
	 * one must not extend.
	 */
	async renew(job: JobRecord): Promise<boolean> {
		const claim = this.#claims.get(job);
		if (claim === undefined) return false;
		const client = await this.#client();
		const renewed = await this.#run(
			client,
			RENEW,
			[this.#leaseKey(claim.id)],
			[claim.token, this.#visibilityTimeout],
		);
		return renewed === 1;
	}

	async complete(job: JobRecord): Promise<void> {
		await this.#settle(job, "complete", this.#processingKey(), "", 0);
	}

	async getJob(jobId: string): Promise<JobLookup | null> {
		const client = await this.#client();
		const reply = await this.#run(client, GET_JOB, [this.#jobKey(jobId)], []);
		if (!Array.isArray(reply) || reply.length === 0) return null;
		const fields = new Map<string, string>();
		for (let i = 0; i + 1 < reply.length; i += 2) {
			const key: unknown = reply[i];
			const value: unknown = reply[i + 1];
			if (typeof key === "string" && typeof value === "string") {
				fields.set(key, value);
			}
		}
		const status = toJobStatus(fields.get("status"));
		const parsed = parseJob(fields.get("data") ?? "");
		if (status === undefined || !parsed.ok) return null;
		const data = parsed.job;
		const finishedAt = Number(fields.get("finishedAt"));
		const error = fields.get("error");
		return {
			// A delayed job is promoted by the next pop without its hash being
			// touched: once its time has come it is simply pending.
			status:
				status === "delayed" && (data.runAt ?? 0) <= Date.now()
					? "pending"
					: status,
			data,
			...(Number.isFinite(finishedAt) ? { finishedAt } : {}),
			...(error === undefined ? {} : { error }),
		};
	}

	async fail(job: JobRecord, error: string): Promise<void> {
		job.error = error;
		job.status = "failed";
		await this.#settle(
			job,
			"failed",
			this.#failedKey(),
			JSON.stringify(job),
			this.#maxFailedJobs,
		);
	}

	async retry(job: JobRecord): Promise<void> {
		job.status = "pending";
		if (job.runAt !== undefined && job.runAt > Date.now()) {
			await this.#settle(
				job,
				"zset",
				this.#delayedOf(job),
				JSON.stringify(job),
				job.runAt,
			);
			return;
		}
		await this.#settle(
			job,
			"list",
			this.#pendingOf(job),
			JSON.stringify(job),
			0,
		);
	}

	async #settle(
		job: JobRecord,
		mode: "complete" | "list" | "zset" | "failed",
		destination: string,
		entry: string,
		extra: number,
	): Promise<void> {
		const claim = this.#claims.get(job);
		if (claim === undefined) {
			process.stderr.write(
				`[bay] RedisDriver: job '${job.id}' was not taken by this worker; nothing to settle\n`,
			);
			return;
		}
		const client = await this.#client();
		const finished =
			mode === "complete" ? "completed" : mode === "failed" ? "failed" : null;
		const settled = await this.#run(
			client,
			SETTLE,
			[
				this.#leaseKey(claim.id),
				this.#processingKey(),
				destination,
				this.#dedupPrefix(),
				this.#jobPrefix(),
				// Untouched by a move that does not finish the job.
				this.#historyKey(finished ?? "failed", queueOf(job)),
			],
			[
				claim.token,
				claim.raw,
				mode,
				entry,
				extra,
				job.id,
				this.#dedupId(job),
				JSON.stringify(job),
				...this.#retentionArgs(
					finished === "completed"
						? job.removeOnComplete
						: finished === "failed"
							? job.removeOnFail
							: undefined,
					job.error ?? "",
				),
			],
		);
		this.#claims.delete(job);
		if (settled !== 1) {
			process.stderr.write(
				`[bay] RedisDriver: job '${job.id}' lost its lease before it was settled; the worker that holds it now decides\n`,
			);
		}
	}

	/**
	 * Move every entry whose lease ran out back to its queue, or to the failed
	 * list once it stalled more than `maxStalledCount` times. Answers how many
	 * went back, and the jobs this pass failed with the `E_JOB_STALLED` their
	 * `failed()` hook receives — only the pass whose script moved an entry
	 * reports it, so two workers sweeping at once never call one hook twice.
	 */
	async recoverStale(): Promise<StaleRecovery> {
		const client = await this.#client();
		const processing = await client.lrange(this.#processingKey(), 0, -1);
		let recovered = 0;
		const failed: StaleRecovery["failed"] = [];
		for (const raw of processing) {
			const parsed = parseJob(raw);
			if (!parsed.ok) {
				// An entry the acquiring worker has not filed yet still carries
				// its lease, and the script leaves it alone.
				await this.#run(
					client,
					RECOVER,
					[
						this.#processingKey(),
						this.#failedKey(),
						this.#leasePrefix(),
						this.#dedupPrefix(),
						this.#jobPrefix(),
						this.#historyKey("failed", DEFAULT_QUEUE),
					],
					[
						raw,
						"failed",
						JSON.stringify(this.#deadLetter(raw, parsed)),
						this.#maxFailedJobs,
						"",
						parsed.id ?? "",
						"",
						...this.#retentionArgs(undefined, ""),
					],
				);
				continue;
			}
			const job = parsed.job;
			// A stall is not an attempt: the worker died before the handler
			// could fail, so `attempts` never moved and `maxAttempts` never
			// applied. Counted separately, and bounded — upstream bounds the
			// same thing with the same default.
			const stalled = (job.stalledCount ?? 0) + 1;
			job.stalledCount = stalled;
			job.runAt = undefined;
			const exhausted = stalled > this.#maxStalledCount;
			const stalledError = exhausted
				? new E_JOB_STALLED([job.name, this.#maxStalledCount])
				: undefined;
			if (stalledError !== undefined) {
				job.status = "failed";
				job.error = stalledError.message;
			} else {
				job.status = "pending";
			}
			const moved = await this.#run(
				client,
				RECOVER,
				[
					this.#processingKey(),
					// Back to the queue it came from: a recovered job whose queue
					// nobody serves would never run again.
					exhausted ? this.#failedKey() : this.#pendingOf(job),
					this.#leasePrefix(),
					this.#dedupPrefix(),
					this.#jobPrefix(),
					this.#historyKey("failed", queueOf(job)),
				],
				[
					raw,
					exhausted ? "failed" : "list",
					JSON.stringify(job),
					this.#maxFailedJobs,
					job.id,
					job.id,
					this.#dedupId(job),
					...this.#retentionArgs(job.removeOnFail, job.error ?? ""),
				],
			);
			if (moved !== 1) continue;
			if (stalledError === undefined) recovered++;
			else failed.push({ job, error: stalledError });
		}
		return { recovered, failed };
	}

	async failed(): Promise<JobRecord[]> {
		const client = await this.#client();
		const raws = await client.lrange(this.#failedKey(), 0, -1);
		const jobs: JobRecord[] = [];
		for (const raw of raws) {
			const parsed = parseJob(raw);
			if (parsed.ok) jobs.push(parsed.job);
		}
		return jobs;
	}

	/** Jobs waiting on the default queue, delayed ones included. */
	async size(): Promise<number> {
		return this.sizeOf(DEFAULT_QUEUE);
	}

	/**
	 * How many jobs are waiting on `queue` — its list plus its delayed set.
	 *
	 * A delayed job is queued; it is simply not due. Counting only the list
	 * reported an empty queue to anything draining one before shutdown.
	 */
	async sizeOf(queue: string): Promise<number> {
		const client = await this.#client();
		const total = await this.#run(client, SIZE, this.#levels(queue), []);
		if (typeof total !== "number") {
			throw new E_BAY_UNEXPECTED_REPLY(["size"]);
		}
		return total;
	}
}
