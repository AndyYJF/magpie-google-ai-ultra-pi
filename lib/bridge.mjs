/**
 * 桥接主体：一个会话 = 一个真实的 pi RPC 进程。调用方（经 magpie）发来 Chat Completions 请求，
 * 这里把它喂给 pi，pi 的回复流回调用方；pi 要调工具时，经回环转发交给调用方执行，结果回来后 pi 原生续写。
 */
import { randomBytes } from "node:crypto";
import { ChatWriter, buildBootstrapPrompt, fedBase, fingerprint, normalizeRequest, startsWith, toChatUsage } from "./chat.mjs";
import { errorResponse, mapPiError, mapProcessError } from "./errors.mjs";
import { MODELS, PROVIDER, effortToThinking } from "./models.mjs";
import { PiRpc } from "./pi-rpc.mjs";
import { bridgeArgs, bridgeEnv, spawnPi, stopPi } from "./pi-process.mjs";

const DEFAULT_LIMITS = {
	maxSessions: 8,	hardMaxSessions: 16,
	idleMs: 15 * 60_000,
	startTimeoutMs: 45_000,
	stallMs: 10 * 60_000,
	relayTimeoutMs: 30 * 60_000,
	settleWaitMs: 20_000,
	reapIntervalMs: 30_000,
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const lastLine = (text) => String(text ?? "").trim().split(/\r?\n/).filter(Boolean).at(-1);
const NOT_SIGNED_IN = /No API key found|auth login|not (?:signed|logged) in|no credentials|login required|Use \/login to log into/i;

class BridgeFailure extends Error {
	constructor(status, message, headers = {}, type = "api_error") {
		super(message);
		this.bridged = { status, headers, type };
	}
}

/** 几条 user 消息合并成一条给 pi 的消息（文字用空行连接，图片合并）。 */
function userPayload(messages) {
	return {
		message: messages.map((item) => item.text).join("\n\n"),
		images: messages.flatMap((item) => item.images ?? []).map((image) => ({ type: "image", data: image.data, mimeType: image.mimeType })),
	};
}

function toolResultContent(message) {
	const content = message.text ? [{ type: "text", text: message.text }] : [];
	for (const image of message.images ?? []) content.push({ type: "image", data: image.data, mimeType: image.mimeType });
	if (content.length === 0) content.push({ type: "text", text: "" });
	return { content };
}

/** 请求里的生成参数 → Google generation_config；只在本次请求的第一次模型调用上套用。 */
function generationParams(req) {
	const out = {};
	if (Number.isFinite(req.maxTokens) && req.maxTokens > 0) out.max_output_tokens = Math.floor(req.maxTokens);
	if (Number.isFinite(req.temperature)) out.temperature = req.temperature;
	if (Number.isFinite(req.topP)) out.top_p = req.topP;
	return out;
}

class Session {
	constructor(id, modelId, tools) {
		this.id = id;
		this.token = randomBytes(24).toString("hex");
		this.modelId = modelId;
		this.tools = tools;
		this.toolNames = new Set(tools.map((tool) => tool.name));
		/** 已喂给 pi 或已交回调用方的消息（调用方视角）。 */
		this.fed = [];
		/** 等调用方送回结果的 pi 工具调用 id。 */
		this.awaiting = new Set();
		/** pi 工具调用 id → 转发槽（结果可能先于 pi 的转发请求到达）。 */
		this.slots = new Map();
		this.idToPi = new Map();
		this.idToMine = new Map();
		this.callCounter = 0;
		/** 本次请求的系统提示词、工具范围与生成参数，由 pi 里的扩展在开跑前取走。 */
		this.nextSystem = "";
		this.nextActive = null;
		this.nextParams = {};
		this.levels = [];
		this.thinking = undefined;
		this.limits = DEFAULT_LIMITS;
		/** busy：正在回复一个请求，或被打断后 pi 还没收尾。 */
		this.busy = false;
		this.runActive = false;
		this.holdUntilSettled = false;
		this.onSettled = null;
		this.lastActive = Date.now();
		this.dead = false;
		this.failure = null;
		/** 事件序号：respond 只处理喂完之后（seq 大于 mark）的事件，之前的是上一轮的过程事件。 */
		this.seq = 0;
		this.mark = 0;
		this.queue = [];
		this.waiters = [];
		this.rpc = null;
		this.stop = async () => {};
	}

	get stderrTail() {
		return this.rpc?.stderrTail ?? "";
	}

	relayHandlers(log) {
		return {
			getConfig: () => ({ systemPrompt: this.nextSystem, tools: this.tools, activeTools: this.nextActive ?? [...this.toolNames] }),
			getParams: () => {
				const params = this.nextParams;
				this.nextParams = {};
				return params;
			},
			onCall: (toolCallId, body, signal) => this.relay(toolCallId, body, signal, log),
		};
	}

	slot(toolCallId) {
		let slot = this.slots.get(toolCallId);
		if (!slot) {
			let resolve;
			const promise = new Promise((done) => {
				resolve = done;
			});
			slot = { promise, resolve, result: undefined };
			this.slots.set(toolCallId, slot);
		}
		return slot;
	}

	/** 调用方送回了某个工具调用的结果。 */
	deliverResult(toolCallId, result) {
		const slot = this.slot(toolCallId);
		slot.result = result;
		slot.resolve(result);
	}

	/** pi 要执行工具：挂起，直到调用方把结果送回（或会话结束、pi 放弃、超时）。 */
	async relay(toolCallId, body, signal, log) {
		if (this.dead) throw Object.assign(new Error("the bridge session is closed"), { status: 499 });
		// pi 的工具执行与桥接处理 message_end 是两条路（stdout 与回环 HTTP）：转发请求可能先到，等桥接登记这次调用。
		const deadline = Date.now() + 3000;
		let slot = this.slots.get(toolCallId);
		while (!slot && !this.dead && Date.now() < deadline) {
			await sleep(10);
			slot = this.slots.get(toolCallId);
		}
		if (this.dead) throw Object.assign(new Error("the bridge session is closed"), { status: 499 });
		if (!slot) {
			throw Object.assign(new Error(`pi asked for tool "${body?.name}" with a call id the caller was never given`), { status: 409 });
		}
		if (slot.result) return slot.result;
		log?.(`relay: pi waits for the caller to run ${body?.name} (${toolCallId})`);
		const limit = this.limits.relayTimeoutMs;
		return await new Promise((resolve, reject) => {
			const finish = (fn, value) => {
				clearTimeout(timer);
				signal?.removeEventListener?.("abort", onAbort);
				fn(value);
			};
			const onAbort = () => finish(reject, Object.assign(new Error("pi gave up waiting for the tool result"), { status: 499 }));
			const timer = setTimeout(() => finish(reject, Object.assign(new Error(`the caller did not return a tool result within ${Math.round(limit / 60000)} minutes`), { status: 504 })), limit);
			signal?.addEventListener?.("abort", onAbort, { once: true });
			slot.promise.then((result) => finish(resolve, result), (error) => finish(reject, error));
		});
	}

	push(event) {
		this.seq += 1;
		const entry = { event, seq: this.seq };
		const waiter = this.waiters.shift();
		if (waiter) {
			if (waiter.onAbort) waiter.signal?.removeEventListener("abort", waiter.onAbort);
			waiter.resolve(entry);
		}
		else this.queue.push(entry);
	}

	onEvent(event, log) {
		if (this.dead) return;
		if (event.type === "agent_start") this.runActive = true;
		else if (event.type === "agent_settled") {
			this.runActive = false;
			if (this.holdUntilSettled) {
				this.holdUntilSettled = false;
				this.busy = false;
			}
			if (this.onSettled) {
				const settled = this.onSettled;
				this.onSettled = null;
				settled();
			}
		}
		else if (event.type === "extension_error") log?.(`pi extension error: ${event.error}`);
		this.push(event);
	}

	/** 下一个事件；会话死掉或调用方放弃时以 failure / aborted 结束。 */
	next(signal) {
		if (this.queue.length > 0) return Promise.resolve(this.queue.shift());
		if (this.dead) return Promise.resolve({ failure: this.failure });
		return new Promise((resolve) => {
			const waiter = { resolve, signal, onAbort: null };
			waiter.onAbort = () => {
				const index = this.waiters.indexOf(waiter);
				if (index !== -1) this.waiters.splice(index, 1);
				resolve({ aborted: true });
			};
			if (signal) {
				if (signal.aborted) return resolve({ aborted: true });
				signal.addEventListener("abort", waiter.onAbort, { once: true });
			}
			this.waiters.push(waiter);
		});
	}

	die(failure) {
		if (this.dead) return;
		this.dead = true;
		this.failure = failure;
		this.runActive = false;
		this.busy = false;
		const wake = (waiter) => {
			if (waiter.onAbort) waiter.signal?.removeEventListener("abort", waiter.onAbort);
			waiter.resolve({ failure });
		};
		for (const waiter of this.waiters.splice(0)) wake(waiter);
		for (const slot of this.slots.values()) slot.resolve({ isError: true, content: [{ type: "text", text: "the bridge session is closed" }] });
		this.slots.clear();
		if (this.onSettled) {
			const settled = this.onSettled;
			this.onSettled = null;
			settled();
		}
	}
}

export class Bridge {
	#relay;
	#spawn;
	#launch;
	#authStatus;
	#log;
	#limits;
	#emitReasoning;
	#reaper;
	sessions = new Set();
	stats = { requests: 0, input: 0, output: 0 };
	closed = false;

	/**
	 * @param relay RelayServer
	 * @param launch () => { node, cliPath, installRoot, extensionPath, cwd, proxy? }  真实 pi 的启动要素
	 * @param spawn 可替换的会话启动函数（测试用），默认启动真实 pi
	 * @param authStatus () => Promise<{ status }>  pi auth check 的结果
	 */
	constructor({ relay, launch, spawn, authStatus = async () => ({ status: "unknown" }), log = () => {}, limits = {}, emitReasoning = true }) {
		this.#relay = relay;
		this.#launch = launch;
		this.#spawn = spawn ?? ((session) => this.#spawnReal(session));
		this.#authStatus = authStatus;
		this.#log = log;
		this.#limits = { ...DEFAULT_LIMITS, ...limits };
		this.#emitReasoning = emitReasoning;
		this.#reaper = setInterval(() => this.#reap(), this.#limits.reapIntervalMs);
		this.#reaper.unref?.();
	}

	/** 网关的 fetch：请求体是 Chat Completions，响应是流式 SSE 或 JSON。 */
	async handle(body, { signal } = {}) {
		if (this.closed) return errorResponse(503, "the Google AI Ultra (via Pi) bridge is closed", { type: "server_error" });
		const parsed = typeof body === "string" ? safeParse(body) : body;
		if (parsed === undefined) return errorResponse(400, "request body is not JSON", { type: "invalid_request_error" });
		const req = normalizeRequest(parsed);
		if (!MODELS[req.modelId]) {
			return errorResponse(404, `${req.model || "(no model)"} is not a model of the Google AI Ultra plan (via Pi). Choose another model.`, { type: "invalid_request_error", code: "model_not_found" });
		}
		if (req.messages.length === 0) return errorResponse(400, "messages is empty", { type: "invalid_request_error" });
		if (signal?.aborted) return new Response(null, { status: 499 });
		this.stats.requests++;
		let session = null;
		try {
			const acquired = await this.#acquire(req);
			session = acquired.session;
			session.busy = true;
			await this.#feed(session, acquired, req);
			return await this.#respond(session, req, signal);
		}
		catch (error) {
			if (error?.bridged) return errorResponse(error.bridged.status, error.message, { headers: error.bridged.headers, type: error.bridged.type });
			// pi 在发 prompt 时才发现没登录：「No API key found for google-ai-ultra」。
			if (NOT_SIGNED_IN.test(String(error?.message ?? ""))) return errorResponse(401, `${String(error.message).split(/\r?\n/)[0]} Run \`pi auth login ${PROVIDER}\` in a terminal, or sign in again in magpie.`, { headers: { "X-Magpie-Sign-In": "expired" }, type: "authentication_error" });
			this.#log(`request failed: ${error?.stack ?? error}`);
			return errorResponse(500, error?.message ?? "the request failed", { type: "api_error" });
		}
		finally {
			if (session && !session.dead) session.lastActive = Date.now();
		}
	}

	async close() {
		this.closed = true;
		clearInterval(this.#reaper);
		for (const session of [...this.sessions]) await this.#kill(session, "bridge closed");
	}

	#reap() {
		const now = Date.now();
		for (const session of this.sessions) {
			if (!session.busy && now - session.lastActive > this.#limits.idleMs) this.#kill(session, "idle");
		}
	}

	async #kill(session, why) {
		if (session.dead) return;
		this.#log(`session ${session.id} closed (${why})`);
		session.die(new Error(`the bridge session was closed (${why})`));
		this.sessions.delete(session);
		try {
			await session.stop();
		}
		catch {}
	}

	async #makeRoom() {
		const alive = () => [...this.sessions].filter((session) => !session.dead);
		if (alive().length < this.#limits.maxSessions) return;
		const candidates = alive().length >= this.#limits.hardMaxSessions ? alive() : alive().filter((session) => !session.busy);
		for (const session of candidates.sort((a, b) => a.lastActive - b.lastActive)) {
			await this.#kill(session, "room for a new conversation");
			if (alive().length < this.#limits.maxSessions) return;
		}
	}

	/** 为这次请求挑会话：同一模型、工具齐全、已喂历史是调用方历史的开头、且不在忙。 */
	async #acquire(req) {
		let best = null;
		for (const session of this.sessions) {
			if (session.dead || session.busy || session.modelId !== req.modelId) continue;
			if (!req.tools.every((tool) => session.toolNames.has(tool.name))) continue;
			const base = fedBase(session.fed);
			if (!startsWith(req.messages, session.fed, base)) continue;
			if (!best || base > best.base || (base === best.base && session.lastActive > best.session.lastActive)) best = { session, base };
		}
		if (best) {
			const plan = this.#planContinuation(best.session, best.base, req.messages);
			if (plan) return { session: best.session, kind: "continue", plan };
		}
		await this.#makeRoom();
		return { session: await this.#start(req), kind: "bootstrap" };
	}

	/** 续写计划：跳过调用方原样带回的 assistant 消息，剩下的必须全是本会话发出过的工具结果和新的 user 消息。 */
	#planContinuation(session, base, incoming) {
		let index = base;
		while (index < incoming.length && index < session.fed.length && incoming[index].role === "assistant" && fingerprint(incoming[index]) === fingerprint(session.fed[index])) index++;
		const toolMessages = [];
		const userMessages = [];
		for (const message of incoming.slice(index)) {
			if (message.role === "tool") {
				if (!session.idToPi.has(message.toolCallId)) return null;
				toolMessages.push(message);
			}
			else if (message.role === "user") userMessages.push(message);
			else return null;
		}
		if (toolMessages.length === 0 && userMessages.length === 0) return null;
		return { toolMessages, userMessages, newMessages: incoming.slice(index) };
	}

	async #start(req) {
		await this.#relay.listen();
		const session = new Session(randomBytes(8).toString("hex"), req.modelId, req.tools);
		session.limits = this.#limits;
		this.sessions.add(session);
		try {
			await this.#spawn(session);
		}
		catch (error) {
			session.dead = true;
			this.sessions.delete(session);
			throw await this.#startFailure(error);
		}
		session.fed.push(...req.messages);
		this.#log(`session ${session.id} started for ${req.modelId}`);
		return session;
	}

	/** pi 起不来：区分「没登录」（让 magpie 标记账号）和其他原因。 */
	async #startFailure(error) {
		const message = String(error?.message ?? error).trim();
		const hint = `Run \`pi auth login ${PROVIDER}\` in a terminal, or sign in again in magpie.`;
		if (NOT_SIGNED_IN.test(message)) {
			return new BridgeFailure(401, `${message.split(/\r?\n/)[0]} ${hint}`, { "X-Magpie-Sign-In": "expired" }, "authentication_error");
		}
		let status = "unknown";
		try {
			status = (await this.#authStatus()).status;
		}
		catch {}
		if (status !== "ready") {
			return new BridgeFailure(401, `pi is not signed in to the Google AI Ultra plan (pi auth check: ${status}). ${status === "unknown" ? `${message} ` : ""}${hint}`, { "X-Magpie-Sign-In": "expired" }, "authentication_error");
		}
		return new BridgeFailure(502, message, {}, "api_error");
	}

	/** 等上一个 run 收尾，免得 prompt 撞上「pi 还在忙」。 */
	async #idle(session) {
		if (!session.runActive) return;
		const settled = new Promise((resolve) => {
			session.onSettled = resolve;
		});
		await Promise.race([settled, sleep(this.#limits.settleWaitMs)]);
		if (session.runActive && !session.dead) await session.rpc.request({ type: "abort" }, { timeoutMs: this.#limits.settleWaitMs }).catch(() => {});
	}

	async #feed(session, acquired, req) {
		session.nextSystem = req.system;
		session.nextActive = req.tools.map((tool) => tool.name);
		session.nextParams = generationParams(req);
		const thinking = effortToThinking(req.effort, session.levels);
		if (thinking && thinking !== session.thinking) {
			await session.rpc.request({ type: "set_thinking_level", level: thinking });
			session.thinking = thinking;
		}
		if (acquired.kind === "bootstrap") {
			const last = userPayload(req.messages.filter((message) => message.role === "user").slice(-1));
			session.mark = session.seq;
			await session.rpc.request({ type: "prompt", message: buildBootstrapPrompt(req.messages), ...(last.images.length ? { images: last.images } : {}) });
			return;
		}
		const { toolMessages, userMessages, newMessages } = acquired.plan;
		let promptAfter = false;
		if (toolMessages.length === 0) await this.#idle(session);
		// 上一轮回复之后的事件都是过程事件，与本轮无关：只看这次喂完之后的事件。
		session.mark = session.seq;
		if (toolMessages.length > 0) {
			if (userMessages.length > 0) {
				// pi 正卡在工具执行上：先把新的 user 消息排进它的队列，再交还工具结果，续写前它就能看到。
				try {
					await session.rpc.request({ type: "steer", ...userPayload(userMessages) });
				}
				catch {
					promptAfter = true;
				}
			}
			for (const message of toolMessages) {
				const piId = session.idToPi.get(message.toolCallId);
				session.awaiting.delete(piId);
				session.deliverResult(piId, toolResultContent(message));
			}
			for (const piId of session.awaiting) {
				session.deliverResult(piId, { content: [{ type: "text", text: "The calling agent returned no result for this tool call." }], isError: true });
			}
			session.awaiting.clear();
		}
		if ((userMessages.length > 0 && toolMessages.length === 0) || promptAfter) {
			try {
				await session.rpc.request({ type: "prompt", ...userPayload(userMessages) });
			}
			catch (error) {
				if (!promptAfter) throw error;
			}
		}
		session.fed.push(...newMessages);
	}

	async #respond(session, req, signal) {
		const writer = new ChatWriter({ model: req.model || `${PROVIDER}/${req.modelId}`, stream: req.stream, emitReasoning: this.#emitReasoning });
		const open = () => {
			if (req.stream) writer.open();
		};
		let lastError = null;
		const fail = (mapped) => {
			if (writer.opened) return writer.streamError({ message: mapped.body.error.message, type: mapped.body.error.type, code: mapped.body.error.code });
			return errorResponse(mapped.status, mapped.body.error.message, { headers: mapped.headers, type: mapped.body.error.type });
		};
		const stall = setTimeout(() => {
			this.#log(`session ${session.id}: pi sent nothing for ${Math.round(this.#limits.stallMs / 60000)} minutes`);
			this.#kill(session, "stalled");
		}, this.#limits.stallMs);
		try {
			for (;;) {
				const next = await session.next(signal);
				if (next.aborted) return await this.#abort(session);
				if (next.seq <= session.mark) continue;
				if (next.failure) return fail(mapProcessError(`${next.failure.message}${session.stderrTail.trim() ? `: ${lastLine(session.stderrTail)}` : ""}`));
				const event = next.event;
				if (event.type === "message_update") {
					const update = event.assistantMessageEvent;
					if (update?.type === "text_delta" && update.delta) {
						open();
						writer.text(update.delta);
					}
					else if (update?.type === "thinking_delta" && update.delta) {
						open();
						writer.reasoning(update.delta);
					}
				}
				else if (event.type === "message_end" && event.message?.role === "assistant") {
					const message = event.message;
					if (message.stopReason === "error") {
						// pi 可能自己重试：调用方还没看到内容就让它重试，看到过了就让调用方重发整轮。
						lastError = message.errorMessage || "pi reported an error";
						writer.reset();
						continue;
					}
					if (message.stopReason === "aborted") return await this.#abort(session);
					return this.#finish(session, req, message, writer, open);
				}
				else if (event.type === "auto_retry_start") {
					this.#log(`pi retries (${event.attempt}/${event.maxAttempts}): ${event.errorMessage}`);
					if (writer.opened) {
						await this.#abort(session);
						return writer.streamError({ message: lastError ?? event.errorMessage, type: "api_error" });
					}
					writer.keepalive(`pi retrying, attempt ${event.attempt} of ${event.maxAttempts}`);
				}
				else if (event.type === "auto_retry_end" && event.success === false && lastError) return fail(mapPiError(lastError));
				else if (event.type === "agent_settled") {
					if (lastError) return fail(mapPiError(lastError));
					return fail(mapProcessError(`pi settled without answering${session.stderrTail.trim() ? `: ${lastLine(session.stderrTail)}` : ""}`));
				}
			}
		}
		finally {
			clearTimeout(stall);
			if (!session.dead && !session.holdUntilSettled) session.busy = false;
		}
	}

	#finish(session, req, message, writer, open) {
		const content = Array.isArray(message.content) ? message.content : [];
		const text = content.filter((block) => block.type === "text").map((block) => block.text).join("");
		const reasoning = content.filter((block) => block.type === "thinking").map((block) => block.thinking).join("");
		writer.setContent(text, reasoning);
		open();
		const toolCalls = [];
		content.filter((block) => block.type === "toolCall" && block.name).forEach((call, index) => {
			const piId = typeof call.id === "string" && call.id ? call.id : `call_${session.callCounter++}`;
			let mine = piId;
			while (session.idToPi.has(mine)) mine = `${piId}_${++session.callCounter}`;
			session.idToPi.set(mine, piId);
			session.idToMine.set(piId, mine);
			session.awaiting.add(piId);
			session.slot(piId);
			writer.toolCall(index, { id: mine, name: call.name, arguments: JSON.stringify(call.arguments ?? {}) });
			toolCalls.push({ id: mine, name: call.name, arguments: call.arguments ?? {} });
		});
		const usage = toChatUsage(message.usage);
		if (usage) {
			this.stats.input += usage.prompt_tokens;
			this.stats.output += usage.completion_tokens;
		}
		session.fed.push({ role: "assistant", text, toolCalls });
		const reason = toolCalls.length > 0 ? "tool_calls" : message.stopReason === "length" ? "length" : "stop";
		this.#log(`answered ${req.modelId}: ${reason}${usage ? `, ${usage.prompt_tokens} in / ${usage.completion_tokens} out` : ""}`);
		return writer.finish({ reason, usage });
	}

	/** 调用方放弃了：让 pi 停下，会话等到它收尾后再接新请求。 */
	async #abort(session) {
		session.rpc?.request({ type: "abort" }, { timeoutMs: this.#limits.settleWaitMs }).catch(() => {});
		if (!session.runActive || session.dead) {
			session.busy = false;
		}
		else {
			session.holdUntilSettled = true;
			const settled = new Promise((resolve) => {
				session.onSettled = resolve;
			});
			Promise.race([settled, sleep(this.#limits.settleWaitMs)]).then(() => {
				if (!session.dead && session.holdUntilSettled && !session.runActive) {
					session.holdUntilSettled = false;
					session.busy = false;
				}
			});
		}
		return new Response(null, { status: 499 });
	}

	/** 默认的会话启动：真实的 pi，RPC 模式，带桥接扩展。 */
	async #spawnReal(session) {
		const launch = this.#launch();
		await this.#relay.listen();
		this.#relay.mount(session.id, session.token, session.relayHandlers(this.#log));
		const child = spawnPi({
			node: launch.node,
			cliPath: launch.cliPath,
			installRoot: launch.installRoot,
			args: bridgeArgs({ extensionPath: launch.extensionPath, modelId: session.modelId }),
			cwd: launch.cwd,
			env: bridgeEnv({ relayUrl: this.#relay.url, token: session.token, sessionId: session.id, proxy: launch.proxy, piDir: launch.piDir }),
		});
		const rpc = new PiRpc({ child });
		session.rpc = rpc;
		rpc.on("event", (event) => session.onEvent(event, this.#log));
		rpc.on("exit", () => {
			const exited = rpc.exited;
			if (session.dead) return;
			this.#log(`session ${session.id}: pi exited (${JSON.stringify(exited)})`);
			session.die(new Error(exited?.error ? `pi could not start: ${exited.error}` : "pi exited before answering"));
			this.sessions.delete(session);
			this.#relay.unmount(session.id);
		});
		session.stop = async () => {
			await stopPi(child, { graceMs: 5000 });
			this.#relay.unmount(session.id);
		};
		try {
			const state = await rpc.request({ type: "get_state" }, { timeoutMs: this.#limits.startTimeoutMs });
			if (state.model?.provider !== PROVIDER || state.model?.id !== session.modelId) {
				throw new Error(`pi did not select ${PROVIDER}/${session.modelId} (it has ${state.model ? `${state.model.provider}/${state.model.id}` : "no model"})`);
			}
			const { levels } = await rpc.request({ type: "get_available_thinking_levels" });
			session.levels = Array.isArray(levels) ? levels : [];
		}
		catch (error) {
			try {
				await stopPi(child, { graceMs: 2000 });
			}
			catch {}
			this.#relay.unmount(session.id);
			const tail = lastLine(rpc.stderrTail);
			throw new Error(`${error?.message ?? error}${tail ? `: ${tail}` : ""}`);
		}
	}
}

function safeParse(text) {
	try {
		return JSON.parse(text);
	}
	catch {
		return undefined;
	}
}
