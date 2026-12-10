/** 测试用：假的 pi RPC（EventEmitter + 脚本化的 prompt/steer），按真实 pi 的事件顺序吐事件。 */
import { EventEmitter } from "node:events";

export class FakeRpc extends EventEmitter {
	constructor({ levels = ["minimal", "low", "medium", "high"] } = {}) {
		super();
		this.commands = [];
		this.script = [];
		this.levels = levels;
		this.abortCount = 0;
		this.token = "";
	}

	request(command) {
		this.commands.push(command);
		switch (command.type) {
			case "get_state":
				return Promise.resolve({ isStreaming: false, pendingMessageCount: 0 });
			case "get_available_thinking_levels":
				return Promise.resolve({ levels: this.levels });
			case "abort":
				this.abortCount++;
				return Promise.resolve({});
			case "prompt":
			case "steer": {
				const next = this.script.shift();
				if (next instanceof Error) return Promise.reject(Object.assign(new Error(next.message), { command: command.type }));
				if (typeof next === "function") return Promise.resolve(next(this, command) ?? {});
				// 脚本用完：像真实 pi 一样照常给一句简短答复，免得测试挂起。
				if (command.type === "prompt") setImmediate(() => {
					this.runStart();
					this.assistant({ text: "default answer" });
				});
				return Promise.resolve({ disposition: command.type === "steer" ? "queued" : "started" });
			}
			default:
				return Promise.resolve({});
		}
	}

	emitEvent(event) {
		this.emit("event", event);
	}

	runStart() {
		this.emitEvent({ type: "agent_start" });
		this.emitEvent({ type: "turn_start" });
	}

	runSettled() {
		this.emitEvent({ type: "agent_end", messages: [], willRetry: false });
		this.emitEvent({ type: "agent_settled", aborted: false });
	}

	/** 一条 assistant 消息：文字用 | 处拆成两个增量，然后 message_end。失败的尝试默认没有半截输出（partial: true 才有）。 */
	assistant({ text = "", reasoning = "", toolCalls = [], stopReason, usage, partial = false } = {}) {
		const content = [];
		let index = 0;
		const reason = stopReason ?? (toolCalls.length ? "toolUse" : "stop");
		const showDeltas = reason !== "error" || partial;
		this.emitEvent({ type: "message_start", message: { role: "assistant", content: [], stopReason: "pending" } });
		if (reasoning && showDeltas) {
			this.emitEvent({ type: "message_update", usage: {}, assistantMessageEvent: { type: "thinking_delta", contentIndex: index, delta: reasoning } });
			content.push({ type: "thinking", thinking: reasoning });
			index++;
		}
		if (text && showDeltas) {
			const [head, ...tail] = text.split("|");
			for (const delta of [head, ...tail]) {
				this.emitEvent({ type: "message_update", usage: {}, assistantMessageEvent: { type: "text_delta", contentIndex: index, delta } });
			}
			content.push({ type: "text", text: text.replace("|", "") });
			index++;
		}
		for (const call of toolCalls) content.push({ type: "toolCall", ...call });
		this.emitEvent({
			type: "message_end",
			message: {
				role: "assistant",
				stopReason: reason,
				content,
				...(reason === "error" ? { errorMessage: text } : {}),
				usage: usage ?? { input: 10, output: 5, cacheRead: 0, cacheWrite: 0, totalTokens: 15 },
			},
		});
		if (reason === "stop" || reason === "length") {
			this.emitEvent({ type: "turn_end", message: {}, toolResults: [] });
			this.runSettled();
		}
		return this;
	}

	/** pi 执行工具：像真实 pi 一样经回环转发把调用交给桥接，结果到齐后结束这一轮工具执行。 */
	executeTools(relayUrl, sessionId, calls) {
		for (const call of calls) this.emitEvent({ type: "tool_execution_start", toolCallId: call.id, toolName: call.name, args: call.arguments });
		return Promise.all(
			calls.map(async (call) => {
				const res = await fetch(`${relayUrl}/session/${sessionId}/call/${encodeURIComponent(call.id)}`, {
					method: "POST",
					headers: { authorization: `Bearer ${this.token}`, "content-type": "application/json" },
					body: JSON.stringify({ name: call.name, args: call.arguments }),
				});
				const body = await res.json();
				this.emitEvent({ type: "tool_execution_end", toolCallId: call.id, toolName: call.name, result: body, isError: !!body.isError });
				return { status: res.status, body };
			}),
		).then((results) => {
			this.emitEvent({ type: "turn_end", message: {}, toolResults: [] });
			this.emitEvent({ type: "agent_end", messages: [], willRetry: false });
			return results;
		});
	}
}

/** 可注入 Bridge 的会话启动函数：像真实启动一样挂载回环路由；scripts(index, rpc, session) 给每个会话预置脚本。 */
export function fakeSpawner(relay, scripts = () => [], log = () => {}) {
	const spawned = [];
	async function spawn(session) {
		relay.mount(session.id, session.token, session.relayHandlers(log));
		const rpc = new FakeRpc();
		rpc.token = session.token;
		rpc.on("event", (event) => session.onEvent(event, log));
		rpc.on("exit", () => session.die(new Error("fake pi exited")));
		session.rpc = rpc;
		session.levels = rpc.levels;
		session.stop = async () => {
			session.stopped = true;
			relay.unmount(session.id);
		};
		spawned.push({ session, rpc });
		rpc.script.push(...scripts(spawned.length - 1, rpc, session));
	}
	return { spawn, spawned };
}

/** 读出流式响应里的全部 SSE 数据帧。 */
export async function readSse(response) {
	const text = await response.text();
	return text
		.split("\n\n")
		.map((frame) => frame.trim())
		.filter((frame) => frame.startsWith("data: "))
		.map((frame) => frame.slice(6))
		.filter((data) => data !== "[DONE]")
		.map((data) => JSON.parse(data));
}

export const TOOLS = [{ type: "function", function: { name: "get_time", description: "Returns the time.", parameters: { type: "object", properties: { tz: { type: "string" } }, required: ["tz"] } } }];
export const MODEL = "google-ai-ultra/gemini-3.5-flash-lite";
