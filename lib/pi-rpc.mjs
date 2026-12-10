/**
 * pi RPC 模式的最小客户端：pi --mode rpc 在 stdin 上收 JSONL 命令、在 stdout 上吐 JSONL 响应与事件。
 * 只按 LF 分帧（U+2028/U+2029 在 JSON 字符串里合法，不能用 readline）。
 */
import { EventEmitter } from "node:events";
import { StringDecoder } from "node:string_decoder";

export class PiRpcError extends Error {
	constructor(message, info = {}) {
		super(message);
		this.name = "PiRpcError";
		Object.assign(this, info);
	}
}

/** stdout 里积压的无换行数据超过这个上限，说明对端不是在讲 RPC 协议。 */
const MAX_UNFRAMED_BYTES = 16 * 1024 * 1024;

export class PiRpc extends EventEmitter {
	#child = null;
	#buf = "";
	#outDecoder = new StringDecoder("utf8");
	#errDecoder = new StringDecoder("utf8");
	#stderr = "";
	#nextId = 1;
	#pending = new Map();
	#exited = null;

	constructor({ child }) {
		super();
		this.#child = child;
		child.stdout.on("data", (chunk) => this.#onData(chunk));
		child.stderr.on("data", (chunk) => {
			this.#stderr = (this.#stderr + this.#errDecoder.write(chunk)).slice(-64 * 1024);
		});
		child.stdin.on("error", () => {});
		child.on("error", (err) => {
			this.#exited ??= { code: null, signal: null, error: err.message };
			this.#fail(new PiRpcError(`pi 进程启动失败: ${err.message}`));
			this.emit("exit", this.#exited);
		});
		child.on("close", (code, signal) => {
			this.#exited = { code, signal };
			const tail = this.stderrTail.trim().split(/\r?\n/).filter(Boolean).at(-1);
			this.#fail(new PiRpcError(`pi 已退出（${code === null ? `信号 ${signal}` : `代码 ${code}`}）${tail ? `: ${tail}` : ""}`));
			this.emit("exit", this.#exited);
		});
	}

	get pid() {
		return this.#child.pid ?? null;
	}

	get exited() {
		return this.#exited;
	}

	/** stderr 的末尾若干字节，用于向用户解释 pi 为什么起不来或退出。 */
	get stderrTail() {
		return this.#stderr;
	}

	#onData(chunk) {
		this.#buf += this.#outDecoder.write(chunk);
		for (;;) {
			const nl = this.#buf.indexOf("\n");
			if (nl === -1) break;
			let line = this.#buf.slice(0, nl);
			this.#buf = this.#buf.slice(nl + 1);
			if (line.endsWith("\r")) line = line.slice(0, -1);
			if (!line.trim()) continue;
			let record;
			try {
				record = JSON.parse(line);
			}
			catch {
				continue;
			}
			this.#onRecord(record);
		}
		if (this.#buf.length > MAX_UNFRAMED_BYTES) {
			this.#buf = "";
			this.emit("protocol_error", "pi 的 stdout 不是 JSONL");
		}
	}

	#onRecord(record) {
		if (record?.type === "response") {
			const pending = this.#pending.get(record.id);
			if (pending) {
				this.#pending.delete(record.id);
				clearTimeout(pending.timer);
				if (record.success) pending.resolve(record.data);
				else pending.reject(new PiRpcError(String(record.error ?? `${record.command} 失败`), { command: record.command }));
			}
			else if (record.command === "parse") this.emit("protocol_error", record.error);
			return;
		}
		this.emit("event", record);
	}

	send(command) {
		if (this.#exited) throw new PiRpcError("pi 进程已退出，无法再发送命令");
		this.#child.stdin.write(`${JSON.stringify(command)}\n`);
	}

	/** 发一条命令并等它的响应；超时只放弃等待，不会杀进程。 */
	request(command, { timeoutMs = 60_000 } = {}) {
		const id = command.id ?? `r${this.#nextId++}`;
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				this.#pending.delete(id);
				reject(new PiRpcError(`${command.type} 在 ${timeoutMs} ms 内没有回应`, { command: command.type }));
			}, timeoutMs);
			this.#pending.set(id, { resolve, reject, timer });
			try {
				this.send({ ...command, id });
			}
			catch (err) {
				clearTimeout(timer);
				this.#pending.delete(id);
				reject(err);
			}
		});
	}

	#fail(err) {
		for (const pending of this.#pending.values()) {
			clearTimeout(pending.timer);
			pending.reject(err);
		}
		this.#pending.clear();
	}

	/** stdin 不再写命令：pi 在当前工作结束后自行退出。 */
	endInput() {
		try {
			this.#child.stdin.end();
		}
		catch {}
	}
}
