import assert from "node:assert/strict";
import test from "node:test";
import { ChatWriter, buildBootstrapPrompt, fedBase, fingerprint, normalizeRequest, readContent, startsWith, toChatUsage } from "../lib/chat.mjs";
import { MODELS, effortToThinking, magpieModels } from "../lib/models.mjs";
import { errorResponse, mapPiError, mapProcessError } from "../lib/errors.mjs";

test("normalizeRequest：system/developer 并入 system，工具与图片归一化，模型名去掉提供方前缀", () => {
	const req = normalizeRequest({
		model: "google-ai-ultra/gemini-4-hydrogen",
		messages: [
			{ role: "system", content: "You are terse." },
			{ role: "developer", content: "Extra rules." },
			{ role: "user", content: [{ type: "text", text: "look" }, { type: "image_url", image_url: { url: "data:image/png;base64,AAAA" } }, { type: "image_url", image_url: { url: "https://example.com/x.png" } }] },
			{ role: "assistant", content: null, tool_calls: [{ id: "call_1", type: "function", function: { name: "look", arguments: '{"path":"a.txt"}' } }] },
			{ role: "tool", tool_call_id: "call_1", name: "look", content: [{ type: "text", text: "contents" }] },
		],
		tools: [
			{ type: "function", function: { name: "look", description: "Read", parameters: { type: "object", properties: { path: { type: "string" } }, required: ["path"] } } },
			{ type: "function", function: { name: "look", description: "duplicate", parameters: {} } },
			{ type: "web_search" },
		],
		reasoning_effort: "high",
		max_tokens: 4096,
		stream: true,
	});
	assert.equal(req.modelId, "gemini-4-hydrogen");
	assert.equal(req.model, "google-ai-ultra/gemini-4-hydrogen");
	assert.equal(req.system, "You are terse.\n\nExtra rules.");
	assert.equal(req.messages.length, 3);
	assert.deepEqual(req.messages[0], { role: "user", text: "look", images: [{ mimeType: "image/png", data: "AAAA" }] });
	assert.deepEqual(req.messages[1], { role: "assistant", text: "", toolCalls: [{ id: "call_1", name: "look", arguments: { path: "a.txt" } }] });
	assert.deepEqual(req.messages[2], { role: "tool", toolCallId: "call_1", name: "look", text: "contents", images: [] });
	assert.deepEqual(
		req.tools.map((tool) => tool.name),
		["look"],
	);
	assert.equal(req.effort, "high");
	assert.equal(req.maxTokens, 4096);
	assert.equal(req.stream, true);
	assert.equal(readContent("plain").text, "plain");
	assert.equal(normalizeRequest({ messages: [{ role: "user", content: "x" }] }).stream, false);
});

test("指纹与前缀匹配：user 比全文，assistant 只比工具调用，tool 只比 id", () => {
	const fed = [
		{ role: "user", text: "q1", images: [] },
		{ role: "assistant", text: "original", toolCalls: [{ id: "c1", name: "f", arguments: { b: 1, a: 2 } }] },
		{ role: "tool", toolCallId: "c1", text: "long output", images: [] },
		{ role: "assistant", text: "final", toolCalls: [] },
	];
	assert.equal(fedBase(fed), 3, "结尾的 assistant 不算已喂基底");
	const incoming = [
		{ role: "user", text: "q1", images: [] },
		{ role: "assistant", text: "rewritten by a middleware", toolCalls: [{ id: "c1", name: "f", arguments: { a: 2, b: 1 } }] },
		{ role: "tool", toolCallId: "c1", text: "collapsed", images: [] },
		{ role: "assistant", text: "whatever", toolCalls: [] },
		{ role: "user", text: "q2", images: [] },
	];
	assert.equal(startsWith(incoming, fed, 3), true);
	assert.equal(startsWith(incoming, fed, 4), true);
	assert.equal(startsWith(incoming, fed, 5), false);
	assert.notEqual(fingerprint({ role: "assistant", toolCalls: [{ id: "c1", name: "g", arguments: {} }] }), fingerprint(fed[1]));
	assert.notEqual(fingerprint({ role: "user", text: "q1 ", images: [] }), fingerprint(fed[0]));
	assert.notEqual(fingerprint({ role: "user", text: "q1", images: [{}] }), fingerprint(fed[0]));
	assert.equal(startsWith(incoming.slice(0, 2), fed, 3), false, "调用方截短了历史");
});

test("buildBootstrapPrompt：历史渲染成记录，最后一条 user 消息原样放末尾；停在工具结果时请模型接着答", () => {
	const prompt = buildBootstrapPrompt([
		{ role: "user", text: "what is 2+2?", images: [{ data: "x", mimeType: "image/png" }] },
		{ role: "assistant", text: "", toolCalls: [{ id: "a", name: "calc", arguments: { expr: "2+2" } }] },
		{ role: "tool", toolCallId: "a", name: "calc", text: "4", images: [] },
		{ role: "assistant", text: "It is 4.", toolCalls: [] },
		{ role: "user", text: "and 3+3?", images: [] },
	]);
	assert.equal(
		prompt,
		"[Earlier conversation, for context]\n" +
			[
				"[user]\nwhat is 2+2?\n[1 张图片未随历史转发]",
				'[assistant]\n\n[tool call calc id=a]\n{"expr":"2+2"}',
				"[tool result of calc id=a]\n4",
				"[assistant]\nIt is 4.",
			].join("\n\n") +
			"\n[End of earlier conversation]\n\nand 3+3?",
	);
	const tail = buildBootstrapPrompt([{ role: "user", text: "q", images: [] }, { role: "tool", toolCallId: "a", name: "calc", text: "4", images: [] }]);
	assert.ok(tail.includes("[tool result of calc id=a]\n4"));
	assert.ok(tail.endsWith("[The conversation was interrupted. Continue as the assistant: give your next reply to the last message or tool result above.]"));
	assert.equal(buildBootstrapPrompt([{ role: "user", text: "solo", images: [] }]), "solo");
});

test("ChatWriter：流式帧、工具调用、usage 与 [DONE]；非流式 JSON", async () => {
	const stream = new ChatWriter({ model: "m", stream: true });
	stream.open();
	stream.reasoning("thinking ");
	stream.text("hel");
	stream.text("lo");
	stream.toolCall(0, { id: "c1", name: "f", arguments: "{}" });
	const response = stream.finish({ reason: "tool_calls", usage: toChatUsage({ input: 8, output: 2, cacheRead: 3, reasoning: 1, totalTokens: 13 }) });
	const text = await response.text();
	assert.match(response.headers.get("content-type"), /text\/event-stream/);
	const frames = text
		.trim()
		.split("\n\n")
		.map((frame) => frame.slice("data: ".length));
	assert.equal(frames.pop(), "[DONE]");
	const parsed = frames.map((frame) => JSON.parse(frame));
	assert.deepEqual(parsed[0].choices[0].delta, { role: "assistant", content: "" });
	assert.deepEqual(parsed[1].choices[0].delta, { reasoning_content: "thinking " });
	assert.deepEqual(parsed[2].choices[0].delta, { content: "hel" });
	assert.equal(parsed.at(-1).choices[0].finish_reason, "tool_calls");
	assert.deepEqual(parsed.at(-1).usage, { prompt_tokens: 11, completion_tokens: 2, total_tokens: 13, prompt_tokens_details: { cached_tokens: 3 }, completion_tokens_details: { reasoning_tokens: 1 } });
	assert.ok(parsed.every((frame) => frame.object === "chat.completion.chunk" && frame.model === "m"));

	const plain = new ChatWriter({ model: "m", stream: false, emitReasoning: true });
	plain.reasoning("r");
	plain.text("hi");
	plain.setContent("authoritative", "r2");
	plain.toolCall(0, { id: "c1", name: "f", arguments: "{}" });
	const json = await plain.finish({ reason: "tool_calls" }).json();
	assert.equal(json.object, "chat.completion");
	assert.deepEqual(json.choices[0].message, { role: "assistant", content: "authoritative", reasoning_content: "r2", tool_calls: [{ id: "c1", type: "function", function: { name: "f", arguments: "{}" } }] });

	const reset = new ChatWriter({ model: "m", stream: false });
	reset.text("half");
	reset.reset();
	const after = await reset.finish().json();
	assert.equal(after.choices[0].message.content, "");
});

test("思考等级、模型表与错误映射", () => {
	assert.equal(effortToThinking("xhigh", MODELS["gemini-4-hydrogen"].thinking), "xhigh");
	assert.equal(effortToThinking("xhigh", MODELS["gemini-4-carbon"].thinking), "high", "不超过所求的最高可用档");
	assert.equal(effortToThinking("max", MODELS["gemini-3.5-flash-lite"].thinking), "high");
	assert.equal(effortToThinking("none", ["low", "high"]), "low", "没有 off 就取最低档");
	assert.equal(effortToThinking(undefined, ["low"]), undefined);
	assert.equal(effortToThinking("weird", ["low"]), undefined);
	const models = magpieModels();
	assert.deepEqual(Object.keys(models), ["gemini-4-hydrogen", "gemini-4-neon", "gemini-4-carbon", "gemini-3.5-flash-lite"]);
	assert.deepEqual(Object.keys(models["gemini-4-carbon"].variants), ["low", "medium", "high"]);
	assert.equal(models["gemini-4-neon"].limit.context, 1048576);

	const signedOut = mapPiError("401 Token has been expired or revoked. Run /login to sign in again.");
	assert.equal(signedOut.status, 401);
	assert.equal(signedOut.headers["X-Magpie-Sign-In"], "expired");
	const allowance = mapPiError("429 You've reached your monthly Google AI Ultra allowance in third-party apps. Resets in 2h 5m. Learn more: https://ai.dev/connect");
	assert.equal(allowance.status, 429);
	assert.equal(allowance.headers["Retry-After"], String(2 * 3600 + 5 * 60));
	const noPlan = mapPiError("400 gemini-x is not available on the Google AI Ultra plan. Choose another model.");
	assert.equal(noPlan.status, 404);
	assert.equal(mapPiError("500 internal").status, 500);
	assert.equal(mapPiError("Tool not found").status, 502);
	assert.equal(mapProcessError("No API key found for google-ai-ultra").status, 401);
	assert.equal(mapProcessError("pi exited (code 1)").status, 502);
	assert.equal(errorResponse(418, "teapot").status, 418);
});
