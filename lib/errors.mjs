/** Pi 报出的失败 → 网关的 HTTP 状态与 magpie 的登录状态标记。 */

const SIGN_IN_AGAIN = /sign-in is no longer valid|Run \/login to sign in again|insufficient authentication scopes/i;
const NOT_ON_PLAN = /not available on the Google AI Ultra plan|not supported for per-user quota/i;
const NO_PLAN = /does not have an eligible Google AI Ultra plan/i;
const UNAVAILABLE = /currently unavailable in Pi|oauth client is not authorized/i;

export function errorBody(message, { type = "upstream_error", code = null } = {}) {
	return { error: { message, type, code } };
}

/**
 * Pi 把供应商失败写进 assistant 消息的 errorMessage，形如「429 <Google 的话> <提示>」。
 * 这里还原成状态码：401 同时让 magpie 把账号标记为需要重新登录，403/404 表示模型被拒而不是登录失效。
 */
export function mapPiError(text) {
	const message = String(text ?? "");
	const status = Number(/^(\d{3})\b/.exec(message.trim())?.[1] ?? NaN);
	const signInExpired = SIGN_IN_AGAIN.test(message) || status === 401;
	let out = 502;
	if (NOT_ON_PLAN.test(message)) out = 404;
	else if (UNAVAILABLE.test(message)) out = 403;
	else if (NO_PLAN.test(message)) out = 402;
	else if (status === 401 || status === 403 || status === 408 || status === 429 || (status >= 500 && status <= 599)) out = status;
	const headers = {};
	if (signInExpired) {
		out = 401;
		headers["X-Magpie-Sign-In"] = "expired";
	}
	const retryAfter = retryAfterSeconds(message);
	if (out === 429 && retryAfter) headers["Retry-After"] = String(Math.max(1, Math.round(retryAfter)));
	return {
		status: out,
		headers,
		body: errorBody(message.trim() || "pi did not say why", { type: out === 401 ? "authentication_error" : out === 429 ? "rate_limit_error" : "api_error" }),
	};
}

/** Pi 的话里有没有等待时间：「Please retry in 30s」或 Pi 自己补的「Resets in 2h 5m」。 */
function retryAfterSeconds(message) {
	const reset = /Resets in ((?:\d+(?:\.\d+)?\s*[dhms]\s*)+)/i.exec(message);
	if (reset) {
		let total = 0;
		for (const [, amount, unit] of reset[1].matchAll(/(\d+(?:\.\d+)?)\s*([dhms])/g)) total += Number(amount) * (unit === "d" ? 86400 : unit === "h" ? 3600 : unit === "m" ? 60 : 1);
		return total;
	}
	const retry = /(?:retry|wait)(?: in| after)?\s+(\d+(?:\.\d+)?)\s*s/i.exec(message);
	return retry ? Number(retry[1]) : NaN;
}

/** Pi 起不来或在回复中途退出。 */
export function mapProcessError(text) {
	const message = String(text ?? "").trim();
	if (/No API key found|Use \/login|auth login|not (?:signed|logged) in|no credentials|login required/i.test(message)) {
		return { status: 401, headers: { "X-Magpie-Sign-In": "expired" }, body: errorBody(message, { type: "authentication_error" }) };
	}
	return { status: 502, headers: {}, body: errorBody(message || "pi exited before answering", { type: "api_error" }) };
}

export function errorResponse(status, message, { headers = {}, type = "api_error", code = null } = {}) {
	return new Response(JSON.stringify(errorBody(message, { type, code })), {
		status,
		headers: { "content-type": "application/json", ...headers },
	});
}
