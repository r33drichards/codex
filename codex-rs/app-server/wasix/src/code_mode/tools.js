// Keep server-supplied names and descriptions as data. Discover lazily and
// keep the snapshot fallback out of both user-facing tool collections.
let catalog;
function discover() {
    if (!catalog) {
        const tools = Object.create(null);
        const entries = mcp.listTools("host")
            .filter(tool => tool.name !== "__codex_read_snapshot" &&
                !tool.name.startsWith("__codex_pipe_"))
            .map(({ name, description }) => {
                tools[name] = (args = {}) => mcp.callTool("host", name, args);
                return { name, description: description ?? "" };
            });
        catalog = { tools, entries };
    }
    return catalog;
}
Object.defineProperties(globalThis, {
    ALL_TOOLS: { get: () => discover().entries },
    tools: { get: () => discover().tools },
});

// Keep the Codex helpers independent of the engine's global namespace.
// A user notification is always text, even if it resembles a write event.
const {emit, notify: send, yield: boundary} = execution;
// Engine cancellation coalesces unread observations. Leave a private
// delimiter so exit() preserves explicit yields even before the first wait.
function yieldControl() {
    send("yield:");
    return boundary();
}
const stringify = JSON.stringify;
const parse = JSON.parse;
const display = value => typeof value === "string" ? value : stringify(value) ?? String(value);
const notify = value => send("notify:" + display(value));
globalThis.execution = Object.freeze({...execution, notify, yield: yieldControl});
// Media goes through the ordered event stream, separate from both console
// text and private state writes. The host verifies the decoded signature.
function mediaUrl(value, kind) {
    const url = typeof value === "string" ? value :
        value?.type === kind && typeof value.data === "string"
            ? `data:${value.mimeType};base64,${value.data}`
            : value?.[kind + "_url"];
    if (typeof url !== "string" || !url.startsWith("data:" + kind + "/") ||
        !/^data:(image\/(png|jpeg|webp)|audio\/(mpeg|mp3|wav));base64,[a-zA-Z0-9+/]+={0,2}$/.test(url)) {
        throw new TypeError("Expected an inline " + kind + " data URL or MCP block");
    }
    return url;
}
function image(value, detail) {
    const image_url = mediaUrl(value, "image");
    if (detail === undefined) detail = value.detail ?? value._meta?.["codex/imageDetail"];
    detail ??= "high";
    if (!["auto", "low", "high", "original"].includes(detail)) {
        throw new TypeError("Invalid image detail");
    }
    send("media:" + stringify({type: "input_image", image_url, detail}));
}
function audio(value) {
    send("media:" + stringify({type: "input_audio", audio_url: mediaUrl(value, "audio")}));
}
function generatedImage(value) {
    if (!value || typeof value !== "object") throw new TypeError("Expected an image result");
    const hint = value.output_hint;
    if (hint !== undefined && typeof hint !== "string") throw new TypeError("Expected a string output_hint");
    image(value);
    if (hint !== undefined) emit(hint);
}
function exit() {
    send("exit:");
    throw new Error("Cell exited");
}
Object.assign(globalThis, {text: emit, image, audio, generatedImage, exit, notify, yield_control: yieldControl});

const encoder = new TextEncoder();
const size = value => encoder.encode(value).length;
function checkKey(key) {
    if (typeof key !== "string" || key === "$serde_json::private::RawValue" ||
        key === "$serde_json::private::Number") {
        throw new TypeError("Invalid store key");
    }
}
globalThis.__codexSeed = async encoded => {
    delete globalThis.__codexSeed;
    if (encoded === undefined) {
        const snapshot = await mcp.callTool("host", "__codex_read_snapshot", {});
        encoded = snapshot.content[0].text;
    }
    const values = Object.assign(Object.create(null), parse(encoded));
    let bytes = size(encoded);
    let keys = Object.keys(values).length;
    globalThis.load = key => {
        checkKey(key);
        return values[key] === undefined ? undefined : parse(stringify(values[key]));
    };
    globalThis.store = (key, value) => {
        checkKey(key);
        const json = stringify(value, (name, item) => {
            checkKey(name);
            return item;
        });
        if (json === undefined) throw new TypeError("Expected a JSON value");
        const previous = values[key];
        const quoted = stringify(key);
        const total = bytes + size(json) + (previous === undefined
            ? size(quoted) + 1 + (keys ? 1 : 0)
            : -size(stringify(previous)));
        if (total > 262144 || (previous === undefined && keys >= 1024)) {
            throw new RangeError("Code Mode state exceeds 256 KiB or 1024 keys");
        }
        // Private writes use the same byte count as a one-entry JSON map.
        send("[" + quoted + "," + json + "]");
        values[key] = parse(json);
        bytes = total;
        if (previous === undefined) keys++;
    };
};
