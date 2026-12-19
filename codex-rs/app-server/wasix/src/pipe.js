// Dumb text-frame pipe to this Codex app server. The host owns the
// connection and its authentication; frames pass through unchanged and in
// order. JavaScript owns initialization, JSON-RPC IDs and any replication.
// There are no retries or replay: a failed send or a closed pipe stays failed.
//
//   const ws = await codex.open();
//   await ws.send(JSON.stringify({id: 1, method: "initialize", params: {}}));
//   const frame = await ws.recv(5000); // string, or null once closed
//   await ws.close();
//
// recv(timeoutMs) throws on timeout. Without a timeout it waits until the
// execution deadline. Host results may batch or split frames; this wrapper
// reassembles them so each recv returns exactly one whole frame.
(() => {
    const call = async (name, args) => {
        const result = await mcp.callTool("host", name, args);
        const payload = JSON.parse(result.content[0].text);
        if (payload.error) throw new Error(payload.error);
        return payload;
    };
    const makePipe = id => {
        const queue = [];
        let partial = "";
        let closed = null;
        let localClosed = false;
        let chain = Promise.resolve();
        const recvInner = async timeoutMs => {
            if (timeoutMs !== undefined &&
                (!Number.isInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 30000)) {
                throw new TypeError("recv timeout must be an integer from 0 to 30000 ms");
            }
            while (queue.length === 0) {
                if (closed || localClosed) return null;
                const payload = await call("__codex_pipe_recv", {
                    pipe: id,
                    timeout_ms: timeoutMs ?? 0,
                });
                if (payload.timeout) throw new Error("codex pipe recv timed out");
                let progressed = false;
                for (const piece of payload.pieces ?? []) {
                    progressed = true;
                    partial += piece.t;
                    if (piece.end) {
                        queue.push(partial);
                        partial = "";
                    }
                }
                if (payload.closed) {
                    closed = payload.closed;
                    progressed = true;
                }
                if (!progressed) throw new Error("codex pipe recv made no progress");
            }
            return queue.shift();
        };
        return Object.freeze({
            // {code, reason} once the server closes, otherwise null.
            get closed() { return closed; },
            async send(text) {
                if (typeof text !== "string") {
                    throw new TypeError("send expects a text frame string");
                }
                if (localClosed) throw new Error("pipe is closed");
                await call("__codex_pipe_send", {pipe: id, text});
            },
            // Serialize recv calls so concurrent callers keep frame order.
            recv(timeoutMs) {
                const run = chain.then(() => recvInner(timeoutMs));
                chain = run.catch(() => {});
                return run;
            },
            async close() {
                if (localClosed) return;
                localClosed = true;
                await call("__codex_pipe_close", {pipe: id});
            },
        });
    };
    // Unrestricted raw query of the durable session store (db/query).
    //   await codex.db.query({op: "list"})                       // root entries
    //   await codex.db.query({op: "list", path: "<threadId>"})   // revisions
    //   await codex.db.query({op: "read", path: "<threadId>/1"}) // raw record
    //   await codex.db.query({op: "search", query: "text"})      // substring scan
    // Opens a pipe, initializes, runs one query, closes. No redaction.
    const dbQuery = async params => {
        const ws = makePipe((await call("__codex_pipe_open", {})).pipe);
        try {
            await ws.send(JSON.stringify({id: 1, method: "initialize", params: {}}));
            await ws.recv(10000);
            await ws.send(JSON.stringify({id: 2, method: "db/query", params}));
            for (;;) {
                const frame = JSON.parse(await ws.recv(10000));
                if (frame.id === 2) {
                    if (frame.error) throw new Error(frame.error.message);
                    return frame.result;
                }
            }
        } finally {
            await ws.close().catch(() => {});
        }
    };
    globalThis.codex = Object.freeze({
        open: async () => makePipe((await call("__codex_pipe_open", {})).pipe),
        db: Object.freeze({query: dbQuery}),
    });
})();
