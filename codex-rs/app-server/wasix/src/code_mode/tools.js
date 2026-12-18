// Keep server-supplied names and descriptions as data. A computation-only
// cell need not discover the catalog or consume an MCP operation.
let catalog;
function discover() {
    if (!catalog) {
        const tools = Object.create(null);
        const entries = mcp.listTools("host").map(({ name, description }) => {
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
