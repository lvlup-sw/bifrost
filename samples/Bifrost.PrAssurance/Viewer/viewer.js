const run = location.pathname.replace(/\/$/, "");
const nodes = new Map();
const visited = new Set();
const history = document.getElementById("history");
const status = document.getElementById("status");
let currentNode = null;
let lastSequence = 0;

function element(tag, text) {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
}

function highlight() {
    for (const [key, node] of nodes) {
        node.classList.toggle("visited", visited.has(key));
        node.classList.toggle("current", key === currentNode);
    }
}

async function draw() {
    const response = await fetch(run + "/graph");
    if (!response.ok) {
        document.getElementById("graph").textContent = response.status === 409
            ? "The workflow definition for this graph digest is unavailable." : "Unable to load workflow.";
        return;
    }

    const graph = await response.json();
    document.getElementById("title").textContent = graph.workflow;
    document.getElementById("identity").textContent = graph.repository + " · PR #" + graph.pull + " · Generation " + graph.generation;
    const pending = [graph.entry];
    const byKey = new Map(graph.nodes.map(node => [node.key, node]));
    for (let i = 0; i < pending.length; i++) {
        const key = pending[i];
        if (nodes.has(key)) continue;
        const node = byKey.get(key);
        const card = element("article", "");
        card.append(element("small", node.kind), element("strong", key));
        for (const edge of node.edges) {
            card.append(element("div", edge.label + " → " + edge.target));
            pending.push(edge.target);
        }
        nodes.set(key, card);
        document.getElementById("graph").append(card);
    }
    highlight();
}

draw().catch(() => { document.getElementById("graph").textContent = "Unable to load workflow."; });
const stream = new EventSource(run + "/events");
const labels = {
    ApprovalOpened: "Approval requested", ApprovalDecided: "Approval decided",
    WorkerReserved: "Worker reserved", WorkerWaiting: "Worker waiting",
    WorkerClosed: "Worker closed", TerminalEmitted: "Terminal message committed"
};
stream.addEventListener("visit", event => {
    const row = JSON.parse(event.data);
    if (row.sequence <= lastSequence) return;
    lastSequence = row.sequence;
    visited.add(row.node);
    const item = element("li", "");
    const time = element("time", new Date(row.occurredAt).toLocaleString());
    time.dateTime = row.occurredAt;
    item.append(time, element("strong", labels[row.kind] ?? row.kind),
        element("span", [row.node, row.attempt == null ? "" : "Attempt " + row.attempt, row.detail].filter(Boolean).join(" · ")),
        element("code", row.occurrenceId));
    history.append(item);
    highlight();
});
stream.addEventListener("cursor", event => {
    currentNode = JSON.parse(event.data);
    status.textContent = currentNode ? "Live · " + currentNode : "Connected · No active node";
    highlight();
});
stream.onerror = () => { status.textContent = "Reconnecting to run history…"; };
