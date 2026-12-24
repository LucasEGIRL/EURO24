// Run with Node.js 22+ (built-in fetch and WebSocket).
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { randomUUID } = require("node:crypto");
const { WebSocketServer } = require("ws");
const renderHostname = process.env.RENDER_EXTERNAL_HOSTNAME;
const port = renderHostname ? Number(process.env.PORT || 10000) : 8424;
const bindHost = renderHostname ? "0.0.0.0" : "127.0.0.1";
const allowedOrigins = new Map([
    ["127.0.0.1:" + port, "http://127.0.0.1:" + port],
    ["localhost:" + port, "http://localhost:" + port]
]);
if (renderHostname) allowedOrigins.set(renderHostname, "https://" + renderHostname);
const api = "https://24data.ptfs.app";
const planArchive = "https://ws.awdevhardware.org";
const clients = new Set();
const streams = ["main", "event"];
const plans = { main: new Map(), event: new Map() };
// An optional one-time snapshot preserves recent filings during a local restart.
if (process.env.EURO24_PLAN_SNAPSHOT) {
    const snapshot = JSON.parse(fs.readFileSync(process.env.EURO24_PLAN_SNAPSHOT,"utf8"));
    for (const stream of streams) {
        for (const plan of snapshot[stream]) {
            if (Date.now() - plan.filed < 7200000) storePlan(stream, plan, plan.filed);
        }
    }
}
const traffic = { main: null, event: null };
const atis = new Map();
let positions = null;
let socket, retry = 3000, lastFrame = 0;

function send(res, type, data) {
    if (res.readyState !== 1) return false;
    if (res.bufferedAmount > 2_000_000) { res.terminate(); return false; }
    res.send(JSON.stringify({type, data}));
    return true;
}
function broadcast(type, data, stream) {
    for (const res of clients) {
        if (!stream || res.stream === stream) send(res, type, data);
    }
}
function roster(stream) {
    const peers = [...clients].filter(c => c.stream === stream && c.station);
    const stations = peers.map(c => ({id:c.peerId, name:c.station}));
    for (const peer of peers) send(peer, "stations", [
        ...stations,
        ...(localControllers(peer, peers).length ? [{id:"local-atc", name:"Local ATC"}] : [])
    ]);
    broadcast("radarControllers", peers.filter(isRadarController).map(peer => ({
        id:peer.peerId, name:peer.station, airport:peer.airport, region:peer.region, frequency:peer.frequency
    })), stream);
}

const radarTracks = {main:new Map(), event:new Map()};
function isRadarController(peer) {
    return peer.readyState === 1 && !peer.pilot && /_(CTR|APP|DEP|TWR|GND)$/.test(peer.station || "");
}

function publishRadarTrack(stream, call, track) {
    const records = radarTracks[stream];
    if (track) records.set(call, track);
    else records.delete(call);
    broadcast("radarTrack", {call, track}, stream);
}

function handleRadarCommand(peer, {action, call, to, field, value}) {
    const report = message => send(peer, "radarStatus", message);
    if (!isRadarController(peer)) return report("Connect as an ATC station to use radar controls.");
    if (typeof call !== "string" || call.length > 32) return;
    const stream = peer.stream;
    const frame = traffic[stream];
    const aircraft = frame && Object.hasOwn(frame.aircraft, call) && frame.aircraft[call];
    if (!aircraft || aircraft.isOnGround !== false || Date.now() - frame.received > 15000) {
        return report("This aircraft is no longer on the airborne radar.");
    }

    const track = radarTracks[stream].get(call);
    if (action === "accept" || action === "decline") {
        if (track?.offer?.to !== peer.peerId || track.offer.expires <= Date.now()) {
            return report("This handover is no longer available.");
        }
        publishRadarTrack(stream, call, {...track, offer:null,
            ...(action === "accept" ? {owner:peer.peerId, station:peer.station} : {})});
        for (const controller of clients) {
            if (controller.peerId === track.owner) send(controller, "radarStatus",
                call + (action === "accept" ? " assumed by " : " declined by ") + peer.station);
        }
        return;
    }
    if (track && track.owner !== peer.peerId) return report("This aircraft is controlled by " + track.station + ".");
    const current = track || {owner:peer.peerId, station:peer.station, heading:null,
        speed:null, level:null, offer:null};
    if (action === "offer") {
        if (current.offer) return report("A handover is already pending.");
        const target = [...clients].find(candidate => candidate !== peer && candidate.stream === stream &&
            candidate.peerId === to && isRadarController(candidate));
        if (!target) return report("That controller is no longer available.");
        publishRadarTrack(stream, call, {...current, offer:{to, station:target.station,
            frequency:target.frequency, expires:Date.now()+60000}});
        return report("Handover offered to " + target.station +
            (target.frequency ? " on " + target.frequency : "") + " for " + call + ".");
    }
    if (action === "cancel" && current.offer) {
        publishRadarTrack(stream, call, {...current, offer:null});
        return;
    }
    if (action === "assign") {
        const bounds = new Map([["heading",[0,360]],["speed",[0,999]],["level",[0,600]]]);
        const range = bounds.get(field);
        if (!range || (value !== null && (!Number.isInteger(value) || value < range[0] || value > range[1]))) {
            return report("Assignment value is out of range.");
        }
        const assignment = {...current, [field]:field === "heading" && value === 0 ? 360 : value};
        publishRadarTrack(stream, call, assignment);
        return;
    }
    if (action === "assume" && !track) publishRadarTrack(stream, call, current);
    if (action === "release" && track) publishRadarTrack(stream, call, null);
}

function expireRadarTracks(stream, disconnected) {
    const frame = traffic[stream];
    for (const [call, track] of radarTracks[stream]) {
        if (track.owner === disconnected ||
            (frame && (!Object.hasOwn(frame.aircraft, call) || frame.aircraft[call]?.isOnGround !== false))) {
            publishRadarTrack(stream, call, null);
        } else if (track.offer && (track.offer.to === disconnected || track.offer.expires <= Date.now())) {
            publishRadarTrack(stream, call, {...track, offer:null});
        }
    }
}
function localControllers(sender, peers) {
    return peers.filter(c => c !== sender && c.readyState === 1 && !c.pilot && (
        (sender.airport && c.airport === sender.airport && /_(GND|TWR)$/.test(c.station)) ||
        (sender.region && c.region === sender.region && /_CTR$/.test(c.station))));
}
async function verifyPilot(res, message) {
    if (!res.pilot || res.station) return;
    if (message.type === "pilotChallenge") {
        if (!/^[1-9]\d{0,14}$/.test(message.userId)) return send(res,"pilotStatus","Enter your numeric Roblox user ID.");
        res.challenge = {userId:message.userId, code:"EURO24-" + randomUUID(), expires:Date.now()+600000};
        return send(res,"pilotCode",res.challenge.code);
    }
    const challenge = res.challenge;
    if (!challenge || challenge.expires < Date.now()) return send(res,"pilotStatus","Generate a new code.");
    if (res.lastVerify && Date.now()-res.lastVerify < 3000) return;
    res.lastVerify = Date.now();
    try {
        const response = await fetch("https://users.roblox.com/v1/users/" + challenge.userId,{signal:AbortSignal.timeout(6000)});
        if (!response.ok) throw Error();
        const profile = await response.json();
        if (res.challenge !== challenge || res.readyState !== 1) return;
        if (profile.isBanned || !String(profile.description || "").split(/\s+/).includes(challenge.code)) {
            return send(res,"pilotStatus","Code not found. Paste it on its own line in your Roblox profile bio.");
        }
        res.challenge = null;
        res.station = profile.name;
        send(res,"pilotStatus","Verified as " + profile.name + ". You can remove the code.");
        send(res,"chatReady",{id:res.peerId});
        roster(res.stream);
    } catch { send(res,"pilotStatus","Roblox profile unavailable. Try again shortly."); }
}
function subscribe(res, stream, station, airport, region, frequency) {
    res.stream = stream;
    res.peerId = randomUUID();
    res.pilot = station === "PILOT";
    res.airport = airport;
    res.region = region;
    res.frequency = /^(?:11[89]|12\d|13[0-6])\.\d{3}$/.test(frequency || "") ? frequency : null;
    res.on("error", () => res.terminate());
    res.on("message", (raw, binary) => {
        if (binary) return;
        let message;
        try { message = JSON.parse(raw.toString()); } catch { return; }
        if (message?.type === "radarCommand") return handleRadarCommand(res, message);
        if (["pilotChallenge","pilotVerify"].includes(message?.type)) return void verifyPilot(res,message);
        if (!res.station || message?.type !== "private" || typeof message.id !== "number") return;
        const {id, to, text} = message;
        const available = [...clients].filter(c => c !== res && c.stream === stream && c.station && c.readyState === 1);
        const targets = to === "local-atc" ? localControllers(res, available) : available.filter(c => c.peerId === to);
        const ok = typeof text === "string" && !!text.trim() && text.length <= 500 &&
            targets.map(target => send(target,"private",{from:res.peerId,name:res.station,text:text.trim(),
                local:to === "local-atc"})).some(Boolean);
        send(res, "privateAck", {id, ok});
    });
    clients.add(res);
    res.on("close", () => {
        clients.delete(res);
        expireRadarTracks(stream, res.peerId);
        if (res.station) roster(stream);
    });
    if (!res.pilot && station && /^[A-Z0-9_ .-]{1,24}$/.test(station)) {
        res.station = station;
        res.peerId = randomUUID();
            send(res, "chatReady", {id:res.peerId});
        roster(stream);
    }
    send(res, "traffic", traffic[stream]);
    send(res, "plans", [...plans[stream].values()]);
    send(res, "radarSnapshot", [...radarTracks[stream]]);
    send(res, "controllers", positions);
    send(res, "atis", [...atis.values()]);
}

// Shared 24PILOT snapshot: identifier, type, publisher, PTFS x and y.
let fixes = {source:"bundled", rows:require("./fixes.json")};
async function refreshFixes() {
    try {
        const data = await snapshot("/api/fixes", "https://24pilot.ptfsrp.com");
        const names = new Set();
        const rows = data.fixes.map(({identifier,type,publisher,convertedX:x,convertedY:y}) => {
            if (typeof identifier !== "string" || !/^[A-Z0-9.]{1,16}$/.test(identifier) ||
                names.has(identifier) || ![x,y].every(Number.isFinite) ||
                !["waypoint","approachWaypoint","vortac","vordme"].includes(type) ||
                !["official","aeronav"].includes(publisher)) throw Error("Invalid fix");
            names.add(identifier);
            return [identifier,type,publisher,x,y];
        });
        if (rows.length < fixes.rows.length * 0.9 || !rows.some(row => row[2] === "official"))
            throw Error("Incomplete catalogue");
        fixes = {source:"24PILOT", fetchedAt:Date.now(), rows};
    } catch (error) {
        console.warn("Keeping previous waypoint catalogue:", error.message);
    }
}

const assets = new Map([
    ["/", "index.html"], ["/index.html","index.html"],
    ["/ATC24Map.png","ATC24Map.png"], ["/24SPY-LICENSE.md","24SPY-LICENSE.md"],
    ...["ILAR","ITKO","IBTH","IZOL"].map(code => ["/IMAGES/"+code+".svg","IMAGES/"+code+".svg"])
]);
const types = {".html":"text/html; charset=utf-8", ".png":"image/png",
    ".svg":"image/svg+xml", ".md":"text/plain; charset=utf-8"};
const server = http.createServer((req, res) => {
    if (!allowedOrigins.has(req.headers.host)) return res.writeHead(403).end();
    if (req.method !== "GET") return res.writeHead(405).end();
    const route = req.url.split("?")[0];
    if (route === "/fixes.json") {
        res.writeHead(200, {"Content-Type":"application/json","Cache-Control":"no-cache"});
        return res.end(JSON.stringify(fixes));
    }
    const file = assets.get(route);
    if (!file) return res.writeHead(404).end();
    res.setHeader("Content-Type", types[path.extname(file)]);
    res.setHeader("Cache-Control", file === "index.html" ? "no-store" : "private, max-age=300");
    const resource = fs.createReadStream(path.join(__dirname, file));
    resource.on("error", () => res.writeHead(404).end());
    resource.pipe(res);
});

const radarSockets = new WebSocketServer({noServer:true, maxPayload:4096});
server.on("upgrade", (req, connection, head) => {
    // Render's proxy can preserve the public host in x-forwarded-host while
    // the Node process receives an internal Host header. Validate against the
    // public host when present so browser WebSocket upgrades are accepted.
    const forwardedHost = String(req.headers["x-forwarded-host"] || "").split(",")[0].trim();
    const requestHost = forwardedHost || req.headers.host;
    const originHost = (() => { try { return new URL(req.headers.origin || "").host; } catch { return ""; } })();
    const originAllowed = originHost && (allowedOrigins.has(originHost) || originHost === "euro24-qsds.onrender.com");
    if (!originAllowed) return connection.destroy();
    const [route, query] = req.url.split("?");
    if (route !== "/ws") return connection.destroy();
    const params = new URLSearchParams(query);
    radarSockets.handleUpgrade(req, connection, head, client => {
        subscribe(client, params.get("stream") === "event" ? "event" : "main", params.get("station"),
            params.get("airport"), params.get("region"), params.get("frequency"));
    });
});

function setTraffic(stream, data, timestamp, fallback = false) {
    if (!data || Array.isArray(data) || typeof data !== "object") return;
    const time = Date.parse(timestamp);
    traffic[stream] = { aircraft:data, fallback, time:Number.isFinite(time) ? time : Date.now(), received:Date.now() };
    expireRadarTracks(stream);
    broadcast("traffic", traffic[stream], stream);
}

function storePlan(stream, plan, filed) {
    const callsign = plan?.realcallsign || plan?.callsign;
    if (typeof callsign !== "string" || !callsign.trim()) return;
    const key = callsign.trim().toUpperCase();
    if ((plans[stream].get(key)?.filed ?? 0) >= filed) return;
    plans[stream].set(key, {...plan, filed});
}

function receive({t, d, s}) {
    const stream = t?.startsWith("EVENT_") ? "event" : "main";
    switch (t) {
        case "ACFT_DATA": case "EVENT_ACFT_DATA":
            setTraffic(stream, d, s);
            break;
        case "FLIGHT_PLAN": case "EVENT_FLIGHT_PLAN": {
            storePlan(stream, d, Date.now());
            broadcast("plans", [...plans[stream].values()], stream);
            break;
        }
        case "CONTROLLERS":
            if (!Array.isArray(d)) return;
            positions = d;
            broadcast("controllers", positions);
            break;
        case "ATIS":
            for (const item of Array.isArray(d) ? d : [d]) {
                if (item?.airport) atis.set(item.airport, item);
            }
            broadcast("atis", [...atis.values()]);
    }
}

async function snapshot(route, base = api) {
    const res = await fetch(base + route, {signal:AbortSignal.timeout(8000)});
    if (!res.ok) throw Error(route + " HTTP " + res.status);
    return res.json();
}
async function seed() {
    const before = positions;
    const previous = new Map(atis);
    await Promise.all([
        ...streams.map(async stream => {
            const route = stream === "event" ? "/fpls/event" : "/fpls";
            try {
                const records = await snapshot(route, planArchive);
                if (!Array.isArray(records)) return;
                const now = Date.now();
                for (const plan of records) {
                    if (Number.isFinite(plan?.filedAt) && plan.filedAt <= now && now - plan.filedAt < 7200000) {
                        storePlan(stream, plan, plan.filedAt);
                    }
                }
                broadcast("plans", [...plans[stream].values()], stream);
            } catch (error) {
                console.warn("Flight plan snapshot unavailable:", error.message);
            }
        }),
        snapshot("/controllers").then(data => {
            if (positions === before) receive({t:"CONTROLLERS", d:data});
        }).catch(console.warn),
        snapshot("/atis").then(data => {
            if (!Array.isArray(data)) return;
            receive({t:"ATIS", d:data.filter(a => a && previous.get(a.airport) === atis.get(a.airport))});
        }).catch(console.warn)
    ]);
}

// Only poll a quiet feed while a local client is watching it. One request
// per stream per three seconds at most, regardless of tab count.
const polling = new Set();
async function fallback(stream) {
    if (polling.has(stream) || ![...clients].some(c => c.stream === stream)) return;
    const previous = traffic[stream];
    if (previous && !previous.fallback && Date.now() - previous.received < 6500) return;
    polling.add(stream);
    try {
        const data = await snapshot(stream === "main" ? "/acft-data" : "/acft-data/event");
        if (traffic[stream] === previous) setTraffic(stream, data, null, true);
    } catch (error) {
        console.warn("Snapshot unavailable:", error.message);
    } finally { polling.delete(stream); }
}

function connect() {
    const ws = new WebSocket("wss://24data.ptfs.app/wss");
    socket = ws;
    lastFrame = Date.now();
    ws.onopen = () => {
        console.log("24data stream connected");
        seed();
    };
    ws.onmessage = event => {
        if (socket !== ws) return;
        try {
            receive(JSON.parse(event.data));
            lastFrame = Date.now();
            retry = 3000;
        } catch (error) { console.warn("Invalid 24data frame", error.message); }
    };
    ws.onerror = () => console.warn("24data stream unavailable");
    ws.onclose = () => {
        if (socket !== ws) return;
        socket = null;
        positions = null;
        atis.clear();
        broadcast("controllers", null);
        broadcast("atis", []);
        setTimeout(connect, retry);
        retry = Math.min(60000, retry * 2);
    };
}
server.listen(port, bindHost, () => {
    refreshFixes();
    setInterval(refreshFixes, 6 * 60 * 60 * 1000);
    console.log("Euro24 listening on " + bindHost + ":" + port);
    connect();
    setInterval(() => {
        const now = Date.now();
        if (socket && now - lastFrame > 20000) socket.close();
        for (const stream of streams) {
            expireRadarTracks(stream);
            if (traffic[stream] && now - traffic[stream].received > 12000) {
                traffic[stream] = null;
                broadcast("traffic", null, stream);
            }
            fallback(stream);
            const list = plans[stream];
            const count = list.size;
            for (const [id, plan] of list) {
                if (now - plan.filed > 7200000) list.delete(id);
            }
            if (count !== list.size) broadcast("plans", [...list.values()], stream);
        }
        for (const res of clients) res.ping();
    }, 3000);
});

