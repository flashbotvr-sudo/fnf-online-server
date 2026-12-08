// FNF Online server - build 2026-12-01 (party characters, FridayMoney swap 10 FM = 100 tokens)
// FNF Online matchmaking + relay server (HTTP version)
// Works on normal web hosts like Render, and locally for testing.
// No npm packages needed. Run: node server.js   (PORT env var to change port, default 7777)
//
// The game sends POST /poll with {sid, out:[messages]} and gets back {sid, msgs:[messages]}.
// Open the server address in a browser to check if its up.

const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const os = require("os");
const { spawn } = require("child_process");
const { Readable } = require("stream");
const { pipeline } = require("stream/promises");

const PORT = Number(process.env.PORT || 7777);
const PROTOCOL = 26;
// the map: the game sends this when joining it, has to match exactly (change both when the map changes)
const MAP_VERSION = 8;
const SESSION_TIMEOUT_MS = 90000; // no poll for this long = player is gone (long so installing a big mod doesnt kick u)
const SONGS = ["bopeebo", "fresh", "dadbattle"]; // songs matches can pick, change whenever

const sessions = new Map(); // sid -> client
let queue = []; // sids waiting for a match
const rooms = new Map(); // roomId -> { a, b, song }
const customPacks = new Map(); // id -> { json, at }  drawn characters + stickers from the customizer
const CUSTOM_MAX = 3000;
const CUSTOM_TTL_MS = 6 * 60 * 60 * 1000;
let shuttingDown = false;

// ------------------------------------------------------------ accounts
// Saved in Upstash Redis when UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN are set (Render > Environment).
// Without them accounts live in memory and get wiped when the server restarts.
const DB_URL = (process.env.UPSTASH_REDIS_REST_URL || "").replace(/\/+$/, "");
const DB_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || "";
const memoryAccounts = new Map();
if (!DB_URL || !DB_TOKEN) console.log("WARNING: no database set, accounts will be lost on restart");

async function db(command) {
  const r = await fetch(DB_URL, {
    method: "POST",
    headers: { Authorization: "Bearer " + DB_TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(command),
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}

async function getAccount(key) {
  if (!DB_URL || !DB_TOKEN) return memoryAccounts.get(key) || null;
  const v = await db(["GET", "acct:" + key]);
  return v ? JSON.parse(v) : null;
}

async function createAccount(key, acct) {
  if (!DB_URL || !DB_TOKEN) {
    if (memoryAccounts.has(key)) return false;
    memoryAccounts.set(key, acct);
    return true;
  }
  // NX = only if nobody took the name a millisecond ago
  return (await db(["SET", "acct:" + key, JSON.stringify(acct), "NX"])) === "OK";
}

// funk tokens (the shop money). stored on its own key so nothing else has to change
const memoryTokens = new Map();
async function getTokens(key) {
  if (!DB_URL || !DB_TOKEN) return memoryTokens.get(key) || 0;
  const v = await db(["GET", "tokens:" + key]).catch(() => null);
  const n = parseInt(v, 10);
  return Number.isFinite(n) ? n : 0; // can be negative (owner took more than they had)
}
async function addTokens(key, amount) {
  const n = (await getTokens(key)) + Math.round(amount);
  if (!DB_URL || !DB_TOKEN) memoryTokens.set(key, n);
  else await db(["SET", "tokens:" + key, String(n)]).catch(() => {});
  const s = findSessionByName(key);
  if (s) send(s, { t: "tokens", n });
  return n;
}

// ------------------------------------------------------------ buying funk tokens with real money (Ko-fi)
// on ko-fi.com: Settings > More > API > Webhook URL = this server + "/kofi-webhook", then copy the
// Verification Token. Render > Environment needs KOFI_TOKEN (that token) and KOFI_URL (ur ko-fi page link).
// players pay on ur ko-fi page and write their FNF Online name in the message, the server finds the
// account and gives TOKENS_PER_DOLLAR tokens for every 1 (dollar / euro / whatever ur ko-fi uses).
const KOFI_TOKEN = process.env.KOFI_TOKEN || "";
const KOFI_URL = process.env.KOFI_URL || "";
const FM_PER_DOLLAR = 10; // FridayMoney for every 1 paid on ko-fi
// pay more = bonus on top (a DEAL): from this many dollars up, this much % extra
const FM_BONUS = [
  { from: 50, pct: 30 },
  { from: 20, pct: 20 },
  { from: 10, pct: 10 },
];
function fmFor(amount) {
  let pct = 0;
  for (const b of FM_BONUS) if (amount >= b.from) { pct = b.pct; break; }
  return Math.floor(amount * FM_PER_DOLLAR * (1 + pct / 100));
}
const paidMemory = new Set();
const unclaimed = []; // payments where we couldnt find the name (owner can give them by hand)

/** finds an account name written in the ko-fi message (or the name they paid with) */
async function kofiFindAccount(d) {
  const words = (String(d.message || "") + " " + String(d.from_name || "")).split(/[^A-Za-z0-9_\-]+/).filter((w) => w.length >= 3 && w.length <= 16);
  for (const w of words) {
    const acct = await getAccount(w.toLowerCase()).catch(() => null);
    if (acct) return w.toLowerCase();
  }
  return null;
}

async function onKofiPaid(d) {
  if (!d || !d.kofi_transaction_id) return;
  const amount = Number(d.amount) || 0;
  if (amount <= 0) return;
  let first;
  if (!DB_URL || !DB_TOKEN) {
    first = !paidMemory.has(d.kofi_transaction_id);
    paidMemory.add(d.kofi_transaction_id);
  } else first = (await db(["SET", "paid:" + d.kofi_transaction_id, "1", "NX"])) === "OK";
  if (!first) return;
  const key = await kofiFindAccount(d);
  const tokens = fmFor(amount); // FridayMoney (with the bonus)
  if (!key) {
    unclaimed.push({ at: Date.now(), from: String(d.from_name || ""), msg: String(d.message || "").slice(0, 100), amount, tokens });
    if (unclaimed.length > 50) unclaimed.shift();
    console.log(`ko-fi payment ${d.kofi_transaction_id} (${amount} ${d.currency}) from ${d.from_name}: no account name found in "${d.message}"`);
    return;
  }
  await addFM(key, tokens);
  console.log(`${key} bought ${tokens} FridayMoney on ko-fi (${amount} ${d.currency})`);
  const s = findSessionByName(key);
  if (s) send(s, { t: "buy_done", msg: "thanks! +" + tokens + " FridayMoney" });
}

// ---------- PayPal (buy straight from the game, no typing ur name: the game puts it in the payment for u)
// Render > Environment: PAYPAL_EMAIL = the email of ur PayPal account that gets the money.
// PayPal tells this server about each payment ("IPN", turned on by the notify_url in the link) and
// the server asks PayPal back if its real before giving anything. Render sets RENDER_EXTERNAL_URL by itself
// (if ur not on Render, set PUBLIC_URL to the servers https address).
const PAYPAL_EMAIL = (process.env.PAYPAL_EMAIL || "").trim().toLowerCase();
const PUBLIC_URL = (process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || "").replace(/\/+$/, "");
const PAYPAL_CURRENCY = process.env.PAYPAL_CURRENCY || "USD";

function paypalBase() {
  if (!PAYPAL_EMAIL || !PUBLIC_URL) return "";
  return "https://www.paypal.com/cgi-bin/webscr?cmd=_xclick&no_shipping=1&no_note=1&currency_code=" + encodeURIComponent(PAYPAL_CURRENCY) +
    "&business=" + encodeURIComponent(PAYPAL_EMAIL) + "&notify_url=" + encodeURIComponent(PUBLIC_URL + "/paypal-ipn");
}

async function onPaypalIpn(raw) {
  // 1. ask PayPal if this message is real
  const check = await fetch("https://ipnpb.paypal.com/cgi-bin/webscr", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded", "User-Agent": "FNF-Online-Server" },
    body: "cmd=_notify-validate&" + raw,
  });
  const verdict = (await check.text()).trim();
  if (verdict !== "VERIFIED") return console.log("paypal: message not verified (" + verdict + ")");
  const p = new URLSearchParams(raw);
  // 2. only finished payments, to ur account, in ur currency
  if (p.get("payment_status") !== "Completed") return;
  if (String(p.get("receiver_email") || p.get("business") || "").toLowerCase() !== PAYPAL_EMAIL) return console.log("paypal: payment for someone else");
  if (p.get("mc_currency") !== PAYPAL_CURRENCY) return console.log("paypal: wrong currency " + p.get("mc_currency"));
  const txn = String(p.get("txn_id") || "");
  const amount = Number(p.get("mc_gross")) || 0;
  if (!txn || amount <= 0) return;
  let first;
  if (!DB_URL || !DB_TOKEN) {
    first = !paidMemory.has("pp" + txn);
    paidMemory.add("pp" + txn);
  } else first = (await db(["SET", "paid:pp" + txn, "1", "NX"])) === "OK";
  if (!first) return;
  // 3. the account the game put in the payment
  const name = String(p.get("custom") || "").toLowerCase().replace(/[^a-z0-9_\-]/g, "").slice(0, 16);
  const acct = name ? await getAccount(name).catch(() => null) : null;
  const fm = fmFor(amount);
  if (!acct) {
    unclaimed.push({ at: Date.now(), from: String(p.get("payer_email") || ""), msg: "paypal, account: " + name, amount, tokens: fm });
    if (unclaimed.length > 50) unclaimed.shift();
    return console.log("paypal payment " + txn + " (" + amount + "): no account " + name);
  }
  await addFM(name, fm);
  console.log(name + " bought " + fm + " FridayMoney with paypal (" + amount + ")");
  const s = findSessionByName(name);
  if (s) send(s, { t: "buy_done", msg: "thanks! +" + fm + " FridayMoney" });
}

// FridayMoney: the money u buy with real money (ko-fi), or get in ranked (+1 win, -2 loss, can go negative)
const memoryFM = new Map();
async function getFM(key) {
  if (!DB_URL || !DB_TOKEN) return memoryFM.get(key) || 0;
  const v = await db(["GET", "fm:" + key]).catch(() => null);
  const n = parseInt(v, 10);
  return Number.isFinite(n) ? n : 0;
}
async function addFM(key, amount) {
  key = String(key).toLowerCase();
  const n = (await getFM(key)) + Math.round(amount);
  if (!DB_URL || !DB_TOKEN) memoryFM.set(key, n);
  else await db(["SET", "fm:" + key, String(n)]).catch(() => {});
  const s = findSessionByName(key);
  if (s) send(s, { t: "fm", n });
  return n;
}
const FM_WIN = 1;
const FM_LOSS = 2;

// ---------- FridayMoney shop: name colors, titles (show like badges), swap for tokens, name change
const FM_ITEMS = {
  c_red: { kind: "color", v: "red", price: 20 },
  c_orange: { kind: "color", v: "orange", price: 20 },
  c_yellow: { kind: "color", v: "yellow", price: 20 },
  c_green: { kind: "color", v: "green", price: 20 },
  c_cyan: { kind: "color", v: "cyan", price: 20 },
  c_blue: { kind: "color", v: "blue", price: 20 },
  c_purple: { kind: "color", v: "purple", price: 20 },
  c_pink: { kind: "color", v: "pink", price: 20 },
  c_gold: { kind: "color", v: "gold", price: 50 },
  c_rainbow: { kind: "color", v: "rainbow", price: 100 },
  t_funky: { kind: "title", v: "FUNKY", price: 30 },
  t_supporter: { kind: "title", v: "SUPPORTER", price: 30 },
  t_beatboss: { kind: "title", v: "BEAT BOSS", price: 50 },
  t_legend: { kind: "title", v: "LEGEND", price: 60 },
  t_goat: { kind: "title", v: "GOAT", price: 80 },
  t_rich: { kind: "title", v: "RICH", price: 150 },
};
const FM_SWAP = { fm: 10, tokens: 100 }; // 10 FridayMoney -> 100 funk tokens (1 FM = 10)
const FM_RENAME = 50;
const CZ_PRICE = 50; // FridayMoney per customizer use
const NAME_COLORS = ["red", "orange", "yellow", "green", "cyan", "blue", "purple", "pink", "gold", "rainbow"];
let titleCache = {}; // name -> bought title (shown like a badge, an owner badge wins)
const memoryFMShop = new Map();
async function getFMShop(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryFMShop.get(key) || null;
  else {
    const v = await db(["GET", "fmshop:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = [];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (FM_ITEMS[id] && !owned.includes(id)) owned.push(id);
  return { owned };
}
async function saveFMShop(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryFMShop.set(key, { owned: d.owned });
  else await db(["SET", "fmshop:" + key, JSON.stringify({ owned: d.owned })]).catch(() => {});
}
async function fmShopState(key) {
  const d = await getFMShop(key);
  const st = await getStats(key);
  const title = titleCache[key] || "";
  let tId = "";
  for (const [id, it] of Object.entries(FM_ITEMS)) if (it.kind === "title" && it.v === title) tId = id;
  let cId = "";
  for (const [id, it] of Object.entries(FM_ITEMS)) if (it.kind === "color" && it.v === st.ncolor) cId = id;
  return { t: "fmshop", owned: d.owned, color: cId, title: tId, fm: await getFM(key) };
}

// shop characters: id -> price in funk tokens (bf is free, everyone has it)
const SHOP_CHARS = { bf: 0, pico: 100, dad: 150, spooky: 150, tankman: 200, mom: 250, monster: 300, senpai: 300, "bf-pixel": 250, "bf-christmas": 200, "bf-car": 150, "bf-dark": 200, "bf-holding-gf": 300, "pico-playable": 150, "pico-pixel": 250, "pico-christmas": 200, "pico-dark": 200, "pico-holding-nene": 300, "spooky-dark": 200, "mom-car": 250, "parents-christmas": 400, "monster-christmas": 350, "senpai-angry": 300, spirit: 400, "neo-bf": 400, "neo-bf-christmas": 300, "neo-bf-car": 250, "neo-bf-dark": 300, "evil-jads": 400, "evil-jads-christmas": 300, "evil-jads-dark": 300, "evil-jads-pixel": 300, darnell: 350 }; // gf was removed from the shop
const memoryChars = new Map();
async function getChars(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryChars.get(key) || null;
  else {
    const v = await db(["GET", "chars:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = ["bf"];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (SHOP_CHARS[id] !== undefined && !owned.includes(id)) owned.push(id);
  const eq = d && owned.includes(d.eq) ? d.eq : "bf";
  return { owned, eq };
}
async function saveChars(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryChars.set(key, d);
  else await db(["SET", "chars:" + key, JSON.stringify(d)]).catch(() => {});
}

// loading screens (same idea as characters, "default" is free)
const SHOP_LOADS = { default: 0, buddies: 100, crew: 150, vonline: 200, evil: 250, nunya: 200, bfcracks: 150, veritytung: 150, jadspop: 200, scroll: 150, bfload: 150, loadin: 100, bfgf: 150 };
const memoryLoads = new Map();
async function getLoads(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryLoads.get(key) || null;
  else {
    const v = await db(["GET", "loads:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = ["default"];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (SHOP_LOADS[id] !== undefined && !owned.includes(id)) owned.push(id);
  const eq = d && owned.includes(d.eq) ? d.eq : "default";
  return { owned, eq };
}
async function saveLoads(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryLoads.set(key, d);
  else await db(["SET", "loads:" + key, JSON.stringify(d)]).catch(() => {});
}

// arrow skins (same idea as loading screens, "default" = the normal arrows, free)
const SHOP_NOTES = { default: 0, mono: 100, pixel: 150, pixelgray: 150 };
const memoryNotes = new Map();
async function getNotes(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryNotes.get(key) || null;
  else {
    const v = await db(["GET", "notes:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = ["default"];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (SHOP_NOTES[id] !== undefined && !owned.includes(id)) owned.push(id);
  const eq = d && owned.includes(d.eq) ? d.eq : "default";
  return { owned, eq };
}
async function saveNotes(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryNotes.set(key, d);
  else await db(["SET", "notes:" + key, JSON.stringify(d)]).catch(() => {});
}

// pets (follow u in the map). "none" = no pet, free
const SHOP_PETS = { none: 0, dog: 50, brainslug: 50, bedcrab: 50 }; // pets cost FridayMoney (not funk tokens)
const memoryPets = new Map();
async function getPets(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryPets.get(key) || null;
  else {
    const v = await db(["GET", "pets:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = ["none"];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (SHOP_PETS[id] !== undefined && !owned.includes(id)) owned.push(id);
  const eq = d && owned.includes(d.eq) ? d.eq : "none";
  return { owned, eq };
}
async function savePets(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryPets.set(key, d);
  else await db(["SET", "pets:" + key, JSON.stringify(d)]).catch(() => {});
}

// profile picture frames. shop ones are bought, rank ones u get by having that rank (rating >= the number)
// the equipped one is saved in the stats (st.frame) and sent along with the picture as "pfp#frame"
const SHOP_FRAMES = { none: 0, red: 100, blue: 100, green: 100, yellow: 100, cyan: 100, magenta: 100, purple: 100, cute: 200, stars: 200, evil: 250, slime: 250, fire: 300 };
const RANK_FRAMES = { silver: 1300, gold: 1600, platinum: 2000, diamond: 2500 }; // same numbers as rankName
const memoryFrames = new Map();
async function getFrames(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryFrames.get(key) || null;
  else {
    const v = await db(["GET", "frames:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = ["none"];
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (SHOP_FRAMES[id] !== undefined && !owned.includes(id)) owned.push(id);
  const st = await getStats(key);
  const eq = frameOk(st, st.frame, owned) ? st.frame : "none";
  return { owned, eq };
}
async function saveFrames(key, d) {
  const data = { owned: d.owned };
  if (!DB_URL || !DB_TOKEN) memoryFrames.set(key, data);
  else await db(["SET", "frames:" + key, JSON.stringify(data)]).catch(() => {});
}
/** can this player show this frame (rank frames need the rating, shop ones need to be owned if we know the list) */
function frameOk(st, id, owned) {
  if (!id || id === "none") return false;
  if (RANK_FRAMES[id] !== undefined) return (st.rating || 0) >= RANK_FRAMES[id];
  if (SHOP_FRAMES[id] === undefined) return false;
  return owned ? owned.includes(id) : true;
}

// emotes: bought in the shop, nobody owns any for free (no equip, u just own them)
const SHOP_EMOTES = { bfhey: 0, bfready: 0, bfcrouch: 10, bfdance: 150, bflove: 150, bfchoccy: 150, bfhonest: 200, bfflop: 150, bfexcuse: 200, bfthumbs: 150, bfbabe: 200, emsmh: 150, emgun: 200, empico: 150, emwave: 150, empicopeace: 150, emplush: 200, emgfplush: 200, embfplush2: 200, emscared: 150, emtank: 150, emchill: 150, emoops: 150, emblush: 150, emyay: 150, embreak: 25, emoof: 75, em3ddance: 100, emmicbop: 75 };
const FREE_EMOTES = ["bfhey", "bfready"]; // everyone has these
const memoryEmotes = new Map();
async function getEmotes(key) {
  let d = null;
  if (!DB_URL || !DB_TOKEN) d = memoryEmotes.get(key) || null;
  else {
    const v = await db(["GET", "emotes:" + key]).catch(() => null);
    try { d = v ? JSON.parse(v) : null; } catch { d = null; }
  }
  const owned = FREE_EMOTES.slice();
  if (d && Array.isArray(d.owned)) for (const id of d.owned) if (Object.prototype.hasOwnProperty.call(SHOP_EMOTES, id) && !owned.includes(id)) owned.push(id);
  return { owned, eq: "" };
}
async function saveEmotes(key, d) {
  if (!DB_URL || !DB_TOKEN) memoryEmotes.set(key, d);
  else await db(["SET", "emotes:" + key, JSON.stringify({ owned: d.owned })]).catch(() => {});
}

// removes an account + its rank, friends, requests, badge (used by delete + rename)
async function deleteAccount(key) {
  for (const f of await getFriends(key)) await setFriend(f, key, false);
  allAccounts.delete(key);
  statsCache.delete(key);
  delete badgeCache[key];
  if (!DB_URL || !DB_TOKEN) {
    memoryAccounts.delete(key);
    memoryStats.delete(key);
    memoryFriends.delete(key);
    return;
  }
  memoryTokens.delete(key);
  memoryChars.delete(key);
  memoryLoads.delete(key);
  memoryEmotes.delete(key);
  for (const k of ["acct:", "stats:", "friends:", "freq:", "unread:", "tokens:", "chars:", "loads:", "emotes:", "notes:", "frames:", "fm:", "fmshop:"]) await db(["DEL", k + key]).catch(() => {});
  await db(["ZREM", "lb", key]).catch(() => {});
  await db(["HDEL", "badges", key]).catch(() => {});
  await db(["HDEL", "titles", key]).catch(() => {});
  delete titleCache[key];
}

// every account name (lowercase -> how they typed it), kept in memory so the owner list is free
const allAccounts = new Map();

async function loadAllAccounts() {
  if (!DB_URL || !DB_TOKEN) return;
  try {
    let cursor = "0";
    const keys = [];
    do {
      const [next, batch] = await db(["SCAN", cursor, "MATCH", "acct:*", "COUNT", "500"]);
      cursor = String(next);
      keys.push(...batch);
    } while (cursor !== "0");
    for (let i = 0; i < keys.length; i += 100) {
      const chunk = keys.slice(i, i + 100);
      const vals = await db(["MGET", ...chunk]);
      vals.forEach((v, j) => {
        const lower = chunk[j].slice(5);
        let display = lower;
        try {
          display = JSON.parse(v).name || lower;
        } catch {}
        allAccounts.set(lower, display);
      });
    }
    console.log(`loaded ${allAccounts.size} accounts`);
  } catch (e) {
    console.log("couldnt load account list:", e.message);
  }
}

// ------------------------------------------------------------ owner + bans
// accounts in OWNERS (Render > Environment, comma separated) can use owner tools. default: Owner
const OWNERS = (process.env.OWNERS || "Owner").split(",").map((n) => n.trim().toLowerCase()).filter(Boolean);
const memoryBans = new Set();

// accounts the main owner (OWNERS) gave admin access to in the admin panel. saved in the database (set "admins")
const adminSet = new Set();
function isRootOwner(name) {
  return OWNERS.includes(String(name || "").toLowerCase());
}
function isOwnerName(name) {
  return isRootOwner(name) || adminSet.has(String(name || "").toLowerCase());
}
async function loadAdmins() {
  if (!DB_URL || !DB_TOKEN) return;
  try {
    for (const k of (await db(["SMEMBERS", "admins"])) || []) adminSet.add(String(k).toLowerCase());
    console.log(`loaded ${adminSet.size} extra admins`);
  } catch (e) {
    console.log("couldnt load admins:", e.message);
  }
}

// The admin build of the mod has a file (adminkey.txt) the public build doesnt. Set ADMIN_BUILD_KEY on Render to
// the text inside it: then admin tools need BOTH an admin account AND that file. Not set = only the account counts.
const ADMIN_BUILD_KEY = (process.env.ADMIN_BUILD_KEY || "").trim();
if (!ADMIN_BUILD_KEY) console.log("WARNING: ADMIN_BUILD_KEY isnt set, admin accounts work on any build of the mod");
function keyMatches(b64) {
  if (!ADMIN_BUILD_KEY) return true;
  try {
    const got = Buffer.from(String(b64 || ""), "base64").toString("utf8").trim();
    const a = Buffer.from(got);
    const b = Buffer.from(ADMIN_BUILD_KEY);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  } catch {
    return false;
  }
}
// can this connection use admin tools right now? (admin account + the admin build)
function canAdmin(c) {
  return !!c && isOwnerName(c.name) && c.keyOk === true;
}

async function isBanned(name) {
  const key = String(name || "").toLowerCase();
  const on = !DB_URL || !DB_TOKEN ? memoryBans.has(key) : (await db(["SISMEMBER", "bans", key])) === 1;
  if (!on) return false;
  // temp bans run out by themselves
  const info = await getKV("baninfo", key);
  if (info && info.until && Date.now() > info.until) {
    await setBanned(key, false);
    return false;
  }
  return true;
}

// small json values in a hash ("baninfo", "mutes", "badges")
const memoryKV = new Map();
async function getKV(hash, key) {
  if (!DB_URL || !DB_TOKEN) {
    const m = memoryKV.get(hash);
    return m && m.has(key) ? m.get(key) : null;
  }
  try {
    const v = await db(["HGET", hash, key]);
    return v ? JSON.parse(v) : null;
  } catch {
    return null;
  }
}
async function setKV(hash, key, value) {
  if (!DB_URL || !DB_TOKEN) {
    if (!memoryKV.has(hash)) memoryKV.set(hash, new Map());
    if (value === null) memoryKV.get(hash).delete(key);
    else memoryKV.get(hash).set(key, value);
    return;
  }
  if (value === null) await db(["HDEL", hash, key]);
  else await db(["HSET", hash, key, JSON.stringify(value)]);
}
async function getAllKV(hash) {
  const out = {};
  if (!DB_URL || !DB_TOKEN) {
    for (const [k, v] of memoryKV.get(hash) || []) out[k] = v;
    return out;
  }
  try {
    const r = (await db(["HGETALL", hash])) || [];
    for (let i = 0; i + 1 < r.length; i += 2) {
      try {
        out[r[i]] = JSON.parse(r[i + 1]);
      } catch {}
    }
  } catch {}
  return out;
}

function timeLeft(until) {
  if (!until) return "forever";
  const mins = Math.max(1, Math.round((until - Date.now()) / 60000));
  if (mins < 60) return mins + " min";
  if (mins < 2880) {
    const h = Math.round(mins / 60);
    return h + (h === 1 ? " hour" : " hours");
  }
  const d = Math.round(mins / 1440);
  return d + (d === 1 ? " day" : " days");
}

async function banMessage(key) {
  const info = await getKV("baninfo", key);
  let m = "this account is banned";
  if (info) {
    m += info.until ? " for " + timeLeft(info.until) : " forever";
    if (info.reason) m += ": " + info.reason;
  }
  const ap = await getKV("appeals", key);
  if (ap && ap.state === "pending") m += "\n(ur appeal was sent, wait for an answer)";
  else if (ap && ap.state === "denied") m += "\n(ur appeal was denied" + (ap.note ? ": " + ap.note : "") + ")";
  return m;
}
async function appealState(key) {
  const ap = await getKV("appeals", key);
  return ap ? ap.state : "";
}

// badges like VIP / TESTER (cached in memory, theres not many)
let badgeCache = {};
function badgeOf(name) {
  const k = String(name).toLowerCase();
  return badgeCache[k] || titleCache[k] || null;
}

// server settings the owner changes in game (maintenance, news popup, blocked mods)
let serverConfig = { maintenance: false, news: null, blockedMods: [], blockedWords: [] };

// ---------- word filter: blocked words become *** (also catches l33t, sp a c e s and looong letters)
const LEET = { a: "[a4@]", e: "[e3]", i: "[i1!l|]", o: "[o0]", s: "[s5$]", t: "[t7+]", g: "[g9]", b: "[b8]", l: "[l1|i]" };
let wordRegexes = [];
function escapeRe(x) {
  return x.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
function buildWordFilter() {
  wordRegexes = (serverConfig.blockedWords || []).map((w) => {
    const letters = [...w.toLowerCase()].map((ch) => (LEET[ch] || escapeRe(ch)) + "+");
    return new RegExp(letters.join("[^\\p{L}\\p{N}]*"), "giu");
  });
}
function filterText(t) {
  if (!t) return t;
  for (const re of wordRegexes) t = t.replace(re, (m) => "*".repeat(m.length));
  return t;
}
function hasBlockedWord(t) {
  return !!t && wordRegexes.some((re) => {
    re.lastIndex = 0;
    const hit = re.test(t);
    re.lastIndex = 0;
    return hit;
  });
}

// ---------- timeouts: cant play or chat for a while (still logged in)
// banned or timed out = no map
async function mapBlockMsg(c) {
  if (!c || isOwnerName(c.name)) return null;
  if (await isBanned(c.name)) return await banMessage(c.name.toLowerCase());
  return await timeoutMsg(c);
}
async function muteMsg(c) {
  if (!c || isOwnerName(c.name)) return null;
  const mute = await getKV("mutes", c.name.toLowerCase());
  if (mute && (!mute.until || Date.now() < mute.until)) return "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "");
  return null;
}
async function timeoutMsg(c) {
  if (!c || isOwnerName(c.name)) return null;
  const to = await getKV("timeouts", c.name.toLowerCase());
  if (!to || !to.until || Date.now() >= to.until) return null;
  return "ur timed out for " + timeLeft(to.until) + (to.reason ? " (" + to.reason + ")" : "");
}
async function loadConfig() {
  try {
    if (DB_URL && DB_TOKEN) {
      const v = await db(["GET", "config"]);
      if (v) serverConfig = Object.assign(serverConfig, JSON.parse(v));
    }
    if (!Array.isArray(serverConfig.blockedWords)) serverConfig.blockedWords = [];
    buildWordFilter();
    badgeCache = await getAllKV("badges");
    titleCache = await getAllKV("titles");
  } catch (e) {
    console.log("config load failed:", e.message);
  }
}
async function saveConfig() {
  if (DB_URL && DB_TOKEN) await db(["SET", "config", JSON.stringify(serverConfig)]).catch(() => {});
}
function simpleKey(t) {
  return String(t || "").toLowerCase().replace(/[^a-z0-9]/g, "");
}

// reports from players
const memoryReports = [];
async function addReport(r) {
  if (!DB_URL || !DB_TOKEN) {
    memoryReports.push(r);
    while (memoryReports.length > 100) memoryReports.shift();
    return;
  }
  await db(["RPUSH", "reports", JSON.stringify(r)]);
  await db(["LTRIM", "reports", "-100", "-1"]);
}
async function getReports() {
  if (!DB_URL || !DB_TOKEN) return memoryReports.slice();
  try {
    return ((await db(["LRANGE", "reports", "0", "-1"])) || []).map((x) => {
      try {
        return JSON.parse(x);
      } catch {
        return null;
      }
    }).filter((x) => x);
  } catch {
    return [];
  }
}
async function setReports(list) {
  if (!DB_URL || !DB_TOKEN) {
    memoryReports.length = 0;
    memoryReports.push(...list);
    return;
  }
  await db(["DEL", "reports"]);
  for (const r of list) await db(["RPUSH", "reports", JSON.stringify(r)]);
}

// todays numbers for the owner stats page (reset every day, UTC)
let today = { day: new Date().toISOString().slice(0, 10), peak: 0, matches: 0, newAccounts: 0, songs: {} };
function todayStats() {
  const d = new Date().toISOString().slice(0, 10);
  if (today.day !== d) today = { day: d, peak: 0, matches: 0, newAccounts: 0, songs: {} };
  return today;
}

async function setBanned(name, banned) {
  const key = String(name || "").toLowerCase();
  if (!DB_URL || !DB_TOKEN) {
    if (banned) memoryBans.add(key);
    else memoryBans.delete(key);
    return;
  }
  await db([banned ? "SADD" : "SREM", "bans", key]);
}

async function listBans() {
  if (!DB_URL || !DB_TOKEN) return [...memoryBans];
  return (await db(["SMEMBERS", "bans"])) || [];
}

// ------------------------------------------------------------ ranked stats + friends
const memoryStats = new Map();
const statsCache = new Map(); // lower name -> stats (saves database reads)
const memoryFriends = new Map(); // lower name -> Set of lower names

function newStats() {
  return { w: 0, l: 0, streak: 0, best: 0, rating: 1000, games: 0 };
}

async function getStats(name) {
  const key = String(name || "").toLowerCase();
  if (statsCache.has(key)) return statsCache.get(key);
  let st = null;
  try {
    if (!DB_URL || !DB_TOKEN) st = memoryStats.get(key) || null;
    else {
      const v = await db(["GET", "stats:" + key]);
      if (v) st = JSON.parse(v);
    }
  } catch (e) {
    console.log("stats read failed:", e.message);
  }
  st = Object.assign(newStats(), st || {});
  statsCache.set(key, st);
  return st;
}

async function saveStats(name, st) {
  const key = String(name || "").toLowerCase();
  statsCache.set(key, st);
  if (!DB_URL || !DB_TOKEN) {
    memoryStats.set(key, st);
    return;
  }
  try {
    await db(["SET", "stats:" + key, JSON.stringify(st)]);
    await db(["ZADD", "lb", String(Math.round(st.rating)), key]);
  } catch (e) {
    console.log("stats save failed:", e.message);
  }
}

function rankName(r) {
  // (raised: u start at 1000 = BRONZE now)
  if (r < 1300) return "BRONZE";
  if (r < 1600) return "SILVER";
  if (r < 2000) return "GOLD";
  if (r < 2500) return "PLATINUM";
  if (r < 3000) return "DIAMOND";
  return "CHAMPION";
}

function displayName(key) {
  return allAccounts.get(key) || key;
}

function publicStats(name, st) {
  return {
    name: displayName(String(name).toLowerCase()) || name,
    rating: Math.round(st.rating),
    rank: rankName(st.rating),
    w: st.w,
    l: st.l,
    streak: st.streak,
    best: st.best,
    owner: isOwnerName(name),
    badge: badgeOf(name),
    pfp: rememberPfp(name, st),
  };
}

// profile pictures we already know (friends list / lobby without loading everyones stats)
const pfpCache = {};
function rememberPfp(name, st) {
  const p = pfpOf(st);
  pfpCache[String(name).toLowerCase()] = p;
  return p;
}
async function pfpFor(key) {
  key = String(key).toLowerCase();
  if (pfpCache[key]) return pfpCache[key];
  return rememberPfp(key, await getStats(key));
}

// profile pictures (character icons from the base game)
// every built in picture the mod has (images/online/pfp/profilePicture-<id>.png). a picture missing here gets refused
const PFPS = ["default1", "default2", "default3", "boyfriend", "girlfriend", "dad", "mom", "pico", "darnell", "nene", "tankman", "otis", "sky", "bambi", "beta", "bob", "carol", "dave", "garcello", "hex", "jads", "kids", "nonsense", "pink", "qt", "red", "ron", "servente", "sunky", "whitty", "bfbutbad"];
const OLD_PFPS = { bf: "boyfriend", gf: "girlfriend", dad: "dad", mom: "mom", pico: "pico", darnell: "darnell", nene: "nene", tankman: "tankman" };
function pfpOf(st) {
  const p = OLD_PFPS[st.pfp] || st.pfp;
  const base = PFPS.includes(p) || isCustomPfp(p) ? p : "default1";
  // the frame goes along with the picture so everyone who sees it gets it too
  const fr = frameOk(st, st.frame) ? st.frame : "";
  const col = NAME_COLORS.includes(st.ncolor) ? st.ncolor : "";
  // "pic#frame|color" (the game reads both, older games just see a picture they dont know the end of)
  if (!fr && !col) return base;
  return base + "#" + (fr || "none") + (col ? "|" + col : "");
}

// ------------------------------------------------------------ custom profile pictures
// st.pfp = "custom-<random id>", the picture itself is saved separately (base64) under that id
// moving pictures are a png sheet of square frames, the id ends with "-a<frames>f<frames per second>"
const MAX_PFP_BYTES = 1024 * 1024;
const MAX_PFP_SIDE = 1500;
const memoryPfps = new Map();
const MAX_ANIM_BYTES = 5 * 1024 * 1024; // gif / webp before converting
const FRAME_SIDE = 192; // must match the mod
const SHEET_COLS = 5; // must match the mod
const MAX_FRAMES = 20;
const sheetSize = (n) => [Math.min(n, SHEET_COLS) * FRAME_SIDE, Math.ceil(n / SHEET_COLS) * FRAME_SIDE];

// gif / animated webp -> sheet. keeps the same total length, picks frames evenly over time
async function makeSheet(bytes, meta) {
  const opts = { limitInputPixels: 4000 * 4000 };
  const delays = Array.from({ length: meta.pages }, (_, i) => (meta.delay && meta.delay[i] > 10 ? meta.delay[i] : 100));
  const total = delays.reduce((a, b) => a + b, 0);
  for (const max of [MAX_FRAMES, 16, 12, 8]) {
    const n = Math.min(max, meta.pages);
    const frames = [];
    let page = 0;
    let end = delays[0];
    for (let i = 0; i < n; i++) {
      if (n === meta.pages) page = i;
      else while (end <= (i * total) / n) end += delays[++page];
      const input = await sharp(bytes, { ...opts, page })
        .resize(FRAME_SIDE, FRAME_SIDE, { fit: "contain", background: { r: 0, g: 0, b: 0, alpha: 0 } })
        .ensureAlpha()
        .png()
        .toBuffer();
      frames.push({ input, left: (i % SHEET_COLS) * FRAME_SIDE, top: Math.floor(i / SHEET_COLS) * FRAME_SIDE });
    }
    const [width, height] = sheetSize(n);
    const canvas = () => sharp({ create: { width, height, channels: 4, background: { r: 0, g: 0, b: 0, alpha: 0 } } }).composite(frames);
    let png = await canvas().png().toBuffer();
    if (png.length > MAX_PFP_BYTES) png = await canvas().png({ palette: true }).toBuffer(); // fewer colors = smaller
    if (png.length <= MAX_PFP_BYTES) return { png, frames: n, fps: Math.max(1, Math.min(30, Math.round((n * 1000) / total))) };
  }
  return null;
}

// every frame that can be shown gets checked on its own. returns null if all ok
async function checkSheet(bytes, count) {
  if (!OPENAI_KEY || !sharp) return "moving pictures arent set up on the server";
  for (let i = 0; i < count; i += 4) {
    const batch = [];
    for (let k = i; k < Math.min(i + 4, count); k++) {
      batch.push(
        sharp(bytes)
          .extract({ left: (k % SHEET_COLS) * FRAME_SIDE, top: Math.floor(k / SHEET_COLS) * FRAME_SIDE, width: FRAME_SIDE, height: FRAME_SIDE })
          .png()
          .toBuffer()
          .then((frame) => checkPicture(frame.toString("base64"), "image/png"))
      );
    }
    const refused = (await Promise.all(batch)).find((r) => r);
    if (refused) return refused;
  }
  return null;
}

function isCustomPfp(id) {
  return typeof id === "string" && /^custom-[a-f0-9]{24}(-a([2-9]|1\d|20)f([1-9]|[12]\d|30))?$/.test(id);
}
async function getPfpImage(id) {
  if (!isCustomPfp(id)) return null;
  if (!DB_URL || !DB_TOKEN) return memoryPfps.get(id) || null;
  return await db(["GET", "pfpimg2:" + id]);
}
async function savePfpImage(id, data) {
  if (!DB_URL || !DB_TOKEN) memoryPfps.set(id, data);
  else await db(["SET", "pfpimg2:" + id, data]);
}
async function deletePfpImage(id) {
  if (!isCustomPfp(id)) return;
  if (!DB_URL || !DB_TOKEN) memoryPfps.delete(id);
  else await db(["DEL", "pfpimg2:" + id]).catch(() => {});
}

// [width, height] read from the file itself, null if it isnt a png / jpeg
function imageSize(b) {
  if (b.length > 24 && b.subarray(0, 8).toString("hex") === "89504e470d0a1a0a" && b.toString("ascii", 12, 16) === "IHDR")
    return [b.readUInt32BE(16), b.readUInt32BE(20)];
  if (b.length > 4 && b[0] === 0xff && b[1] === 0xd8) {
    let i = 2;
    while (i + 9 < b.length) {
      if (b[i] !== 0xff) return null;
      const m = b[i + 1];
      if (m === 0xff) {
        i++;
        continue;
      }
      if (m >= 0xc0 && m <= 0xcf && m !== 0xc4 && m !== 0xc8 && m !== 0xcc) return [b.readUInt16BE(i + 7), b.readUInt16BE(i + 5)];
      i += 2 + b.readUInt16BE(i + 2);
    }
  }
  return null;
}

// ------------------------------------------------------------ picture checker (OpenAI moderation)
// needs OPENAI_API_KEY (Render > Environment). if the check cant run, the picture is refused.
const OPENAI_KEY = process.env.OPENAI_API_KEY || "";
const BLOCKED_PICTURE = ["sexual", "violence/graphic", "self-harm", "self-harm/intent", "self-harm/instructions"];
const MAX_SEXUAL_SCORE = 0.4; // stricter than the default flag. lower = stricter

// returns null if the picture is ok, otherwise the reason its refused
async function checkPicture(base64, mime) {
  if (!OPENAI_KEY) return "custom pictures are off (owner hasnt set up the picture checker)";
  try {
    const r = await fetch("https://api.openai.com/v1/moderations", {
      method: "POST",
      headers: { Authorization: "Bearer " + OPENAI_KEY, "Content-Type": "application/json" },
      body: JSON.stringify({ model: "omni-moderation-latest", input: [{ type: "image_url", image_url: { url: "data:" + mime + ";base64," + base64 } }] }),
      signal: AbortSignal.timeout(20000),
    });
    if (!r.ok) throw new Error("checker said " + r.status);
    const result = (await r.json()).results?.[0];
    if (!result?.categories || typeof result.category_scores?.sexual !== "number") throw new Error("unexpected checker reply");
    if (BLOCKED_PICTURE.some((k) => result.categories[k]) || result.category_scores.sexual >= MAX_SEXUAL_SCORE) return "that picture isnt allowed";
    return null;
  } catch (e) {
    console.log("picture check failed:", e.message);
    return "couldnt check the picture, try again later";
  }
}

// ------------------------------------------------------------ gif / webp -> png (the game gets plain png)
let sharp = null;
try {
  sharp = require("sharp");
} catch {
  console.log("WARNING: sharp isnt installed, gif + webp pictures are off");
}

// nothing is saved here: the png goes back to the player, then gets uploaded + checked like any picture
async function onPfpConvert(body, ip) {
  if (shuttingDown) return { ok: false, error: "Server Is Down. Be Back Soon!" };
  if (tooMany("convip:" + ip, 20, 60000)) return { ok: false, error: "too many tries, wait a minute" };
  const name = await checkToken(body.name, body.token);
  if (!name) return { ok: false, error: "log in again" };
  if (await isBanned(name)) return { ok: false, error: "ur banned" };
  if (tooMany("conv:" + name.toLowerCase(), 6, 60000)) return { ok: false, error: "too many tries, wait a minute" };
  if (!sharp) return { ok: false, error: "gif + webp arent set up on the server" };
  const bytes = Buffer.from(String(body.data || ""), "base64");
  if (bytes.length > MAX_ANIM_BYTES) return { ok: false, error: "too big, max is 5 MB" };
  const isGif = /^GIF8[79]a/.test(bytes.toString("latin1", 0, 6));
  const isWebp = bytes.toString("latin1", 0, 4) === "RIFF" && bytes.toString("latin1", 8, 12) === "WEBP";
  if (!isGif && !isWebp) return { ok: false, error: "thats not a gif or webp" };
  try {
    const meta = await sharp(bytes, { limitInputPixels: 4000 * 4000 }).metadata();
    if (meta.pages > 1) {
      if (meta.pages > 500) return { ok: false, error: "too many frames, max is 500" };
      const sheet = await makeSheet(bytes, meta);
      if (!sheet) return { ok: false, error: "couldnt make that animation small enough" };
      return { ok: true, data: sheet.png.toString("base64"), frames: sheet.frames, fps: sheet.fps };
    }
    // still picture: shrink until the png fits in 1 MB
    for (const side of [750, 512, 384, 256]) {
      const png = await sharp(bytes, { limitInputPixels: 4000 * 4000 })
        .resize(side, side, { fit: "inside", withoutEnlargement: true })
        .png()
        .toBuffer();
      if (png.length <= MAX_PFP_BYTES) return { ok: true, data: png.toString("base64") };
    }
    return { ok: false, error: "couldnt make that picture small enough" };
  } catch (e) {
    console.log("picture convert failed:", e.message);
    return { ok: false, error: "couldnt open that picture (too large or broken)" };
  }
}

async function onPfpUpload(body, ip) {
  if (shuttingDown) return { ok: false, error: "Server Is Down. Be Back Soon!" };
  if (tooMany("pfpip:" + ip, 20, 60000)) return { ok: false, error: "too many uploads, wait a minute" };
  const name = await checkToken(body.name, body.token);
  if (!name) return { ok: false, error: "log in again" };
  if (await isBanned(name)) return { ok: false, error: "ur banned" };
  if (tooMany("pfp:" + name.toLowerCase(), 6, 60000)) return { ok: false, error: "too many uploads, wait a minute" };
  if (typeof body.data !== "string" || !body.data) return { ok: false, error: "no picture" };
  const bytes = Buffer.from(body.data, "base64");
  if (bytes.length > MAX_PFP_BYTES) return { ok: false, error: "too big, max is 1 MB" };
  const size = imageSize(bytes);
  if (!size || !size[0] || !size[1]) return { ok: false, error: "only png or jpg pictures" };
  if (size[0] > MAX_PFP_SIDE || size[1] > MAX_PFP_SIDE) return { ok: false, error: "too big, max is 1500x1500" };

  const frames = Number(body.frames) || 0;
  let suffix = "";
  if (frames > 1) {
    const fps = Number(body.fps);
    if (!Number.isInteger(frames) || frames > MAX_FRAMES || !Number.isInteger(fps) || fps < 1 || fps > 30) return { ok: false, error: "bad animation" };
    const [w, h] = sheetSize(frames);
    if (bytes[0] === 0xff || size[0] !== w || size[1] !== h) return { ok: false, error: "bad animation" };
    suffix = "-a" + frames + "f" + fps;
  }

  const st = await getStats(name);
  const old = st.pfp;
  const data = bytes.toString("base64");
  const sameKind = isCustomPfp(old) && old.slice(31) === suffix;
  if (sameKind && (await getPfpImage(old)) === data) return { ok: true, pfp: old }; // same picture again
  let refused;
  try {
    refused = suffix ? await checkSheet(bytes, frames) : await checkPicture(data, bytes[0] === 0xff ? "image/jpeg" : "image/png");
  } catch (e) {
    console.log("picture check failed:", e.message);
    refused = "couldnt check the picture, try again later";
  }
  if (refused) return { ok: false, error: refused };
  const id = "custom-" + crypto.randomBytes(12).toString("hex") + suffix;
  if (!(await checkToken(body.name, body.token)) || (await isBanned(name))) return { ok: false, error: "log in again" };
  await savePfpImage(id, data);
  st.pfp = id;
  await saveStats(name, st);
  rememberPfp(name, st);
  await deletePfpImage(old);
  return { ok: true, pfp: id };
}
const NAME_COOLDOWN = 30 * 24 * 60 * 60 * 1000; // change ur name once a month

// moves an account to a new name (rank, friends, badge). returns an error text or null
async function renameAccount(oldKey, newName) {
  const newKey = newName.toLowerCase();
  if (!validName(newName)) return "bad name (3-16, no spaces)";
  if (hasBlockedWord(newName)) return "that name isnt allowed";
  if (newKey !== oldKey && (allAccounts.has(newKey) || (await getAccount(newKey)))) return newName + " is taken";
  const acct = await getAccount(oldKey);
  if (!acct) return "no account called " + oldKey;
  acct.name = newName;
  if (newKey === oldKey) {
    // just changing CAPS
    if (DB_URL && DB_TOKEN) await db(["SET", "acct:" + oldKey, JSON.stringify(acct)]);
    else memoryAccounts.set(oldKey, acct);
    allAccounts.set(oldKey, newName);
    return null;
  }
  if (!(await createAccount(newKey, acct))) return "couldnt rename, try again";
  const st = await getStats(oldKey);
  await saveStats(newKey, st);
  const friends = await getFriends(oldKey);
  for (const f of friends) {
    await setFriend(newKey, f, true);
    await setFriend(f, oldKey, false);
    await setFriend(f, newKey, true);
  }
  await saveChars(newKey, await getChars(oldKey));
  await saveLoads(newKey, await getLoads(oldKey));
  await saveEmotes(newKey, await getEmotes(oldKey));
  const tok = await getTokens(oldKey);
  if (tok !== 0) {
    if (DB_URL && DB_TOKEN) await db(["SET", "tokens:" + newKey, String(tok)]).catch(() => {});
    else memoryTokens.set(newKey, tok);
  }
  const badge = badgeCache[oldKey];
  if (badge) {
    await setKV("badges", newKey, badge);
    badgeCache[newKey] = badge;
  }
  // the newer stuff: arrows, frames, FridayMoney + its shop, title
  await saveNotes(newKey, await getNotes(oldKey));
  await savePets(newKey, await getPets(oldKey));
  const fr = await getFrames(oldKey);
  await saveFrames(newKey, fr);
  const fm = await getFM(oldKey);
  if (fm !== 0) await addFM(newKey, fm);
  await saveFMShop(newKey, await getFMShop(oldKey));
  if (titleCache[oldKey]) {
    await setKV("titles", newKey, titleCache[oldKey]);
    titleCache[newKey] = titleCache[oldKey];
  }
  await deleteAccount(oldKey);
  allAccounts.set(newKey, newName);
  return null;
}

// global chat (everyone online)
const CHAT_LANGS = ["en", "es", "ru"];
const globalChats = { en: [], es: [], ru: [] };
const globalLoaded = {};
const chatLang = (lang) => (CHAT_LANGS.includes(lang) ? lang : "en"); // older mods dont say = english
const chatKey = (lang) => (lang === "en" ? "gchat" : "gchat_" + lang);
async function loadGlobalChat(lang) {
  if (globalLoaded[lang]) return;
  globalLoaded[lang] = true;
  if (!DB_URL || !DB_TOKEN) return;
  try {
    const list = (await db(["LRANGE", chatKey(lang), "0", "-1"])) || [];
    for (const x of list) {
      try {
        globalChats[lang].push(JSON.parse(x));
      } catch {}
    }
  } catch {}
}
async function addGlobalChat(m, lang) {
  const list = globalChats[lang];
  list.push(m);
  while (list.length > 60) list.shift();
  if (DB_URL && DB_TOKEN) {
    await db(["RPUSH", chatKey(lang), JSON.stringify(m)]).catch(() => {});
    await db(["LTRIM", chatKey(lang), "-60", "-1"]).catch(() => {});
  }
}

function tellOwners(text) {
  for (const s of sessions.values()) if (isOwnerName(s.name)) send(s, { t: "admin_done", msg: text });
}

// ---------- anti cheat punishments: 1 hour, 1 day, 3 days, 7 days timeout, 5th time = banned
const CHEAT_TIMEOUTS = [60, 24 * 60, 3 * 24 * 60, 7 * 24 * 60]; // minutes: 1 hour, 1 day, 3 days, 7 days, then the 5th time = banned
async function autoPunish(name, why) {
  const key = String(name || "").toLowerCase();
  if (!key || isOwnerName(key)) return;
  const st = (await getKV("strikes", key)) || { n: 0 };
  st.n = (st.n || 0) + 1;
  st.last = Date.now();
  st.why = why;
  await setKV("strikes", key, st);
  const s = findSessionByName(key);
  if (st.n > CHEAT_TIMEOUTS.length) {
    const reason = "banned by the anti cheat for cheating (" + why + ")";
    await setBanned(key, true);
    await setKV("baninfo", key, { until: 0, reason, by: "ANTI CHEAT", at: Date.now() });
    if (s) kickSession(s, "u got banned forever: " + reason);
    tellOwners("ANTI CHEAT banned " + displayName(key) + " (strike " + st.n + ": " + why + ")");
    console.log("anti cheat banned " + key);
    return;
  }
  const mins = CHEAT_TIMEOUTS[st.n - 1];
  const until = Date.now() + mins * 60000;
  const reason = "anti cheat: cheating (" + why + "). strike " + st.n + "/" + (CHEAT_TIMEOUTS.length + 1) + ", next one = " + (st.n + 1 > CHEAT_TIMEOUTS.length ? "BAN" : "longer timeout");
  await setKV("timeouts", key, { until, reason, by: "ANTI CHEAT" });
  if (s) {
    const wasInRoom = !!s.room;
    leaveQueue(s);
    leaveRoom(s);
    closeHostedRoom(s);
    send(s, { t: "timed_out", msg: "ur timed out for " + timeLeft(until) + " (" + reason + ")", wasInRoom });
  }
  tellOwners("ANTI CHEAT timed out " + displayName(key) + " for " + timeLeft(until) + " (strike " + st.n + ": " + why + ")");
}

// cheat check: too many 100% songs in a row = the owner gets told
async function checkCheat(c, acc) {
  const st = await getStats(c.name);
  const list = Array.isArray(st.accs) ? st.accs : [];
  list.push(Math.round((Number(acc) || 0) * 100) / 100);
  while (list.length > 10) list.shift();
  st.accs = list;
  await saveStats(c.name, st);
  const perfect = list.filter((a) => a >= 100).length;
  if (perfect >= 4 && perfect >= list.length * 0.6) {
    const key = c.name.toLowerCase();
    const last = cheatAlerted.get(key) || 0;
    if (Date.now() - last < 6 * 60 * 60 * 1000) return; // once every 6 hours per player
    cheatAlerted.set(key, Date.now());
    await addReport({ from: "CHEAT ALERT", name: c.name, reason: "got 100% in " + perfect + " of their last " + list.length + " songs", at: Date.now() });
    tellOwners("CHEAT ALERT: " + c.name + " got 100% in " + perfect + " of " + list.length + " songs");
    console.log("cheat alert: " + c.name);
    await autoPunish(c.name, "100% in " + perfect + " of " + list.length + " songs");
  }
}
const cheatAlerted = new Map();

// winner gets points, loser loses them (elo, 32 max per match)
async function applyRanked(winName, loseName) {
  const sw = await getStats(winName);
  const sl = await getStats(loseName);
  const expected = 1 / (1 + Math.pow(10, (sl.rating - sw.rating) / 400));
  const delta = Math.max(1, Math.round(32 * (1 - expected)));
  sw.rating += delta;
  sl.rating = Math.max(0, sl.rating - delta);
  sw.w++;
  sw.games++;
  sw.streak = sw.streak > 0 ? sw.streak + 1 : 1;
  sw.best = Math.max(sw.best, sw.streak);
  sl.l++;
  sl.games++;
  sl.streak = 0;
  await saveStats(winName, sw);
  await saveStats(loseName, sl);
  // FridayMoney: +1 for the win, -2 for the loss (can go under 0)
  await addFM(winName, FM_WIN);
  await addFM(loseName, -FM_LOSS);
  console.log(`ranked: ${winName} beat ${loseName} (+/-${delta})`);
  return {
    win: { change: delta, rating: Math.round(sw.rating), rank: rankName(sw.rating), fm: FM_WIN },
    lose: { change: -delta, rating: Math.round(sl.rating), rank: rankName(sl.rating), fm: -FM_LOSS },
  };
}

async function leaderboard(me) {
  let keys = [];
  try {
    if (!DB_URL || !DB_TOKEN) {
      keys = [...memoryStats.entries()].filter(([, st]) => st.games > 0).sort((a, b) => b[1].rating - a[1].rating).slice(0, 10).map(([k]) => k);
    } else {
      const r = await db(["ZREVRANGE", "lb", "0", "9"]);
      keys = r || [];
    }
  } catch (e) {
    console.log("leaderboard failed:", e.message);
  }
  const top = [];
  for (const k of keys) top.push(publicStats(k, await getStats(k)));
  let mine = null;
  const meKey = String(me || "").toLowerCase();
  if (meKey && allAccounts.has(meKey)) {
    mine = publicStats(meKey, await getStats(meKey));
    try {
      if (DB_URL && DB_TOKEN) {
        const place = await db(["ZREVRANK", "lb", meKey]);
        mine.place = place === null || place === undefined ? null : Number(place) + 1;
      }
    } catch {}
  }
  return { top, me: mine };
}

async function getFriends(name) {
  const key = String(name).toLowerCase();
  if (!DB_URL || !DB_TOKEN) return [...(memoryFriends.get(key) || [])];
  try {
    return (await db(["SMEMBERS", "friends:" + key])) || [];
  } catch {
    return [];
  }
}

async function setFriend(name, other, add) {
  const key = String(name).toLowerCase();
  const o = String(other).toLowerCase();
  if (!DB_URL || !DB_TOKEN) {
    if (!memoryFriends.has(key)) memoryFriends.set(key, new Set());
    if (add) memoryFriends.get(key).add(o);
    else memoryFriends.get(key).delete(o);
    return;
  }
  await db([add ? "SADD" : "SREM", "friends:" + key, o]);
}

function statusOf(s) {
  if (!s) return "offline";
  if (s.room) return "in a match";
  if (s.spectating) return "spectating";
  if (queue.includes(s.sid)) return "searching";
  if (s.hostCode) return "private room";
  return "online";
}

// ---------- friend requests: "freq:<name>" = who asked to be their friend
const memoryRequests = new Map();

async function getRequests(name) {
  const key = String(name).toLowerCase();
  if (!DB_URL || !DB_TOKEN) return [...(memoryRequests.get(key) || [])];
  try {
    return (await db(["SMEMBERS", "freq:" + key])) || [];
  } catch {
    return [];
  }
}

async function setRequest(to, from, add) {
  const t = String(to).toLowerCase();
  const f = String(from).toLowerCase();
  if (!DB_URL || !DB_TOKEN) {
    if (!memoryRequests.has(t)) memoryRequests.set(t, new Set());
    if (add) memoryRequests.get(t).add(f);
    else memoryRequests.get(t).delete(f);
    return;
  }
  await db([add ? "SADD" : "SREM", "freq:" + t, f]);
}

async function sendRequests(c) {
  const list = [];
  for (const k of await getRequests(c.name)) list.push({ name: displayName(k), status: statusOf(findSessionByName(k)), owner: isOwnerName(k), pfp: await pfpFor(k) });
  list.sort((a, b) => a.name.toLowerCase().localeCompare(b.name.toLowerCase()));
  send(c, { t: "friend_requests", list });
}

async function makeFriends(a, b) {
  await setFriend(a, b, true);
  await setFriend(b, a, true);
  await setRequest(a, b, false);
  await setRequest(b, a, false);
}

async function sendFriends(c) {
  const list = [];
  const unread = await getUnread(c.name);
  for (const k of await getFriends(c.name)) {
    const s = findSessionByName(k);
    list.push({ name: displayName(k), status: statusOf(s), owner: isOwnerName(k), badge: badgeOf(k), unread: unread[k] || 0, pfp: await pfpFor(k) });
  }
  // online first, then by name
  list.sort((a, b) => (a.status === "offline") - (b.status === "offline") || a.name.toLowerCase().localeCompare(b.name.toLowerCase()));
  send(c, { t: "friends", list, requests: (await getRequests(c.name)).length });
}

// ---------- friend chat (last 50 messages per pair, unread counts)
const memoryChats = new Map(); // pairKey -> [msgs]
const memoryUnread = new Map(); // lower name -> Map(from -> count)

function pairKey(a, b) {
  const x = String(a).toLowerCase();
  const y = String(b).toLowerCase();
  return x < y ? x + "|" + y : y + "|" + x;
}

async function chatHistory(a, b) {
  const key = pairKey(a, b);
  if (!DB_URL || !DB_TOKEN) return memoryChats.get(key) || [];
  try {
    const list = (await db(["LRANGE", "chat:" + key, "-50", "-1"])) || [];
    return list.map((x) => {
      try {
        return JSON.parse(x);
      } catch {
        return null;
      }
    }).filter((x) => x);
  } catch {
    return [];
  }
}

async function chatStore(a, b, msg) {
  const key = pairKey(a, b);
  if (!DB_URL || !DB_TOKEN) {
    const list = memoryChats.get(key) || [];
    list.push(msg);
    while (list.length > 50) list.shift();
    memoryChats.set(key, list);
    return;
  }
  await db(["RPUSH", "chat:" + key, JSON.stringify(msg)]);
  await db(["LTRIM", "chat:" + key, "-50", "-1"]);
}

async function addUnread(to, from, n) {
  const t = String(to).toLowerCase();
  const f = String(from).toLowerCase();
  if (!DB_URL || !DB_TOKEN) {
    if (!memoryUnread.has(t)) memoryUnread.set(t, new Map());
    const m = memoryUnread.get(t);
    if (n === 0) m.delete(f);
    else m.set(f, (m.get(f) || 0) + n);
    return;
  }
  try {
    if (n === 0) await db(["HDEL", "unread:" + t, f]);
    else await db(["HINCRBY", "unread:" + t, f, String(n)]);
  } catch {}
}

async function getUnread(name) {
  const t = String(name).toLowerCase();
  const out = {};
  if (!DB_URL || !DB_TOKEN) {
    for (const [k, v] of memoryUnread.get(t) || []) out[k] = v;
    return out;
  }
  try {
    const r = (await db(["HGETALL", "unread:" + t])) || [];
    for (let i = 0; i + 1 < r.length; i += 2) out[r[i]] = Number(r[i + 1]) || 0;
  } catch {}
  return out;
}

const STICKER_RE = /^[A-Za-z0-9_\/.-]{1,140}$/;

// announcements from the owner (shown to everyone for a while)
let lastAnnounce = null; // {msg, id, at}

function hashPassword(password, salt) {
  return crypto.scryptSync(password, salt, 32).toString("hex");
}
function sha(text) {
  return crypto.createHash("sha256").update(text).digest("hex");
}
function sameHex(a, b) {
  const x = Buffer.from(String(a), "hex");
  const y = Buffer.from(String(b), "hex");
  return x.length === y.length && x.length > 0 && crypto.timingSafeEqual(x, y);
}

function validName(n) {
  return typeof n === "string" && n.length >= 3 && n.length <= 16 && /^[\x21-\x7E]+$/.test(n);
}
function validPassword(p) {
  return typeof p === "string" && p.length >= 6 && p.length <= 64 && /^[\x21-\x7E]+$/.test(p);
}

// slow down password guessing: per ip and per account
const attempts = new Map(); // key -> {count, until}
function tooMany(key, max, windowMs) {
  const now = Date.now();
  let a = attempts.get(key);
  if (!a || a.until < now) a = { count: 0, until: now + windowMs };
  a.count++;
  attempts.set(key, a);
  return a.count > max;
}
setInterval(() => {
  const now = Date.now();
  for (const [k, a] of attempts) if (a.until < now) attempts.delete(k);
}, 60000);

async function onAuth(body, ip) {
  if (shuttingDown) return { ok: false, error: "Server Is Down. Be Back Soon!" };
  if (body.protocol !== PROTOCOL) return { ok: false, error: "ur mod is outdated! get the new version from GameBanana" };
  const name = body.name;
  const password = body.password;
  if (!validName(name)) return { ok: false, error: "name must be 3-16 characters, no spaces" };
  if (hasBlockedWord(name) && !(await getAccount(name.toLowerCase()))) return { ok: false, error: "that name isnt allowed, pick another one" };
  if (!validPassword(password)) return { ok: false, error: "password must be 6-64 characters, no spaces" };
  if (tooMany("ip:" + ip, 20, 60000)) return { ok: false, error: "too many tries, wait a minute" };

  const key = name.toLowerCase();
  let acct = await getAccount(key);
  if (!acct) {
    // new name = make the account
    const salt = crypto.randomBytes(16).toString("hex");
    const token = crypto.randomBytes(32).toString("hex");
    acct = { name, salt, hash: hashPassword(password, salt), tokenHash: sha(token), created: Date.now() };
    if (!(await createAccount(key, acct))) return { ok: false, error: "that name just got taken, try again" };
    allAccounts.set(key, name);
    todayStats().newAccounts++;
    console.log(`new account: ${name}`);
    return { ok: true, created: true, name, token };
  }

  if (tooMany("acct:" + key, 8, 5 * 60000)) return { ok: false, error: "too many wrong passwords, wait 5 minutes" };
  if (await isBanned(key)) return { ok: false, error: await banMessage(key) };
  if (!sameHex(hashPassword(password, acct.salt), acct.hash)) return { ok: false, error: "wrong password (or that name is taken)" };
  attempts.delete("acct:" + key);
  // the same token works on all ur devices, so pc and phone can both stay logged in
  const token = crypto.randomBytes(32).toString("hex");
  if (!acct.tokens) acct.tokens = [acct.tokenHash];
  acct.tokens = [sha(token), ...acct.tokens].slice(0, 5); // remember the last 5 devices
  acct.tokenHash = acct.tokens[0];
  if (DB_URL && DB_TOKEN) await db(["SET", "acct:" + key, JSON.stringify(acct)]);
  else memoryAccounts.set(key, acct);
  return { ok: true, created: false, name: acct.name, token };
}

async function checkToken(name, token) {
  if (!validName(name) || typeof token !== "string" || token.length < 10) return null;
  const acct = await getAccount(name.toLowerCase());
  if (!acct) return null;
  const list = acct.tokens || [acct.tokenHash];
  const h = sha(token);
  return list.some((t) => sameHex(t, h)) ? acct.name : null;
}

// ------------------------------------------------------------ mod packer
// The game can only unzip plain .zip files. The server downloads the mod from GameBanana
// (zip, rar or 7z), unpacks it with 7-Zip, finds the V-Slice mod folder and repacks just that as a clean zip.
const SEVEN_ZIP = process.env.SEVEN_ZIP || path.join(__dirname, "7zz");
const MOD_DIR = path.join(os.tmpdir(), "fnf-mods");
const MAX_MOD_BYTES = 1.5 * 1024 * 1024 * 1024;
const modJobs = new Map(); // id -> {state, pct, msg, file, size, touched}

function allowedModUrl(u) {
  if (process.env.ALLOW_ANY_MOD_URL === "1") return true; // local testing only
  try {
    const url = new URL(u);
    return url.protocol === "https:" && (url.hostname === "gamebanana.com" || url.hostname.endsWith(".gamebanana.com"));
  } catch {
    return false;
  }
}

function run7z(args, cwd) {
  return new Promise((resolve, reject) => {
    try {
      fs.chmodSync(SEVEN_ZIP, 0o755);
    } catch {}
    const p = spawn(SEVEN_ZIP, args, { cwd, stdio: ["ignore", "ignore", "pipe"] });
    let err = "";
    p.stderr.on("data", (d) => (err += d).slice(-2000));
    p.on("error", (e) => reject(new Error("7-Zip missing on the server (" + e.message + ")")));
    p.on("close", (code) => (code === 0 || code === 1 ? resolve() : reject(new Error("unpacking failed: " + err.slice(-200)))));
  });
}

function findModRoot(dir, depth = 0) {
  // shallowest folder that has _polymod_meta.json
  if (fs.existsSync(path.join(dir, "_polymod_meta.json"))) return dir;
  if (depth > 5) return null;
  let found = null;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (!entry.isDirectory() || entry.name === "__MACOSX") continue;
    const r = findModRoot(path.join(dir, entry.name), depth + 1);
    if (r && (!found || r.length < found.length)) found = r;
  }
  return found;
}

function cleanupOldMods() {
  // keep only the newest few finished mods on disk
  const done = [...modJobs.entries()].filter(([, j]) => j.state === "ready").sort((a, b) => b[1].touched - a[1].touched);
  for (const [id, j] of done.slice(3)) {
    try {
      fs.rmSync(path.dirname(j.file), { recursive: true, force: true });
    } catch {}
    modJobs.delete(id);
  }
}

async function prepareMod(id, url) {
  const job = modJobs.get(id);
  const work = path.join(MOD_DIR, id);
  fs.rmSync(work, { recursive: true, force: true });
  fs.mkdirSync(work, { recursive: true });
  try {
    // 1) download from GameBanana
    job.state = "downloading";
    const res = await fetch(url, { redirect: "follow", headers: { "User-Agent": "FNF-Online-Server" } });
    if (!res.ok) throw new Error("GameBanana said " + res.status);
    const total = Number(res.headers.get("content-length") || 0);
    if (total > MAX_MOD_BYTES) throw new Error("mod is too big for the server (" + Math.round(total / 1048576) + " MB)");
    const nameFromUrl = decodeURIComponent(new URL(res.url).pathname.split("/").pop() || "mod.bin");
    const ext = (path.extname(nameFromUrl) || ".bin").toLowerCase();
    const src = path.join(work, "source" + ext);
    let got = 0;
    const counter = new (require("stream").Transform)({
      transform(chunk, _enc, cb) {
        got += chunk.length;
        if (got > MAX_MOD_BYTES) return cb(new Error("mod is too big for the server"));
        if (total) job.pct = Math.floor((got / total) * 100);
        cb(null, chunk);
      },
    });
    await pipeline(Readable.fromWeb(res.body), counter, fs.createWriteStream(src));

    // 2) unpack (zip, rar, 7z, anything 7-Zip knows)
    job.state = "unpacking";
    job.pct = 0;
    const out = path.join(work, "x");
    fs.mkdirSync(out);
    await run7z(["x", src, "-o" + out, "-y", "-bso0", "-bsp0"], work);
    fs.rmSync(src, { force: true });

    // 3) find the actual mod folder
    const root = findModRoot(out);
    if (!root) throw new Error("thats not a V-Slice mod (no _polymod_meta.json inside)");

    // 4) repack as a plain zip the game can read, inside one folder named after the mod
    //    (phones install it with a Shortcut that just unzips into the mods folder)
    job.state = "packing";
    const zip = path.join(work, "mod.zip");
    const folder = String(job.name || "mod").replace(/[^A-Za-z0-9 ._-]/g, "_").slice(0, 60) || "mod";
    const packDir = path.join(work, "pack");
    fs.mkdirSync(packDir, { recursive: true });
    fs.renameSync(root, path.join(packDir, folder));
    await run7z(["a", "-tzip", "-mx=1", "-bso0", "-bsp0", zip, folder], packDir);
    fs.rmSync(packDir, { recursive: true, force: true });
    fs.rmSync(out, { recursive: true, force: true });

    job.file = zip;
    job.size = fs.statSync(zip).size;
    job.state = "ready";
    job.pct = 100;
    job.touched = Date.now();
    console.log(`mod ready: ${url} (${Math.round(job.size / 1048576)} MB)`);
    cleanupOldMods();
  } catch (e) {
    job.state = "error";
    job.msg = e.message;
    console.log(`mod failed: ${url}: ${e.message}`);
    fs.rmSync(work, { recursive: true, force: true });
  }
}

// ---------- player to player mod transfer
// the picker's game zips their mod folder and uploads it in small base64 chunks,
// the other player downloads the finished zip from /modfile
const MAX_UPLOAD_BYTES = 700 * 1024 * 1024;

function safeJobId(id) {
  return /^[A-Za-z0-9_.-]{3,120}$/.test(String(id || ""));
}

// newer mods send file by file (zipping a whole mod inside the game crashed it): start, batch / part, finish
function safeModPath(rel) {
  rel = String(rel || "");
  if (!rel || rel.length > 300 || rel.includes("\\") || rel.includes(":") || rel.startsWith("/")) return null;
  const parts = rel.split("/");
  if (parts.some((x) => !x || x === "." || x === "..")) return null;
  return parts.join("/");
}

function onModUp(body) {
  const id = "up-" + String(body.id || "");
  if (!safeJobId(id)) return { ok: false, error: "bad id" };
  const dir = path.join(MOD_DIR, id);
  const filesDir = path.join(dir, "files");
  let job = modJobs.get(id);
  if (body.op === "start") {
    fs.rmSync(dir, { recursive: true, force: true });
    fs.mkdirSync(filesDir, { recursive: true });
    job = { state: "uploading", pct: 0, msg: "", file: path.join(dir, "mod.zip"), size: 0, got: 0, touched: Date.now() };
    modJobs.set(id, job);
    return { ok: true };
  }
  if (!job || job.state !== "uploading") return { ok: false, error: "upload not started" };
  job.touched = Date.now();
  const write = (rel, b64, append) => {
    const safe = safeModPath(rel);
    if (!safe) throw new Error("bad file name");
    const dest = path.join(filesDir, safe);
    if (!dest.startsWith(filesDir + path.sep)) throw new Error("bad file name");
    const data = Buffer.from(String(b64 || ""), "base64");
    job.got += data.length;
    if (job.got > MAX_UPLOAD_BYTES) throw new Error("mod is too big to send (over 700 MB)");
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    if (append) fs.appendFileSync(dest, data);
    else fs.writeFileSync(dest, data);
  };
  try {
    if (body.op === "batch") {
      const files = Array.isArray(body.files) ? body.files.slice(0, 500) : [];
      for (const f of files) write(f && f.path, f && f.data, false);
      return { ok: true };
    }
    if (body.op === "part") {
      const i = Number(body.i);
      if (!Number.isInteger(i) || i < 0) return { ok: false, error: "bad chunk" };
      write(body.path, body.data, i > 0);
      return { ok: true };
    }
  } catch (e) {
    job.state = "error";
    job.msg = e.message;
    fs.rmSync(dir, { recursive: true, force: true });
    return { ok: false, error: e.message };
  }
  if (body.op === "finish") {
    job.state = "packing";
    const top = fs.readdirSync(filesDir);
    run7z(["a", "-tzip", "-mx=1", "-bso0", "-bsp0", job.file, ...top], filesDir)
      .then(() => {
        fs.rmSync(filesDir, { recursive: true, force: true });
        job.size = fs.statSync(job.file).size;
        job.state = "ready";
        job.pct = 100;
        job.touched = Date.now();
        console.log(`mod uploaded: ${id} (${Math.round(job.size / 1048576)} MB)`);
        cleanupOldMods();
      })
      .catch((e) => {
        job.state = "error";
        job.msg = e.message;
        fs.rmSync(dir, { recursive: true, force: true });
      });
    return { ok: true };
  }
  return { ok: false, error: "bad request" };
}

function onModChunk(body) {
  const id = "up-" + String(body.id || "");
  if (!safeJobId(id)) return { ok: false, error: "bad id" };
  const i = Number(body.i);
  const n = Number(body.n);
  if (!Number.isInteger(i) || !Number.isInteger(n) || i < 0 || n < 1 || i >= n || n > 1000) return { ok: false, error: "bad chunk" };
  const data = Buffer.from(String(body.data || ""), "base64");
  const dir = path.join(MOD_DIR, id);
  const file = path.join(dir, "mod.zip");
  let job = modJobs.get(id);
  if (i === 0) {
    // (re)start the upload
    fs.rmSync(dir, { recursive: true, force: true });
    fs.mkdirSync(dir, { recursive: true });
    job = { state: "uploading", pct: 0, msg: "", file, size: 0, next: 0, touched: Date.now() };
    modJobs.set(id, job);
  }
  if (!job || job.state !== "uploading") return { ok: false, error: "upload not started" };
  if (i !== job.next) return { ok: false, error: "chunk out of order", expected: job.next };
  if (job.size + data.length > MAX_UPLOAD_BYTES) {
    job.state = "error";
    job.msg = "mod is too big to send (over 700 MB)";
    fs.rmSync(dir, { recursive: true, force: true });
    return { ok: false, error: job.msg };
  }
  fs.appendFileSync(file, data);
  job.size += data.length;
  job.next = i + 1;
  job.pct = Math.floor(((i + 1) / n) * 100);
  job.touched = Date.now();
  if (job.next === n) {
    job.state = "ready";
    console.log(`mod uploaded: ${id} (${Math.round(job.size / 1048576)} MB)`);
    cleanupOldMods();
  }
  return { ok: true, next: job.next, state: job.state };
}

function startModJob(url, name) {
  const id = crypto.createHash("sha1").update(url + "|" + (name || "")).digest("hex").slice(0, 16);
  const existing = modJobs.get(id);
  if (existing && existing.state !== "error") {
    existing.touched = Date.now();
    return id;
  }
  modJobs.set(id, { state: "queued", pct: 0, msg: "", file: null, size: 0, touched: Date.now(), name: name || "mod" });
  prepareMod(id, url);
  return id;
}

function newId() {
  return Math.random().toString(36).slice(2) + Date.now().toString(36);
}

function send(c, msg) {
  if (c) c.inbox.push(msg);
}

function opponentOf(c) {
  const room = rooms.get(c.room);
  if (!room || room.party) return null;
  return sessions.get(room.a === c.sid ? room.b : room.a) || null;
}

function leaveQueue(c) {
  queue = queue.filter((id) => id !== c.sid);
  partyQueue = partyQueue.filter((id) => id !== c.sid);
  leaveLobby(c);
}

// ---------- private room lobbies: up to 3 people join the host, the host presses START
// 1 joined = normal 1v1, 2 joined = 3 player party, 3 joined = 4 player party
function lobbyMembers(code) {
  const entry = privateRooms.get(code);
  if (!entry) return [];
  entry.members = (entry.members || []).filter((sid) => {
    const m = sessions.get(sid);
    return m && m.inLobby === code && !m.room;
  });
  return entry.members.map((sid) => sessions.get(sid));
}

// what the lobby list / lobby screen shows about a player (sent by newer mods with create / join / list)
const LOBBY_DEVICES = ["pc", "iphone", "android"];
function setLobbyInfo(c, msg) {
  if (typeof msg.device === "string") {
    const d = msg.device.toLowerCase();
    c.device = LOBBY_DEVICES.includes(d) ? d : c.device || "";
  }
  if (typeof msg.lang === "string") c.lobbyLang = chatLang(msg.lang);
  if (Array.isArray(msg.mods)) c.mods = msg.mods.slice(0, 300).map((m) => String(m).toLowerCase().slice(0, 60)).filter((m) => m);
}

function lobbyPlayerInfo(s, name, isHost) {
  return {
    name: s ? s.name : name,
    pfp: pfpCache[String(name).toLowerCase()] || "default1",
    device: (s && s.device) || "",
    lang: (s && s.lobbyLang) || "en",
    host: isHost,
  };
}

function sendLobby(code, extra) {
  const entry = privateRooms.get(code);
  if (!entry) return;
  const host = findSessionByName(entry.name);
  const members = lobbyMembers(code);
  const players = [entry.name, ...members.map((m) => m.name)];
  const pfps = players.map((n) => pfpCache[n.toLowerCase()] || "default1");
  const everyone = [host && host.hostCode === code ? host : null, ...members];
  const info = [lobbyPlayerInfo(everyone[0], entry.name, true), ...members.map((m) => lobbyPlayerInfo(m, m.name, false))];
  const settings = { mode: entry.mode || "bo3", winBy: entry.winBy || "acc", public: !!entry.public };
  const base = { t: "lobby", code, host: entry.name, players, pfps, info, settings, ...(extra || {}) };
  // per person: how many OTHER people in the lobby have each of their mods
  const modCounts = (me) => {
    const out = [];
    for (const k of me.mods || []) {
      let n = 0;
      for (const o of everyone) if (o && o !== me && (o.mods || []).includes(k)) n++;
      out.push({ k, n });
    }
    return out;
  };
  if (host && host.hostCode === code) send(host, { ...base, you: "host", modCounts: modCounts(host) });
  for (const m of members) send(m, { ...base, you: "member", modCounts: modCounts(m) });
}

function leaveLobby(c) {
  if (!c.inLobby) return;
  const code = c.inLobby;
  c.inLobby = null;
  const entry = privateRooms.get(code);
  if (!entry) return;
  entry.members = (entry.members || []).filter((sid) => sid !== c.sid);
  sendLobby(code);
}

// ---------- 3-4 player parties
// 4 people in the party queue = match. 3 people who waited 25s = match too
let partyQueue = [];
const PARTY_WAIT_3 = 25000;

function tryParty() {
  partyQueue = partyQueue.filter((id) => sessions.has(id) && !sessions.get(id).room);
  let made = true;
  while (made) {
    made = false;
    if (partyQueue.length >= 4) {
      makeParty(partyQueue.splice(0, 4).map((id) => sessions.get(id)));
      made = true;
    } else if (partyQueue.length === 3) {
      const oldest = Math.min(...partyQueue.map((id) => sessions.get(id).partyAt || Date.now()));
      if (Date.now() - oldest >= PARTY_WAIT_3) {
        makeParty(partyQueue.splice(0, 3).map((id) => sessions.get(id)));
        made = true;
      }
    }
  }
  for (const id of partyQueue) send(sessions.get(id), { t: "queued", count: partyQueue.length, party: true });
}
setInterval(tryParty, 2000);

function partyActive(room) {
  return room.slots.filter((sid) => !room.gone.has(sid) && sessions.has(sid));
}

function makeParty(players, opts = {}) {
  const roomId = "p" + newId();
  const song = SONGS[Math.floor(Math.random() * SONGS.length)];
  const slots = players.map((p) => p.sid);
  const room = {
    id: roomId,
    party: true,
    slots,
    names: players.map((p) => p.name),
    gone: new Set(),
    a: slots[0],
    b: slots[1],
    song,
    ranked: false,
    private: !!opts.private,
    bestOf: 1,
    winBy: opts.winBy === "score" ? "score" : "acc",
    wins: {},
    round: 1,
    reports: {},
    over: false,
    inSong: false,
    timer: null,
    scores: {},
    spectators: new Set(),
  };
  for (const sid of slots) room.wins[sid] = 0;
  rooms.set(roomId, room);
  for (const p of players) {
    p.room = roomId;
    p.spectating = null;
  }
  console.log(`party: ${room.names.join(", ")}`);
  todayStats().matches++;
  Promise.all(players.map((p) => getStats(p.name)))
    .catch(() => players.map(() => newStats()))
    .then((sts) => {
      const profiles = players.map((p, i) => publicStats(p.name, sts[i]));
      players.forEach((p, i) => {
        send(p, {
          t: "match",
          party: true,
          room: roomId,
          song,
          slot: i,
          side: i === 0 ? "bf" : "dad",
          opponent: i === 0 ? "the others" : room.names[0],
          players: room.names,
          profiles,
          me: profiles[i],
          opp: null,
          private: !!opts.private,
          ranked: false,
          bestOf: 1,
          common: [],
          modsOnly: false,
          rules: opts.rules || {},
        });
      });
    });
}

function partyLeave(c, room) {
  room.gone.add(c.sid);
  c.room = null;
  const slot = room.slots.indexOf(c.sid);
  const left = partyActive(room);
  if (left.length <= 1) {
    rooms.delete(room.id);
    if (room.timer) clearTimeout(room.timer);
    for (const sid of left) {
      const p = sessions.get(sid);
      p.room = null;
      send(p, { t: "opponent_left" });
    }
    for (const sid of room.spectators) {
      const sp = sessions.get(sid);
      if (sp) {
        sp.spectating = null;
        send(sp, { t: "spec_end", msg: "the party ended" });
      }
    }
    return;
  }
  for (const sid of left) send(sessions.get(sid), { t: "party_left", slot, name: c.name });
  // everyone else already finished the song: decide it now
  if (left.every((sid) => room.reports[sid])) decidePartyRound(room);
}

async function decidePartyRound(room) {
  if (room.timer) clearTimeout(room.timer);
  room.timer = null;
  if (!rooms.has(room.id)) return;
  room.inSong = false;
  room.songStart = 0;
  room.readyBy = new Set();
  let best = null;
  let winner = null;
  let tie = false;
  // 4 players = 2v2: slots 0 + 2 (left side) vs 1 + 3 (right side). team score = both added, accuracy = average
  const teams = room.slots.length === 4;
  let winTeam = null;
  if (teams) {
    const teamRep = (t) => {
      const rs = room.slots.filter((_, i) => i % 2 === t).map((sid) => room.reports[sid]).filter(Boolean);
      if (!rs.length) return null;
      const accs = rs.map((r) => r.acc).filter((a) => a != null);
      return {
        score: rs.reduce((a, r) => a + r.score, 0),
        misses: rs.reduce((a, r) => a + r.misses, 0),
        acc: accs.length ? accs.reduce((a, b) => a + b, 0) / accs.length : null,
      };
    };
    const cmp = compareReports(teamRep(0), teamRep(1), room.winBy);
    winTeam = cmp > 0 ? 0 : cmp < 0 ? 1 : null;
    if (winTeam !== null) {
      room.slots.forEach((sid, i) => {
        if (i % 2 === winTeam) room.wins[sid]++;
      });
      winner = room.slots[winTeam];
    }
  } else {
    for (const sid of room.slots) {
      const r = room.reports[sid];
      if (!r) continue;
      const cmp = best ? compareReports(r, best, room.winBy) : 1;
      if (cmp > 0) {
        best = r;
        winner = sid;
        tie = false;
      } else if (cmp === 0) tie = true;
    }
    if (tie) winner = null;
    if (winner) room.wins[winner]++;
  }
  const teamOf = (sid) => room.slots.indexOf(sid) % 2;
  const sameSide = (a, b) => (teams ? a !== null && b !== null && teamOf(a) === teamOf(b) : a === b);
  const roundNo = room.round++;
  const need = room.bestOf === 1 ? 1 : 2;
  let over = room.slots.some((sid) => room.wins[sid] >= need) || roundNo >= (room.bestOf === 1 ? 1 : 5);
  let seriesWinner = null;
  if (over) {
    room.over = true;
    let bw = -1;
    let btie = false;
    for (const sid of room.slots) {
      if (room.wins[sid] > bw) {
        bw = room.wins[sid];
        seriesWinner = sid;
        btie = false;
      } else if (room.wins[sid] === bw) btie = true;
    }
    if (btie) seriesWinner = null;
    if (teams) {
      const w0 = room.wins[room.slots[0]], w1 = room.wins[room.slots[1]];
      seriesWinner = w0 > w1 ? room.slots[0] : w1 > w0 ? room.slots[1] : null;
    }
    if (seriesWinner && partyActive(room).length >= 2) {
      if (teams) {
        for (const sid of partyActive(room)) if (sameSide(sid, seriesWinner)) rewardWin(sid);
      } else rewardWin(seriesWinner);
    }
  }
  const standings = room.slots.map((sid, i) => ({
    name: room.names[i],
    score: room.reports[sid] ? room.reports[sid].score : null,
    misses: room.reports[sid] ? room.reports[sid].misses : null,
    wins: room.wins[sid],
    left: room.gone.has(sid),
    team: teams ? i % 2 : null,
  }));
  room.reports = {};
  for (const sid of partyActive(room)) {
    const otherWins = Math.max(0, ...room.slots.filter((x) => !sameSide(x, sid)).map((x) => room.wins[x]));
    send(sessions.get(sid), {
      t: "round",
      party: true,
      round: roundNo,
      won: winner === null ? null : sameSide(winner, sid),
      me: room.wins[sid],
      them: otherWins,
      over,
      seriesWon: over ? (seriesWinner === null ? null : sameSide(seriesWinner, sid)) : null,
      teams,
      standings,
      ranked: false,
      bestOf: room.bestOf,
    });
  }
  const wins = {};
  room.slots.forEach((sid, i) => (wins[room.names[i]] = room.wins[sid]));
  for (const sid of room.spectators) {
    const wName = winner ? (teams ? (teamOf(winner) === 0 ? "LEFT TEAM" : "RIGHT TEAM") : room.names[room.slots.indexOf(winner)]) : null;
    send(sessions.get(sid), { t: "spec_round", round: roundNo, winner: wName, wins, over });
  }
}

function leaveRoom(c) {
  if (!c.room) return;
  const room = rooms.get(c.room);
  if (room && room.party) return partyLeave(c, room);
  const opp = opponentOf(c);
  rooms.delete(c.room);
  c.room = null;
  if (room) {
    if (room.timer) clearTimeout(room.timer);
    for (const sid of room.spectators || []) {
      const sp = sessions.get(sid);
      if (sp) {
        sp.spectating = null;
        send(sp, { t: "spec_end", msg: c.name + " left the match" });
      }
    }
  }
  if (opp) {
    opp.room = null;
    send(opp, { t: "opponent_left" });
    // leaving in the middle of a ranked match = u lose it
    const midMatch = room && !room.over && (room.inSong || room.wins[room.a] > 0 || room.wins[room.b] > 0);
    if (room && room.ranked && midMatch) {
      applyRanked(opp.name, c.name)
        .then((r) => {
          rewardWin(opp.sid);
          send(opp, { t: "rank_update", won: true, ...r.win, forfeit: true });
          if (sessions.has(c.sid)) send(c, { t: "rank_update", won: false, ...r.lose, forfeit: true });
        })
        .catch((e) => console.log("ranked forfeit failed:", e.message));
    }
  }
}

// winning a game (the whole match, not just a round) = funk tokens
const WIN_TOKENS = 25;
function rewardWin(sid) {
  const p = sessions.get(sid);
  if (!p) return;
  addTokens(p.name.toLowerCase(), WIN_TOKENS)
    .then(() => send(p, { t: "announce", msg: "+" + WIN_TOKENS + " funk tokens for winning!", id: newId() }))
    .catch((e) => console.log("win tokens failed:", e.message));
}

// who did better: higher accuracy wins, same accuracy = higher score (old mods without accuracy = score only)
// returns >0 if a is better, <0 if b is better, 0 = tie
function compareReports(a, b, winBy) {
  if (!a && !b) return 0;
  if (!a) return -1;
  if (!b) return 1;
  if (winBy !== "score" && a.acc != null && b.acc != null && a.acc !== b.acc) return a.acc - b.acc;
  return a.score - b.score;
}

// ---------- best of 3: both players report their score after each song
async function onResult(c, msg) {
  const room = rooms.get(c.room);
  if (!room) return;
  if (room.over) resetSeries(room);
  const acc = Number(msg.acc);
  room.reports[c.sid] = {
    score: Math.max(0, Number(msg.score) || 0),
    misses: Math.max(0, Number(msg.misses) || 0),
    acc: Number.isFinite(acc) ? Math.max(0, Math.min(100, acc)) : null,
  };
  if (room.party) {
    if (partyActive(room).every((sid) => room.reports[sid])) decidePartyRound(room);
    else if (!room.timer) room.timer = setTimeout(() => decidePartyRound(room), 60000);
    return;
  }
  if (room.reports[room.a] && room.reports[room.b]) decideRound(room);
  else if (!room.timer) room.timer = setTimeout(() => decideRound(room), 60000); // the other one never finished
}

// rematch after a finished match = brand new best of 3
function resetSeries(room) {
  room.over = false;
  if (room.party) {
    for (const sid of room.slots) room.wins[sid] = 0;
    room.round = 1;
    room.reports = {};
    return;
  }
  room.wins[room.a] = 0;
  room.wins[room.b] = 0;
  room.round = 1;
  room.reports = {};
}

async function decideRound(room) {
  if (room.timer) clearTimeout(room.timer);
  room.timer = null;
  if (!rooms.has(room.id)) return;
  room.inSong = false;
  room.songStart = 0;
  room.readyBy = new Set();
  const ra = room.reports[room.a];
  const rb = room.reports[room.b];
  room.reports = {};
  const sa = ra ? ra.score : -1;
  const sb = rb ? rb.score : -1;
  const cmp = compareReports(ra, rb, room.winBy);
  const winner = cmp > 0 ? room.a : cmp < 0 ? room.b : null;
  if (winner) room.wins[winner]++;
  const roundNo = room.round++;
  const need = room.bestOf === 1 ? 1 : 2;
  let over = room.wins[room.a] >= need || room.wins[room.b] >= need;
  if (!over && roundNo >= (room.bestOf === 1 ? 1 : 5)) over = true; // normal round ends after 1 song, best of 3 calls it after 5 ties
  let seriesWinner = null;
  if (over) {
    room.over = true;
    seriesWinner = room.wins[room.a] > room.wins[room.b] ? room.a : room.wins[room.b] > room.wins[room.a] ? room.b : null;
  }
  const A = sessions.get(room.a);
  const B = sessions.get(room.b);
  if (over && seriesWinner && A && B) rewardWin(seriesWinner);
  let ranked = null;
  if (over && seriesWinner && room.ranked && A && B) {
    try {
      const wName = seriesWinner === room.a ? A.name : B.name;
      const lName = seriesWinner === room.a ? B.name : A.name;
      ranked = await applyRanked(wName, lName);
    } catch (e) {
      console.log("ranked failed:", e.message);
    }
  }
  for (const [me, them] of [
    [room.a, room.b],
    [room.b, room.a],
  ]) {
    const p = sessions.get(me);
    if (!p) continue;
    const msg = {
      t: "round",
      round: roundNo,
      won: winner === null ? null : winner === me,
      me: room.wins[me],
      them: room.wins[them],
      over,
      seriesWon: over ? (seriesWinner === null ? null : seriesWinner === me) : null,
      ranked: room.ranked,
      bestOf: room.bestOf,
    };
    if (ranked) Object.assign(msg, seriesWinner === me ? ranked.win : ranked.lose);
    send(p, msg);
  }
  const wins = {};
  if (A) wins[A.name] = room.wins[room.a];
  if (B) wins[B.name] = room.wins[room.b];
  for (const sid of room.spectators) {
    send(sessions.get(sid), { t: "spec_round", round: roundNo, winner: winner ? sessions.get(winner)?.name || null : null, wins, over });
  }
}

function broadcastQueueCount() {
  for (const id of queue) send(sessions.get(id), { t: "queued", count: queue.length });
}

function makeMatch(a, b, isPrivate, opts) {
  opts = opts || {};
  const bestOf = opts.bestOf === 1 ? 1 : 3;
  const roomId = "r" + newId();
  const song = SONGS[Math.floor(Math.random() * SONGS.length)];
  const room = {
    id: roomId,
    a: a.sid,
    b: b.sid,
    song,
    ranked: !isPrivate, // private rooms dont change ur rank
    bestOf,
    wins: { [a.sid]: 0, [b.sid]: 0 },
    round: 1,
    reports: {},
    over: false,
    inSong: false,
    timer: null,
    spectators: new Set(),
    winBy: opts.winBy === "score" ? "score" : "acc",
  };
  rooms.set(roomId, room);
  a.room = b.room = roomId;
  a.spectating = b.spectating = null;
  console.log(`match${isPrivate ? " (private)" : ""}: ${a.name} vs ${b.name}`);
  todayStats().matches++;
  // send it after looking up their profiles
  Promise.all([getStats(a.name), getStats(b.name)])
    .catch(() => [newStats(), newStats()])
    .then(([sa, sb]) => {
      const pa = publicStats(a.name, sa);
      const pb = publicStats(b.name, sb);
      // a plays as bf (picks the song), b as dad
      const extra = { bestOf, common: opts.common || [], modsOnly: !!opts.modsOnly, rules: opts.rules || {} };
      send(a, { t: "match", room: roomId, song, side: "bf", opponent: b.name, private: !!isPrivate, ranked: room.ranked, me: pa, opp: pb, winBy: room.winBy, ...extra });
      send(b, { t: "match", room: roomId, song, side: "dad", opponent: a.name, private: !!isPrivate, ranked: room.ranked, me: pb, opp: pa, winBy: room.winBy, ...extra });
    });
}

// private room modifiers
function cleanRules(r) {
  r = r && typeof r === "object" ? r : {};
  return { sudden: r.sudden === true, fast: r.fast === true, sick: r.sick === true };
}

function commonMods(a, b) {
  const set = new Set(a.mods || []);
  return (b.mods || []).filter((m) => set.has(m));
}

// pairs people up: same mode (normal / best of 3), and if either wants matching mods they must share one
// (the most shared mods wins when theres a choice)
function tryMatch() {
  for (const sid of [...queue]) if (!sessions.has(sid)) queue.splice(queue.indexOf(sid), 1);
  let found = true;
  while (found) {
    found = false;
    for (let i = 0; i < queue.length && !found; i++) {
      const a = sessions.get(queue[i]);
      let best = null;
      let bestCommon = null;
      for (let j = i + 1; j < queue.length; j++) {
        const b = sessions.get(queue[j]);
        if (!b || (a.queueMode || "bo3") !== (b.queueMode || "bo3")) continue;
        const common = commonMods(a, b);
        if ((a.matchMods || b.matchMods) && common.length === 0) continue;
        if (!best || common.length > bestCommon.length) {
          best = b;
          bestCommon = common;
        }
        if (!a.matchMods && !b.matchMods) break; // first fit is fine
      }
      if (best) {
        queue.splice(queue.indexOf(best.sid), 1);
        queue.splice(queue.indexOf(a.sid), 1);
        makeMatch(a, best, false, { bestOf: a.queueMode === "normal" ? 1 : 3, common: bestCommon, modsOnly: !!(a.matchMods || best.matchMods) });
        found = true;
      }
    }
  }
  broadcastQueueCount();
}

// private rooms: code -> { name (host account), made }
// kept by account name so the host can drop out for a bit (game paused, phone in background) and come back
const privateRooms = new Map();
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ"; // letters only (game font has no numbers), no I/O mixups
const ROOM_LIFE_MS = 20 * 60 * 1000;
const HOST_TIMEOUT_MS = 10 * 60 * 1000; // hosts waiting for a friend stay longer

function closeHostedRoom(c) {
  if (c.hostCode) {
    const code = c.hostCode;
    for (const m of lobbyMembers(code)) {
      m.inLobby = null;
      send(m, { t: "lobby_closed", msg: c.name + " closed the room" });
    }
    privateRooms.delete(code);
    c.hostCode = null;
  }
}

function findSessionByName(name) {
  const low = String(name).toLowerCase();
  for (const s of sessions.values()) if (!s.kickMsg && s.name.toLowerCase() === low) return s;
  return null;
}

function newRoomCode() {
  for (let tries = 0; tries < 50; tries++) {
    let code = "";
    for (let i = 0; i < 5; i++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!privateRooms.has(code)) return code;
  }
  return null;
}

function kickSession(target, msg) {
  leaveQueue(target);
  leaveRoom(target);
  closeHostedRoom(target);
  target.kickMsg = msg; // told on their next poll, then removed
}

function cleanName(n) {
  // same rules as the game: 3-16 letters, numbers or symbols, no spaces
  n = String(n || "").replace(/[^\x21-\x7E]/g, "").slice(0, 16);
  return n.length >= 3 ? n : "guest" + Math.floor(Math.random() * 9999);
}

async function handle(c, msg) {
  if (!msg || typeof msg !== "object") return;
  switch (msg.t) {
    case "queue": {
      if (serverConfig.maintenance && !isOwnerName(c.name)) return send(c, { t: "error", code: "maint", msg: "Server under maintenance, be back soon!" });
      const qto = await timeoutMsg(c);
      if (qto) return send(c, { t: "error", code: "maint", msg: qto });
    }
      leaveRoom(c);
      closeHostedRoom(c);
      if (msg.party === true) {
        leaveQueue(c);
        c.partyAt = Date.now();
        partyQueue.push(c.sid);
        tryParty();
        break;
      }
      c.queueMode = msg.mode === "normal" ? "normal" : "bo3";
      c.matchMods = msg.matchMods === true;
      c.mods = Array.isArray(msg.mods) ? msg.mods.slice(0, 300).map((m) => String(m).toLowerCase().slice(0, 60)).filter((m) => m) : [];
      if (!queue.includes(c.sid)) queue.push(c.sid);
      tryMatch();
      break;
    case "cancel":
      leaveQueue(c);
      closeHostedRoom(c);
      broadcastQueueCount();
      break;
    case "create_room": {
      if (serverConfig.maintenance && !isOwnerName(c.name)) return send(c, { t: "error", code: "room", msg: "Server under maintenance, be back soon!" });
      const cto = await timeoutMsg(c);
      if (cto) return send(c, { t: "error", code: "room", msg: cto });
      leaveQueue(c);
      leaveRoom(c);
      // reconnecting host asks for the same code back
      const want = String(msg.code || "").toUpperCase().trim();
      const old = want ? privateRooms.get(want) : null;
      if (old && old.name.toLowerCase() === c.name.toLowerCase()) {
        if (c.hostCode && c.hostCode !== want) closeHostedRoom(c);
        old.made = Date.now();
        if (msg.rules) old.rules = cleanRules(msg.rules);
        c.hostCode = want;
        return send(c, { t: "room_created", code: want });
      }
      closeHostedRoom(c);
      // came back after the room was cleaned up: give them the same code again if nobody took it
      const code = want && /^[A-Z]{5}$/.test(want) && !privateRooms.has(want) ? want : newRoomCode();
      if (!code) return send(c, { t: "error", code: "room", msg: "couldnt make a room, try again" });
      setLobbyInfo(c, msg);
      privateRooms.set(code, {
        name: c.name,
        made: Date.now(),
        rules: cleanRules(msg.rules),
        // lobbies (newer mods): shown in the list if public. old mods = private code room like before
        public: msg.public === true,
        mode: msg.mode === "classic" ? "classic" : "bo3",
        winBy: msg.winBy === "score" ? "score" : "acc",
        lobby: msg.lobby === true,
        chat: [],
      });
      c.hostCode = code;
      console.log(`room ${code} made by ${c.name}`);
      send(c, { t: "room_created", code });
      if (msg.lobby === true) {
        await pfpFor(c.name);
        sendLobby(code);
      }
      break;
    }
    case "join_friend": {
      // join a friends private room from the friends list (no code needed)
      const key = String(msg.name || "").toLowerCase();
      const target = findSessionByName(key);
      if (!(await getFriends(c.name.toLowerCase())).includes(key)) return send(c, { t: "error", code: "room", msg: "u can only join friends" });
      if (!target || !target.hostCode) return send(c, { t: "error", code: "room", msg: displayName(key) + " isnt in a private room rn" });
      if ((await getStats(target.name)).noJoin) return send(c, { t: "error", code: "room", msg: target.name + " turned off joins, ask for the code" });
      msg.code = target.hostCode;
      // falls into join_room
    }
    case "join_room": {
      {
        const jto = await timeoutMsg(c);
        if (jto) return send(c, { t: "error", code: "room", msg: jto });
      }
      if (serverConfig.maintenance && !isOwnerName(c.name)) return send(c, { t: "error", code: "room", msg: "Server under maintenance, be back soon!" });
      // codes are letters only, but in the digital font some letters look like numbers (S = 5, B = 8...)
      const LOOKS = { 0: "D", 1: "L", 2: "Z", 4: "A", 5: "S", 6: "G", 7: "T", 8: "B", 9: "G", 3: "E" };
      const code = String(msg.code || "").toUpperCase().replace(/[^A-Z0-9]/g, "").replace(/[0-9]/g, (d) => LOOKS[d] || d).replace(/O/g, "D").replace(/I/g, "L");
      const entry = privateRooms.get(code);
      if (!entry) {
        console.log(`join ${code} by ${c.name}: no such room (rooms: ${[...privateRooms.keys()].join(",") || "none"})`);
        return send(c, { t: "error", code: "room", msg: "room " + code + " not found, check the code" });
      }
      if (entry.name.toLowerCase() === c.name.toLowerCase())
        return send(c, { t: "error", code: "room", msg: "thats ur own room! ur friend has to join\n(2 devices need 2 different accounts)" });
      const host = findSessionByName(entry.name);
      if (!host || host.hostCode !== code || host.room)
        return send(c, { t: "error", code: "room", msg: entry.name + " isnt in the room rn.\ntell them to keep FNF open on the room screen" });
      setLobbyInfo(c, msg);
      if (c.inLobby === code) return sendLobby(code);
      if (lobbyMembers(code).length >= 3) return send(c, { t: "error", code: "room", msg: "room " + code + " is full (4 players max)" });
      leaveQueue(c);
      leaveRoom(c);
      closeHostedRoom(c);
      entry.members = entry.members || [];
      entry.members.push(c.sid);
      c.inLobby = code;
      console.log(`${c.name} joined room ${code}`);
      await pfpFor(c.name);
      await pfpFor(entry.name);
      sendLobby(code, { chat: (entry.chat || []).slice(-30) });
      break;
    }
    case "list_lobbies": {
      // the public lobby list: host, device, language, mode, how many players, how many mods u share with the host
      setLobbyInfo(c, msg);
      const mine = new Set(c.mods || []);
      const list = [];
      for (const [code, entry] of privateRooms) {
        if (!entry.public) continue;
        const host = findSessionByName(entry.name);
        if (!host || host.hostCode !== code || host.room) continue;
        const members = lobbyMembers(code);
        let matching = 0;
        for (const k of host.mods || []) if (mine.has(k)) matching++;
        list.push({
          code,
          host: entry.name,
          pfp: pfpCache[entry.name.toLowerCase()] || "default1",
          device: host.device || "",
          lang: host.lobbyLang || "en",
          mode: members.length >= 2 ? "party" : entry.mode || "bo3",
          n: members.length + 1,
          max: 4,
          matching,
          made: entry.made,
        });
      }
      list.sort((x, y) => y.made - x.made);
      send(c, { t: "lobbies", list: list.slice(0, 50) });
      break;
    }
    case "lobby_set": {
      // host changes the lobby settings
      const entry = c.hostCode ? privateRooms.get(c.hostCode) : null;
      if (!entry) return;
      if (msg.mode === "classic" || msg.mode === "bo3") entry.mode = msg.mode;
      if (msg.winBy === "acc" || msg.winBy === "score") entry.winBy = msg.winBy;
      if (typeof msg.public === "boolean") entry.public = msg.public;
      sendLobby(c.hostCode);
      break;
    }
    case "lobby_chat": {
      const code = c.hostCode || c.inLobby;
      const entry = code ? privateRooms.get(code) : null;
      if (!entry) return;
      const text = String(msg.text || "").replace(/[\r\n]+/g, " ").slice(0, 120).trim();
      if (!text) return;
      const mute = await getKV("mutes", c.name.toLowerCase());
      if (mute && (!mute.until || Date.now() < mute.until)) return send(c, { t: "friend_msg", msg: "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "") });
      const lto = await timeoutMsg(c);
      if (lto) return send(c, { t: "friend_msg", msg: lto });
      if (Date.now() - (c.lastL || 0) < 1000) return;
      c.lastL = Date.now();
      const m = { from: c.name, text: filterText(text) };
      entry.chat = entry.chat || [];
      entry.chat.push(m);
      if (entry.chat.length > 30) entry.chat.shift();
      const host = findSessionByName(entry.name);
      if (host && host.hostCode === code) send(host, { t: "lobby_chat", ...m });
      for (const mem of lobbyMembers(code)) send(mem, { t: "lobby_chat", ...m });
      break;
    }
    case "match_chat": {
      // chat while waiting for the song: only the players of this match get it
      const room = rooms.get(c.room);
      if (!room) return;
      const text = String(msg.text || "").replace(/[\r\n]+/g, " ").slice(0, 120).trim();
      if (!text) return;
      const mute = await getKV("mutes", c.name.toLowerCase());
      if (mute && (!mute.until || Date.now() < mute.until)) return send(c, { t: "friend_msg", msg: "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "") });
      const mto = await timeoutMsg(c);
      if (mto) return send(c, { t: "friend_msg", msg: mto });
      if (Date.now() - (c.lastM || 0) < 1000) return;
      c.lastM = Date.now();
      const m = { t: "match_chat", from: c.name, text: filterText(text) };
      if (room.party) {
        for (const sid of partyActive(room)) send(sessions.get(sid), m);
      } else {
        send(c, m);
        send(opponentOf(c), m);
      }
      break;
    }
    case "start_room": {
      const code = c.hostCode;
      const entry = code ? privateRooms.get(code) : null;
      if (!entry) return send(c, { t: "error", code: "room", msg: "ur room is gone, make a new one" });
      const members = lobbyMembers(code);
      if (members.length === 0) return send(c, { t: "friend_msg", msg: "nobody joined yet!" });
      const rules = entry.rules;
      for (const m of members) m.inLobby = null;
      entry.members = [];
      privateRooms.delete(code);
      c.hostCode = null;
      const winBy = entry.winBy || "acc";
      const bestOf = entry.mode === "classic" ? 1 : 3;
      if (members.length === 1) makeMatch(c, members[0], true, { rules, bestOf, winBy });
      else makeParty([c, ...members], { private: true, rules, winBy });
      break;
    }
    // ---------- owner tools (server checks the account, the mod alone cant do anything)
    case "admin_list": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const players = [...sessions.values()]
        .filter((s) => !s.kickMsg)
        .map((s) => ({ name: s.name, status: statusOf(s) === "online" ? "menu" : statusOf(s) }));
      // memory mode: accounts only live in memoryAccounts
      if (!DB_URL || !DB_TOKEN) for (const [k, a] of memoryAccounts) allAccounts.set(k, a.name);
      send(c, { t: "admin_list", players, accounts: [...allAccounts.values()], banned: await listBans() });
      break;
    }
    case "admin_kick":
    case "admin_ban":
    case "admin_unban": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const name = String(msg.name || "");
      if (!name || isOwnerName(name)) return send(c, { t: "admin_done", msg: "cant do that to an owner" });
      if (msg.t === "admin_unban") {
        await setBanned(name, false);
        await setKV("baninfo", name.toLowerCase(), null);
        await setKV("strikes", name.toLowerCase(), null);
        await setKV("appeals", name.toLowerCase(), null);
        console.log(`owner ${c.name} unbanned ${name}`);
        return send(c, { t: "admin_done", msg: name + " unbanned" });
      }
      let banText = "u got banned by the owner";
      if (msg.t === "admin_ban") {
        const reason = String(msg.reason || "").replace(/[\r\n]+/g, " ").trim().slice(0, 80);
        if (!reason) return send(c, { t: "admin_done", msg: "u need a reason to ban someone" });
        await setBanned(name, true);
        const mins = Math.max(0, Number(msg.mins) || 0);
        await setKV("baninfo", name.toLowerCase(), { until: mins ? Date.now() + mins * 60000 : 0, reason, by: c.name, at: Date.now() });
        banText = "u got banned " + (mins ? "for " + timeLeft(Date.now() + mins * 60000) : "forever") + (reason ? ": " + reason : "");
      }
      for (const s of sessions.values()) {
        if (s.name.toLowerCase() === name.toLowerCase()) kickSession(s, msg.t === "admin_ban" ? banText : "u got kicked by the owner");
      }
      console.log(`owner ${c.name} ${msg.t === "admin_ban" ? "banned" : "kicked"} ${name}`);
      send(c, { t: "admin_done", msg: name + (msg.t === "admin_ban" ? " banned" : " kicked") });
      break;
    }
    // ---------- players change their own password (needs the old one)
    case "change_pass": {
      c.passTries = (c.passTries || 0) + 1;
      if (c.passTries > 5) return send(c, { t: "pass_result", ok: false, msg: "too many tries, wait a bit and log in again" });
      const key = c.name.toLowerCase();
      const acct = await getAccount(key);
      if (!acct) return send(c, { t: "pass_result", ok: false, msg: "account not found" });
      if (!sameHex(hashPassword(String(msg.old || ""), acct.salt), acct.hash)) return send(c, { t: "pass_result", ok: false, msg: "ur old password is wrong" });
      if (!validPassword(msg.pass)) return send(c, { t: "pass_result", ok: false, msg: "new password needs 6+ characters, no spaces" });
      acct.salt = crypto.randomBytes(16).toString("hex");
      acct.hash = hashPassword(String(msg.pass), acct.salt);
      // this device stays logged in, every other device has to log in again
      acct.tokens = c.tokenHash ? [c.tokenHash] : [];
      acct.tokenHash = acct.tokens[0] || null;
      if (!DB_URL || !DB_TOKEN) memoryAccounts.set(key, acct);
      else await db(["SET", "acct:" + key, JSON.stringify(acct)]);
      c.passTries = 0;
      console.log(`${c.name} changed their password`);
      send(c, { t: "pass_result", ok: true, msg: "password changed!" });
      break;
    }
    // ---------- reports (any player)
    case "report": {
      const key = String(msg.name || "").toLowerCase();
      if (!allAccounts.has(key) || key === c.name.toLowerCase()) return send(c, { t: "friend_msg", msg: "cant report that" });
      if (Date.now() - (c.lastReport || 0) < 30000) return send(c, { t: "friend_msg", msg: "wait a bit before reporting again" });
      c.lastReport = Date.now();
      await addReport({ from: c.name, name: displayName(key), reason: String(msg.reason || "").replace(/[\r\n]+/g, " ").slice(0, 120), at: Date.now() });
      send(c, { t: "friend_msg", msg: "reported " + displayName(key) + ", thanks!" });
      for (const s of sessions.values()) if (isOwnerName(s.name)) send(s, { t: "admin_done", msg: "new report about " + displayName(key) });
      break;
    }
    // ---------- owner: server pages
    case "admin_matches": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const list = [];
      for (const r of rooms.values()) {
        if (r.party) {
          const act = partyActive(r);
          list.push({
            a: act.map((sid) => sessions.get(sid).name).join(", "),
            b: "(" + act.length + " player party)",
            song: r.songName || "picking...",
            sa: Math.max(0, ...act.map((sid) => (r.scores && r.scores[sid]) || 0)),
            sb: 0,
            wa: 0,
            wb: 0,
            round: r.round,
            ranked: false,
            bestOf: r.bestOf,
            watchers: r.spectators.size,
          });
          continue;
        }
        const A = sessions.get(r.a);
        const B = sessions.get(r.b);
        if (!A || !B) continue;
        list.push({
          a: A.name,
          b: B.name,
          song: r.songName || "picking...",
          sa: (r.scores && r.scores[r.a]) || 0,
          sb: (r.scores && r.scores[r.b]) || 0,
          wa: r.wins[r.a],
          wb: r.wins[r.b],
          round: r.round,
          ranked: r.ranked,
          bestOf: r.bestOf,
          watchers: r.spectators.size,
        });
      }
      send(c, { t: "admin_matches", list });
      break;
    }
    case "admin_stats": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const td = todayStats();
      let online = 0;
      for (const s of sessions.values()) if (!s.kickMsg) online++;
      const top = Object.entries(td.songs).sort((x, y) => y[1] - x[1]).slice(0, 5);
      send(c, {
        t: "admin_stats",
        stats: { online, searching: queue.length, matches: rooms.size, rooms: privateRooms.size, peak: td.peak, matchesToday: td.matches, newAccounts: td.newAccounts, accounts: allAccounts.size, banned: (await listBans()).length, topSongs: top, upMins: Math.round(process.uptime() / 60) },
      });
      break;
    }
    case "admin_reports": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      send(c, { t: "admin_reports", list: await getReports() });
      break;
    }
    case "admin_appeals": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const all = await getAllKV("appeals");
      const list = [];
      for (const k of Object.keys(all || {})) {
        const ap = all[k];
        if (ap && ap.state === "pending") list.push(Object.assign({ key: k, ban: await getKV("baninfo", k) }, ap));
      }
      list.sort((a, b) => b.at - a.at);
      send(c, { t: "admin_appeals", list });
      break;
    }
    case "admin_appeal_do": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      const ap = await getKV("appeals", key);
      if (!ap) return send(c, { t: "admin_done", msg: "that appeal is gone" });
      if (msg.accept === true) {
        await setBanned(key, false);
        await setKV("baninfo", key, null);
        await setKV("strikes", key, null);
        await setKV("appeals", key, null);
        send(c, { t: "admin_done", msg: "accepted, " + displayName(key) + " is unbanned" });
      } else {
        ap.state = "denied";
        ap.note = String(msg.note || "").replace(/[\r\n]+/g, " ").slice(0, 80);
        await setKV("appeals", key, ap);
        send(c, { t: "admin_done", msg: "denied the appeal of " + displayName(key) });
      }
      break;
    }
    case "admin_clear_report": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      let list = await getReports();
      if (msg.all === true) list = [];
      else list = list.filter((r) => !(r.at === msg.at && r.from === msg.from));
      await setReports(list);
      send(c, { t: "admin_reports", list });
      break;
    }
    case "admin_settings": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      if (msg.maintenance === true || msg.maintenance === false) {
        serverConfig.maintenance = msg.maintenance;
        console.log(`maintenance ${msg.maintenance ? "ON" : "OFF"}`);
        if (msg.maintenance) {
          for (const s of sessions.values()) if (!isOwnerName(s.name)) send(s, { t: "announce", msg: "Server under maintenance, be back soon!", id: newId() });
          for (const sid of [...queue]) {
            const s = sessions.get(sid);
            if (s && !isOwnerName(s.name)) {
              leaveQueue(s);
              send(s, { t: "error", code: "maint", msg: "Server under maintenance, be back soon!" });
            }
          }
        }
      }
      if (typeof msg.news === "string") {
        const text = msg.news.slice(0, 300).trim();
        serverConfig.news = text ? { id: newId(), text } : null;
      }
      if (typeof msg.blockMod === "string") {
        const k = simpleKey(msg.blockMod);
        if (k && !serverConfig.blockedMods.includes(k)) serverConfig.blockedMods.push(k);
      }
      if (typeof msg.unblockMod === "string") serverConfig.blockedMods = serverConfig.blockedMods.filter((m) => m !== msg.unblockMod);
      if (typeof msg.blockWord === "string") {
        const w = msg.blockWord.toLowerCase().replace(/\s+/g, "").slice(0, 30);
        if (w.length >= 2 && !serverConfig.blockedWords.includes(w)) serverConfig.blockedWords.push(w);
      }
      if (typeof msg.unblockWord === "string") serverConfig.blockedWords = serverConfig.blockedWords.filter((x) => x !== msg.unblockWord);
      buildWordFilter();
      await saveConfig();
      send(c, { t: "admin_settings", settings: serverConfig });
      break;
    }
    // ---------- owner: account tools
    case "admin_mute": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      const mins = Math.max(0, Number(msg.mins) || 0);
      if (msg.off === true) await setKV("mutes", key, null);
      else await setKV("mutes", key, { until: mins ? Date.now() + mins * 60000 : 0 });
      send(c, { t: "admin_done", msg: msg.off === true ? "unmuted " + displayName(key) : "muted " + displayName(key) + (mins ? " for " + timeLeft(Date.now() + mins * 60000) : " forever") });
      break;
    }
    case "admin_timeout": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      if (msg.off === true) {
        await setKV("timeouts", key, null);
        send(c, { t: "admin_done", msg: "removed the timeout of " + displayName(key) });
        const s = findSessionByName(key);
        if (s) send(s, { t: "friend_msg", msg: "ur timeout is over, u can play again" });
        break;
      }
      const mins = Math.max(1, Number(msg.mins) || 10);
      const reason = String(msg.reason || "").replace(/[\r\n]+/g, " ").trim().slice(0, 80);
      if (!reason) return send(c, { t: "admin_done", msg: "u need a reason to time someone out" });
      const until = Date.now() + mins * 60000;
      await setKV("timeouts", key, { until, reason });
      // get them out of whatever they were doing (they stay logged in)
      const s = findSessionByName(key);
      if (s) {
        const wasInRoom = !!s.room;
        leaveQueue(s);
        leaveRoom(s);
        closeHostedRoom(s);
        send(s, { t: "timed_out", msg: "ur timed out for " + timeLeft(until) + (reason ? " (" + reason + ")" : ""), wasInRoom });
      }
      console.log(`owner timed out ${key} for ${mins} min`);
      send(c, { t: "admin_done", msg: "timed out " + displayName(key) + " for " + timeLeft(until) });
      break;
    }
    case "admin_badge": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      const badge = String(msg.badge || "").toUpperCase().replace(/[^A-Z0-9 !?+-]/g, "").slice(0, 10).trim();
      await setKV("badges", key, badge ? badge : null);
      if (badge) badgeCache[key] = badge;
      else delete badgeCache[key];
      send(c, { t: "admin_done", msg: badge ? "gave " + displayName(key) + " the " + badge + " badge" : "removed the badge of " + displayName(key) });
      break;
    }
    case "shop_buy": {
      const key = c.name.toLowerCase();
      const id = String(msg.id || "");
      if (msg.kind === "frame" && RANK_FRAMES[String(msg.id || "")] !== undefined) return send(c, { t: "shop_msg", msg: "u cant buy that one, reach the rank to get it" });
      const kind = msg.kind === "load" ? "load" : msg.kind === "emote" ? "emote" : msg.kind === "note" ? "note" : msg.kind === "pet" ? "pet" : msg.kind === "frame" ? "frame" : "char";
      const table = kind === "load" ? SHOP_LOADS : kind === "emote" ? SHOP_EMOTES : kind === "note" ? SHOP_NOTES : kind === "pet" ? SHOP_PETS : kind === "frame" ? SHOP_FRAMES : SHOP_CHARS;
      const getK = kind === "load" ? getLoads : kind === "emote" ? getEmotes : kind === "note" ? getNotes : kind === "pet" ? getPets : kind === "frame" ? getFrames : getChars;
      const saveK = kind === "load" ? saveLoads : kind === "emote" ? saveEmotes : kind === "note" ? saveNotes : kind === "pet" ? savePets : kind === "frame" ? saveFrames : saveChars;
      const reply = kind === "load" ? "loads" : kind === "emote" ? "emotes" : kind === "note" ? "notes" : kind === "pet" ? "pets" : kind === "frame" ? "frames" : "chars";
      if (!Object.prototype.hasOwnProperty.call(table, id)) return send(c, { t: "shop_msg", msg: "that doesnt exist" });
      const price = table[id];
      if (c.buying) return;
      c.buying = true;
      try {
        const ch = await getK(key);
        if (ch.owned.includes(id)) {
          send(c, { t: reply, owned: ch.owned, eq: ch.eq });
          return send(c, { t: "shop_msg", msg: "u already have that one" });
        }
        const useFM = kind === "pet";
        const have = useFM ? await getFM(key) : await getTokens(key);
        if (have < price) return send(c, { t: "shop_msg", msg: "u need " + (price - have) + (useFM ? " more FridayMoney" : " more funk tokens") });
        if (useFM) await addFM(key, -price);
        else await addTokens(key, -price);
        ch.owned.push(id);
        await saveK(key, ch);
        console.log(`${key} bought ${id} for ${price} ${useFM ? "FridayMoney" : "tokens"}`);
        send(c, { t: reply, owned: ch.owned, eq: ch.eq });
        send(c, { t: "shop_msg", ok: true, msg: kind === "emote" ? "bought it! use it in a match with the emote button" : "bought it! tap EQUIP to use it" });
      } finally {
        c.buying = false;
      }
      break;
    }
    case "fm_shop":
      return send(c, await fmShopState(c.name.toLowerCase()));
    case "fm_buy": {
      const key = c.name.toLowerCase();
      const id = String(msg.id || "");
      const it = FM_ITEMS[id];
      if (!it) return send(c, { t: "shop_msg", msg: "that doesnt exist" });
      const d = await getFMShop(key);
      if (d.owned.includes(id)) return send(c, await fmShopState(key));
      const have = await getFM(key);
      if (have < it.price) return send(c, { t: "shop_msg", msg: "u need " + (it.price - have) + " more FridayMoney" });
      await addFM(key, -it.price);
      d.owned.push(id);
      await saveFMShop(key, d);
      console.log(`${key} bought ${id} for ${it.price} FridayMoney`);
      return send(c, await fmShopState(key));
    }
    case "fm_equip": {
      const key = c.name.toLowerCase();
      const id = String(msg.id || "");
      const kind = msg.kind === "title" ? "title" : "color";
      const d = await getFMShop(key);
      if (id !== "none" && (!FM_ITEMS[id] || FM_ITEMS[id].kind !== kind || !d.owned.includes(id))) return send(c, await fmShopState(key));
      if (kind === "color") {
        const st = await getStats(key);
        st.ncolor = id === "none" ? "" : FM_ITEMS[id].v;
        await saveStats(key, st);
        delete pfpCache[key];
      } else {
        const v = id === "none" ? null : FM_ITEMS[id].v;
        await setKV("titles", key, v);
        if (v) titleCache[key] = v;
        else delete titleCache[key];
      }
      return send(c, await fmShopState(key));
    }
    case "fm_swap": {
      const key = c.name.toLowerCase();
      const have = await getFM(key);
      if (have < FM_SWAP.fm) return send(c, { t: "shop_msg", msg: "u need " + FM_SWAP.fm + " FridayMoney to swap" });
      await addFM(key, -FM_SWAP.fm);
      await addTokens(key, FM_SWAP.tokens);
      console.log(`${key} swapped ${FM_SWAP.fm} FridayMoney for ${FM_SWAP.tokens} tokens`);
      return send(c, { t: "shop_msg", msg: "swapped! +" + FM_SWAP.tokens + " funk tokens" });
    }
    case "cz_access": {
      // 50 FridayMoney = 1 go in the customizer (owners free)
      const key = c.name.toLowerCase();
      if (!canAdmin(c)) {
        const have = await getFM(key);
        if (have < CZ_PRICE) return send(c, { t: "cz_access", ok: false, msg: "u need " + (CZ_PRICE - have) + " more FridayMoney" });
        await addFM(key, -CZ_PRICE);
        console.log(`${key} paid ${CZ_PRICE} FridayMoney for the customizer`);
      }
      return send(c, { t: "cz_access", ok: true });
    }
    case "fm_rename": {
      const key = c.name.toLowerCase();
      const newName = String(msg.name || "").trim();
      if (isOwnerName(key)) return send(c, { t: "shop_msg", msg: "owners rename from the admin panel" });
      if ((await getFM(key)) < FM_RENAME) return send(c, { t: "shop_msg", msg: "a name change costs " + FM_RENAME + " FridayMoney" });
      if (newName.toLowerCase() === key) return send(c, { t: "shop_msg", msg: "thats already ur name" });
      // pay first, give it back if the name doesnt work
      await addFM(key, -FM_RENAME);
      const err = await renameAccount(key, newName);
      if (err) {
        await addFM(key, FM_RENAME);
        return send(c, { t: "shop_msg", msg: err });
      }
      console.log(`${key} renamed themselves to ${newName} (FridayMoney)`);
      send(c, { t: "renamed", name: newName });
      for (const s2 of [...sessions.values()]) if (s2.name.toLowerCase() === key) kickSession(s2, "ur name is now " + newName + "! log in with it (same password)");
      break;
    }
    case "donate_info":
      // just a link to the owners donate page (Render: DONATE_URL, or the old KOFI_URL). donating gives nothing in game
      send(c, { t: "donate_info", url: process.env.DONATE_URL || KOFI_URL || "" });
      break;
    case "token_packs":
      return send(c, {
        t: "token_packs",
        ready: false, // FridayMoney cant be bought anymore
        url: "",
        paypal: "",
        rate: FM_PER_DOLLAR,
        bonus: FM_BONUS,
      });
    case "shop_equip": {
      const key = c.name.toLowerCase();
      const id = String(msg.id || "");
      if (msg.kind === "frame") {
        const fr = await getFrames(key);
        const st = await getStats(key);
        if (id !== "none" && !frameOk(st, id, fr.owned)) return send(c, { t: "frames", owned: fr.owned, eq: fr.eq, rating: Math.round(st.rating) });
        st.frame = id;
        await saveStats(key, st);
        delete pfpCache[key];
        return send(c, { t: "frames", owned: fr.owned, eq: id, rating: Math.round(st.rating) });
      }
      const kind = msg.kind === "load" ? "load" : msg.kind === "note" ? "note" : msg.kind === "pet" ? "pet" : "char";
      const reply = kind === "load" ? "loads" : kind === "note" ? "notes" : kind === "pet" ? "pets" : "chars";
      const ch = kind === "load" ? await getLoads(key) : kind === "note" ? await getNotes(key) : kind === "pet" ? await getPets(key) : await getChars(key);
      if (!ch.owned.includes(id)) return send(c, { t: reply, owned: ch.owned, eq: ch.eq });
      ch.eq = id;
      if (kind === "load") await saveLoads(key, ch);
      else if (kind === "note") await saveNotes(key, ch);
      else if (kind === "pet") {
        await savePets(key, ch);
        // everyone in the map sees the new pet
        c.mapPet = id;
        if (c.inMap) for (const s2 of sessions.values()) if (s2 !== c && s2.inMap) send(s2, { t: "map_pet", name: c.name, pet: id });
      }
      else await saveChars(key, ch);
      send(c, { t: reply, owned: ch.owned, eq: ch.eq });
      break;
    }
    case "admin_tokens": {
      // only the main owner can give / take funk tokens
      if (!canAdmin(c) || !isRootOwner(c.name)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      if (!(await getAccount(key))) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      const amount = Math.max(-1e9, Math.min(1e9, Math.round(Number(msg.amount) || 0)));
      if (!amount) return send(c, { t: "admin_done", msg: "type a number like 100 or -100" });
      const what = msg.fm === true ? "FridayMoney" : "funk tokens";
      const n = msg.fm === true ? await addFM(key, amount) : await addTokens(key, amount);
      console.log(`owner ${amount > 0 ? "gave" : "took"} ${Math.abs(amount)} ${what} ${amount > 0 ? "to" : "from"} ${key} (now ${n})`);
      send(c, { t: "admin_done", msg: (amount > 0 ? "gave " + amount + " " + what + " to " : "took " + -amount + " " + what + " from ") + displayName(key) + ", they have " + n + " now" });
      break;
    }
    case "admin_setrating": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      const r = Math.max(0, Math.min(5000, Math.round(Number(msg.rating) || 0)));
      const st = await getStats(key);
      st.rating = r;
      await saveStats(key, st);
      send(c, { t: "admin_done", msg: displayName(key) + " is now " + rankName(r) + " " + r });
      break;
    }
    case "admin_rename": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const oldKey = String(msg.name || "").toLowerCase();
      const newName = String(msg.newName || "");
      const err = await renameAccount(oldKey, newName);
      if (err) return send(c, { t: "admin_done", msg: err });
      for (const s of sessions.values()) if (s.name.toLowerCase() === oldKey) kickSession(s, "ur account got renamed to " + newName + ", log in with that name");
      console.log(`owner renamed ${oldKey} to ${newName}`);
      send(c, { t: "admin_done", msg: "renamed to " + newName });
      break;
    }
    case "admin_delete": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      if (isOwnerName(key)) return send(c, { t: "admin_done", msg: "cant delete an owner" });
      if (!allAccounts.has(key) && !(await getAccount(key))) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      for (const s of sessions.values()) if (s.name.toLowerCase() === key) kickSession(s, "ur account was deleted");
      const name = displayName(key);
      const oldPfp = (await getStats(key)).pfp;
      await deleteAccount(key);
      delete pfpCache[key];
      await deletePfpImage(oldPfp);
      console.log(`owner deleted ${name}`);
      send(c, { t: "admin_done", msg: "deleted " + name });
      break;
    }
    // ---------- give / take admin access (only the main owners in OWNERS, on the admin build)
    case "admin_grant":
    case "admin_revoke": {
      if (!canAdmin(c) || !isRootOwner(c.name)) return send(c, { t: "admin_done", msg: "only the main owner can do that" });
      const key = String(msg.name || "").toLowerCase();
      const acct = key ? await getAccount(key) : null;
      if (!acct) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      if (isRootOwner(key)) return send(c, { t: "admin_done", msg: acct.name + " is a main owner already" });
      const useDb = DB_URL && DB_TOKEN;
      if (msg.t === "admin_grant") {
        adminSet.add(key);
        if (useDb) await db(["SADD", "admins", key]);
      } else {
        adminSet.delete(key);
        if (useDb) await db(["SREM", "admins", key]);
      }
      console.log(`owner ${c.name} ${msg.t === "admin_grant" ? "gave admin to" : "took admin from"} ${acct.name}`);
      const text = msg.t === "admin_grant" ? acct.name + " is an admin now (they need the admin build)" : acct.name + " is not an admin anymore";
      send(c, { t: "admin_done", msg: text });
      const s2 = findSessionByName(key);
      if (s2) {
        // their button shows up / goes away right now (they need the admin build for it to work)
        send(s2, { t: "admin_status", owner: canAdmin(s2), root: false });
        let note = "ur admin access was removed";
        if (msg.t === "admin_grant") note = s2.keyOk ? "u got admin access! (ADMIN PANEL on the home screen)" : "u got admin access, but u need the admin build of the mod to use it";
        send(s2, { t: "announce", msg: note, id: newId() });
      }
      break;
    }
    // ---------- more owner tools
    case "admin_info": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      const acct = await getAccount(key);
      if (!acct) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      const s = findSessionByName(key);
      const room = s ? rooms.get(s.room) : null;
      let opponent = null;
      if (room && s) {
        const o = sessions.get(room.a === s.sid ? room.b : room.a);
        opponent = o ? o.name : null;
      }
      const st = await getStats(key);
      const friends = (await getFriends(key)).length;
      let hostedRoom = s && s.hostCode ? s.hostCode : null;
      if (!hostedRoom) for (const [code, r] of privateRooms) if (r.name.toLowerCase() === key) hostedRoom = code;
      send(c, {
        t: "admin_info",
        info: {
          name: acct.name,
          online: !!s,
          status: statusOf(s),
          roomCode: hostedRoom,
          opponent,
          match: room ? (room.ranked ? "ranked" : "private") + (room.bestOf === 1 ? ", normal round" : ", best of 3") + ", round " + room.round : null,
          spectating: s && s.spectating ? true : false,
          device: s && s.device ? s.device : null,
          onlineFor: s ? Math.round((Date.now() - s.joined) / 60000) : null,
          lastSeen: s ? null : await getSeen(key),
          created: acct.created || null,
          devices: (acct.tokens || [acct.tokenHash]).filter((x) => x).length,
          funkTokens: await getTokens(key),
          banned: await isBanned(key),
          muted: await (async () => {
            const m = await getKV("mutes", key);
            return m && (!m.until || Date.now() < m.until) ? (m.until ? timeLeft(m.until) : "forever") : null;
          })(),
          timedOut: await (async () => {
            const t = await getKV("timeouts", key);
            return t && t.until && Date.now() < t.until ? timeLeft(t.until) : null;
          })(),
          owner: isOwnerName(key),
          friends,
          stats: publicStats(key, st),
          games: st.games,
        },
      });
      break;
    }
    case "admin_resetpass": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      if (isOwnerName(key)) return send(c, { t: "admin_done", msg: "cant do that to an owner" });
      const acct = await getAccount(key);
      if (!acct) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      // new random password, every logged in device gets logged out
      const temp = crypto.randomBytes(6).toString("base64").replace(/[^A-Za-z0-9]/g, "").slice(0, 8) || "fnf" + Math.floor(Math.random() * 99999);
      acct.salt = crypto.randomBytes(16).toString("hex");
      acct.hash = hashPassword(temp, acct.salt);
      acct.tokens = [];
      acct.tokenHash = null;
      if (!DB_URL || !DB_TOKEN) memoryAccounts.set(key, acct);
      else await db(["SET", "acct:" + key, JSON.stringify(acct)]);
      for (const s of sessions.values()) if (s.name.toLowerCase() === key) kickSession(s, "ur password was reset by the owner, log in again");
      console.log(`owner ${c.name} reset the password of ${acct.name}`);
      send(c, { t: "admin_done", msg: "new password for " + acct.name + ": " + temp, keep: true });
      break;
    }
    case "admin_dm": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const target = findSessionByName(String(msg.name || ""));
      const text = String(msg.msg || "").replace(/[\r\n]+/g, " ").slice(0, 120).trim();
      if (!target) return send(c, { t: "admin_done", msg: msg.name + " isnt online" });
      if (!text) return;
      send(target, { t: "announce", msg: "(message from the owner) " + text, id: newId() });
      send(c, { t: "admin_done", msg: "sent to " + target.name });
      break;
    }
    case "admin_resetrank": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const key = String(msg.name || "").toLowerCase();
      if (!allAccounts.has(key) && !(await getAccount(key))) return send(c, { t: "admin_done", msg: "no account called " + msg.name });
      const fresh = newStats();
      statsCache.set(key, fresh);
      if (!DB_URL || !DB_TOKEN) memoryStats.set(key, fresh);
      else {
        await db(["SET", "stats:" + key, JSON.stringify(fresh)]);
        await db(["ZREM", "lb", key]);
      }
      send(c, { t: "admin_done", msg: "reset the rank of " + displayName(key) });
      break;
    }
    case "admin_endmatch": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const target = findSessionByName(String(msg.name || ""));
      const room = target ? rooms.get(target.room) : null;
      if (!room) return send(c, { t: "admin_done", msg: (msg.name || "they") + " isnt in a match" });
      room.over = true; // no rank change for this
      const who = room.party ? room.slots.map((sid) => sessions.get(sid)) : [sessions.get(room.a), sessions.get(room.b)];
      for (const p of who) if (p) kickSession(p, "the owner ended ur match");
      send(c, { t: "admin_done", msg: "ended the match of " + target.name });
      break;
    }
    case "leave":
      leaveRoom(c);
      break;
    case "relay": {
      const room = rooms.get(c.room);
      // blocked mods cant be picked online
      if (msg.data && msg.data.type === "pick" && msg.data.mod && serverConfig.blockedMods.length) {
        const k = simpleKey(msg.data.mod.title || msg.data.mod.id);
        if (serverConfig.blockedMods.includes(k)) return send(c, { t: "pick_blocked", name: msg.data.mod.title || msg.data.mod.id });
      }
      if (room && msg.data && typeof msg.data === "object") {
        if (msg.data.type === "pick") {
          // kept so spectators who join later can open the same song
          room.specPick = { song: msg.data.song, diff: msg.data.diff, variation: msg.data.variation, name: msg.data.name, mod: msg.data.mod };
          room.readyBy = new Set();
          room.songStart = 0;
          room.songName = String(msg.data.name || msg.data.song || "?").slice(0, 60);
          room.scores = {};
          const td = todayStats();
          td.songs[room.songName] = (td.songs[room.songName] || 0) + 1;
        }
        if (msg.data.type === "custom") {
          // drawn character / stickers id, spectators who join later need it too
          if (!room.customs) room.customs = {};
          room.customs[c.sid] = String(msg.data.id || "").slice(0, 40);
        }
        if (msg.data.type === "char") {
          // picked character, spectators need it too (even ones who join later)
          if (!room.chars) room.chars = {};
          room.chars[c.sid] = String(msg.data.id || "").slice(0, 30);
        }
        if (msg.data.type === "score" || msg.data.type === "done") {
          if (!room.scores) room.scores = {};
          room.scores[c.sid] = Number(msg.data.score) || 0;
        }
      }
      // gameplay stuff (ready, score, done) goes straight to the opponent (party: to everyone else)
      if (room && room.party) {
        const slot = room.slots.indexOf(c.sid);
        for (const sid of partyActive(room)) if (sid !== c.sid) send(sessions.get(sid), { t: "relay", data: msg.data, slot, from: c.name });
      } else send(opponentOf(c), { t: "relay", data: msg.data });
      if (room && msg.data && typeof msg.data === "object") {
        const ty = msg.data.type;
        if (ty === "ready") {
          if (room.over) resetSeries(room);
          room.inSong = true;
          if (!room.readyBy) room.readyBy = new Set();
          room.readyBy.add(c.sid);
          if (!room.party && room.readyBy.has(room.a) && room.readyBy.has(room.b) && !room.songStart) room.songStart = Date.now();
        }
        // spectators see the scores live
        if (room.spectators.size > 0 && (ty === "score" || ty === "done" || ty === "pick" || ty === "ready" || ty === "char" || ty === "emote" || ty === "custom")) {
          for (const sid of room.spectators) send(sessions.get(sid), { t: "spec", from: c.name, data: msg.data });
        }
      }
      break;
    }
    case "result":
      await onResult(c, msg);
      if (msg.acc != null) checkCheat(c, msg.acc).catch((e) => console.log("cheat check failed:", e.message));
      break;
    case "cheat_flag": {
      // the mod found a botplay file/mod on their pc
      if (c.flagged) break;
      c.flagged = true;
      const what = String(msg.what || "").replace(/[\r\n]+/g, " ").slice(0, 120);
      await addReport({ from: "CHEAT ALERT", name: c.name, reason: "botplay found: " + what, at: Date.now() });
      tellOwners("CHEAT ALERT: " + c.name + " has botplay (" + what + ")");
      await autoPunish(c.name, "botplay: " + what);
      break;
    }
    // ---------- profile
    case "profile_get": {
      const st = await getStats(c.name);
      const acct = await getAccount(c.name.toLowerCase());
      const left = acct && acct.renamedAt && !isOwnerName(c.name) ? Math.max(0, acct.renamedAt + NAME_COOLDOWN - Date.now()) : 0;
      send(c, { t: "profile", p: publicStats(c.name, st), noFR: !!st.noFR, noJoin: !!st.noJoin, nameLeft: left, pfps: PFPS });
      break;
    }
    case "profile_set": {
      const st = await getStats(c.name);
      if (typeof msg.pfp === "string" && PFPS.includes(msg.pfp)) {
        const old = st.pfp;
        st.pfp = msg.pfp;
        await deletePfpImage(old);
      }
      if (typeof msg.noFR === "boolean") st.noFR = msg.noFR;
      if (typeof msg.noJoin === "boolean") st.noJoin = msg.noJoin;
      await saveStats(c.name, st);
      send(c, { t: "profile", p: publicStats(c.name, st), noFR: !!st.noFR, noJoin: !!st.noJoin, nameLeft: -1, pfps: PFPS });
      break;
    }
    case "change_name": {
      const oldKey = c.name.toLowerCase();
      const newName = String(msg.newName || "").trim();
      const acct = await getAccount(oldKey);
      if (!acct) return send(c, { t: "name_result", ok: false, msg: "log in again" });
      if (acct.renamedAt && !isOwnerName(c.name) && Date.now() < acct.renamedAt + NAME_COOLDOWN)
        return send(c, { t: "name_result", ok: false, msg: "u can change ur name again in " + timeLeft(acct.renamedAt + NAME_COOLDOWN) });
      if (c.room) return send(c, { t: "name_result", ok: false, msg: "finish ur match first" });
      const err = await renameAccount(oldKey, newName);
      if (err) return send(c, { t: "name_result", ok: false, msg: err });
      const fresh = await getAccount(newName.toLowerCase());
      if (fresh) {
        fresh.renamedAt = Date.now();
        if (DB_URL && DB_TOKEN) await db(["SET", "acct:" + newName.toLowerCase(), JSON.stringify(fresh)]);
        else memoryAccounts.set(newName.toLowerCase(), fresh);
      }
      console.log(`${oldKey} changed their name to ${newName}`);
      send(c, { t: "name_result", ok: true, name: newName, msg: "ur name is " + newName + " now!" });
      // the game reconnects with the new name (same login token)
      closeHostedRoom(c);
      leaveQueue(c);
      c.endAfter = true;
      break;
    }
    // ---------- map (everyone walking around in the void)
    case "map_join": {
      if (msg.mv !== MAP_VERSION) return send(c, { t: "map_err", mapv: MAP_VERSION });
      const blockMap = await mapBlockMsg(c);
      if (blockMap) return send(c, { t: "map_err", mapv: MAP_VERSION, msg: blockMap });
      c.mapChkAt = Date.now();
      c.mapPet = (await getPets(c.name.toLowerCase())).eq; // their pet follows them in the map
      const wasIn = !!c.inMap;
      c.inMap = true;
      c.mapSize = 1;
      c.mapSkin = ["super", "bside"].includes(msg.skin) ? msg.skin : "bf";
      c.mapX = clampMap(msg.x, MAP_W);
      c.mapY = clampMap(msg.y, MAP_H);
      c.mapD = "down";
      c.mapM = 0;
      const list = [];
      for (const s of sessions.values()) if (s !== c && s.inMap) list.push(mapInfo(s));
      send(c, { t: "map_list", players: list });
      if (!wasIn) for (const s of sessions.values()) if (s !== c && s.inMap) send(s, { t: "map_join", p: mapInfo(c) });
      send(c, { t: "map_arcade", list: arcadeList() });
      break;
    }
    case "map_interact": {
      // the arcade machines: first one waits, the next one plays with them, everyone else can watch
      if (!c.inMap || c.room) return;
      const id = String(msg.m || "");
      const spot = ARCADES[id];
      if (!spot) return;
      arcadeList(); // forget stale waits / finished matches
      if (arcadeRoom[id]) {
        const room = rooms.get(arcadeRoom[id]);
        const A = room ? sessions.get(room.a) : null;
        if (A) return send(c, { t: "arcade_spec", name: A.name });
      }
      if (arcadeWait[id] === c.sid) {
        arcadeWait[id] = null;
        send(c, { t: "arcade_wait", on: false });
        arcadeBroadcast();
        return;
      }
      if (arcadeWait[id]) {
        const w = sessions.get(arcadeWait[id]);
        arcadeWait[id] = null;
        if (w && w !== c && w.inMap && !w.room) {
          // both stand at the machine, looking at it
          const at = [[w, spot.x - 16], [c, spot.x + 16]];
          for (const [p, x] of at) {
            p.mapX = x * 10;
            p.mapY = spot.y * 10;
            p.mapD = "up";
            p.mapM = 0;
            p.mapTs = 0;
            const info = Object.assign({ t: "map_pos" }, mapInfo(p));
            for (const s2 of sessions.values()) if (s2 !== p && s2.inMap) send(s2, info);
            send(p, { t: "arcade_match", m: id, x, y: spot.y });
          }
          for (const k of Object.keys(arcadeWait)) if (arcadeWait[k] === c.sid) arcadeWait[k] = null;
          leaveQueue(w);
          leaveQueue(c);
          closeHostedRoom(w);
          closeHostedRoom(c);
          for (const r of rooms.values()) {
            r.spectators.delete(w.sid);
            r.spectators.delete(c.sid);
          }
          makeMatch(w, c, true, { bestOf: 1 });
          arcadeRoom[id] = c.room || null;
          arcadeBroadcast();
          return;
        }
      }
      for (const k of Object.keys(arcadeWait)) if (arcadeWait[k] === c.sid) arcadeWait[k] = null;
      arcadeWait[id] = c.sid;
      send(c, { t: "arcade_wait", on: true });
      arcadeBroadcast();
      break;
    }
    case "map_pos": {
      if (!c.inMap) return;
      // got banned / timed out while in the map: out (checked every 10 sec)
      if (Date.now() - (c.mapChkAt || 0) > 10000) {
        c.mapChkAt = Date.now();
        const blockMap = await mapBlockMsg(c);
        if (blockMap) {
          mapLeave(c);
          return send(c, { t: "map_err", mapv: MAP_VERSION, msg: blockMap });
        }
      }
      c.mapX = clampMap(msg.x, MAP_W);
      c.mapY = clampMap(msg.y, MAP_H);
      c.mapD = ["down", "left", "right", "up"].includes(msg.d) ? msg.d : "down";
      c.mapM = msg.m === 1 ? 1 : 0;
      c.mapTs = Number.isFinite(msg.ts) ? Math.floor(msg.ts) : 0; // their game clock: others replay the moves smoothly
      const p = mapInfo(c);
      for (const s of sessions.values()) if (s !== c && s.inMap) send(s, Object.assign({ t: "map_pos" }, p));
      break;
    }
    case "map_leave":
      mapLeave(c);
      break;
    case "map_chat": {
      // the maps own chat: everyone in the map gets it (shows over ur head)
      if (!c.inMap) return;
      const text = String(msg.text || "").replace(/[\r\n]+/g, " ").slice(0, 120).trim();
      if (!text) return;
      const mute = await getKV("mutes", c.name.toLowerCase());
      if (mute && (!mute.until || Date.now() < mute.until)) return send(c, { t: "friend_msg", msg: "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "") });
      const mto = await timeoutMsg(c);
      if (mto) return send(c, { t: "friend_msg", msg: mto });
      if (Date.now() - (c.lastMapChat || 0) < 1000) return;
      c.lastMapChat = Date.now();
      const m = { t: "map_chat", from: c.name, text: filterText(text) };
      for (const s of sessions.values()) if (s.inMap) send(s, m);
      break;
    }
    case "map_size": {
      // only the main owner account can resize itself in the map
      if (!c.inMap || !isRootOwner(c.name)) return;
      const sz = Number(msg.sz);
      if (!isFinite(sz)) return;
      c.mapSize = Math.max(0.25, Math.min(4, Math.round(sz * 100) / 100));
      for (const s of sessions.values()) if (s !== c && s.inMap) send(s, { t: "map_size", name: c.name, sz: c.mapSize });
      break;
    }
    case "map_emote":
    case "map_sticker": {
      // emote / sticker in the map: show it to everyone else in the map
      if (!c.inMap) return;
      if (msg.t === "map_sticker") {
        const mm = await muteMsg(c);
        if (mm) return send(c, { t: "friend_msg", msg: mm });
      }
      const now = Date.now();
      if (c.mapFxAt && now - c.mapFxAt < 1200) return; // no spamming
      c.mapFxAt = now;
      const out = { t: msg.t, name: c.name };
      if (msg.t === "map_emote") {
        if (typeof msg.id !== "string" || msg.id.length > 40) return;
        out.id = msg.id;
      } else {
        if (typeof msg.s !== "string" || msg.s.length > 60000) return;
        out.s = msg.s;
      }
      for (const s of sessions.values()) if (s !== c && s.inMap) send(s, out);
      break;
    }
    // ---------- global chat
    case "gchat_join": {
      const lang = chatLang(msg.lang);
      await loadGlobalChat(lang);
      c.inGlobal = true;
      c.chatLang = lang;
      send(c, { t: "gchat_history", lang, msgs: globalChats[lang].slice(-40) });
      break;
    }
    case "gchat_leave":
      c.inGlobal = false;
      break;
    case "gchat_send": {
      const text = String(msg.text || "").replace(/[\r\n]+/g, " ").slice(0, 150).trim();
      const sticker = typeof msg.sticker === "string" && STICKER_RE.test(msg.sticker) && !msg.sticker.includes("..") ? msg.sticker : null;
      if (!text && !sticker) return;
      const mute = await getKV("mutes", c.name.toLowerCase());
      if (mute && (!mute.until || Date.now() < mute.until)) return send(c, { t: "friend_msg", msg: "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "") });
      const gto = await timeoutMsg(c);
      if (gto) return send(c, { t: "friend_msg", msg: gto });
      if (Date.now() - (c.lastG || 0) < 2000) return send(c, { t: "friend_msg", msg: "slow down lol (2 sec)" });
      c.lastG = Date.now();
      const lang = chatLang(msg.lang);
      await loadGlobalChat(lang);
      const st = await getStats(c.name);
      const m = { from: c.name, to: "", text: filterText(text), sticker, at: Date.now(), badge: badgeOf(c.name), owner: isOwnerName(c.name), pfp: pfpOf(st) };
      await addGlobalChat(m, lang);
      for (const s of sessions.values()) if (s.inGlobal && s.chatLang === lang) send(s, { t: "gchat_msg", lang, msg: m });
      break;
    }
    case "admin_gchat_clear": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      for (const lang of CHAT_LANGS) {
        globalChats[lang].length = 0;
        globalLoaded[lang] = true;
        if (DB_URL && DB_TOKEN) await db(["DEL", chatKey(lang)]).catch(() => {});
      }
      for (const s of sessions.values()) if (s.inGlobal) send(s, { t: "gchat_history", lang: s.chatLang, msgs: [] });
      send(c, { t: "admin_done", msg: "global chat cleared" });
      break;
    }
    // ---------- friends
    case "friends_list":
      await sendFriends(c);
      break;
    case "friend_add": {
      const key = String(msg.name || "").toLowerCase();
      if (!key || key === c.name.toLowerCase()) return send(c, { t: "friend_msg", msg: "cant add urself lol" });
      if (!allAccounts.has(key) && !(await getAccount(key))) return send(c, { t: "friend_msg", msg: "theres no account called " + msg.name });
      const list = await getFriends(c.name);
      if (list.includes(key)) return send(c, { t: "friend_msg", msg: displayName(key) + " is already ur friend" });
      if (list.length >= 100) return send(c, { t: "friend_msg", msg: "friends list is full (100)" });
      const target = findSessionByName(key);
      // they already asked me: just be friends
      if ((await getRequests(c.name)).includes(key)) {
        await makeFriends(c.name, key);
        send(c, { t: "friend_msg", msg: "ur friends with " + displayName(key) + " now!" });
        await sendFriends(c);
        await sendRequests(c);
        if (target) {
          send(target, { t: "friend_msg", msg: c.name + " accepted ur friend request!" });
          await sendFriends(target);
        }
        break;
      }
      if ((await getStats(key)).noFR) return send(c, { t: "friend_msg", msg: displayName(key) + " turned off friend requests" });
      if ((await getRequests(key)).length >= 50) return send(c, { t: "friend_msg", msg: displayName(key) + " has too many requests rn" });
      await setRequest(key, c.name, true);
      send(c, { t: "friend_msg", msg: "friend request sent to " + displayName(key) + "!" });
      if (target) {
        send(target, { t: "friend_request", from: c.name });
        await sendFriends(target);
      }
      break;
    }
    case "friend_requests":
      await sendRequests(c);
      break;
    case "friend_accept": {
      const key = String(msg.name || "").toLowerCase();
      if (!(await getRequests(c.name)).includes(key)) return send(c, { t: "friend_msg", msg: "that request is gone" });
      if ((await getFriends(c.name)).length >= 100) return send(c, { t: "friend_msg", msg: "friends list is full (100)" });
      await makeFriends(c.name, key);
      send(c, { t: "friend_msg", msg: "ur friends with " + displayName(key) + " now!" });
      await sendFriends(c);
      await sendRequests(c);
      const target = findSessionByName(key);
      if (target) {
        send(target, { t: "friend_msg", msg: c.name + " accepted ur friend request!" });
        await sendFriends(target);
      }
      break;
    }
    case "friend_decline": {
      await setRequest(c.name, String(msg.name || ""), false);
      send(c, { t: "friend_msg", msg: "declined " + msg.name });
      await sendRequests(c);
      await sendFriends(c);
      break;
    }
    case "friend_remove": {
      // unfriending works both ways
      await setFriend(c.name, String(msg.name || ""), false);
      await setFriend(String(msg.name || ""), c.name, false);
      send(c, { t: "friend_msg", msg: "removed " + msg.name });
      await sendFriends(c);
      break;
    }
    case "invite": {
      const code = String(msg.code || "").toUpperCase();
      const entry = privateRooms.get(code);
      if (!entry || entry.name.toLowerCase() !== c.name.toLowerCase()) return send(c, { t: "error", code: "room", msg: "make a room first" });
      const target = findSessionByName(String(msg.name || ""));
      if (!target) return send(c, { t: "error", code: "room", msg: msg.name + " isnt online rn" });
      if (target.room) return send(c, { t: "error", code: "room", msg: msg.name + " is in a match rn" });
      send(target, { t: "invited", from: c.name, code });
      send(c, { t: "invite_sent", to: target.name });
      break;
    }
    // ---------- chat
    case "chat_send": {
      const toKey = String(msg.to || "").toLowerCase();
      if (!toKey || toKey === c.name.toLowerCase() || !allAccounts.has(toKey)) return send(c, { t: "friend_msg", msg: "cant send to that account" });
      const text = String(msg.text || "").replace(/[\r\n]+/g, " ").slice(0, 200).trim();
      const sticker = typeof msg.sticker === "string" && STICKER_RE.test(msg.sticker) && !msg.sticker.includes("..") ? msg.sticker : null;
      if (!text && !sticker) return;
      const mute = await getKV("mutes", c.name.toLowerCase());
      if (mute && (!mute.until || Date.now() < mute.until)) return send(c, { t: "friend_msg", msg: "ur muted" + (mute.until ? " for " + timeLeft(mute.until) : "") });
      const toMsg = await timeoutMsg(c);
      if (toMsg) return send(c, { t: "friend_msg", msg: toMsg });
      const last = c.lastChat || 0;
      if (Date.now() - last < 600) return send(c, { t: "friend_msg", msg: "slow down lol" });
      c.lastChat = Date.now();
      const m = { from: c.name, to: displayName(toKey), text: filterText(text), sticker, at: Date.now() };
      await chatStore(c.name, toKey, m);
      send(c, { t: "chat_msg", msg: m });
      const target = findSessionByName(toKey);
      if (target) send(target, { t: "chat_msg", msg: m });
      await addUnread(toKey, c.name, 1);
      break;
    }
    case "chat_history": {
      const withKey = String(msg.with || "").toLowerCase();
      if (!withKey) return;
      await addUnread(c.name, withKey, 0); // opened the chat = read
      send(c, { t: "chat_history", with: displayName(withKey), msgs: await chatHistory(c.name, withKey) });
      break;
    }
    case "chat_read":
      await addUnread(c.name, String(msg.with || ""), 0);
      break;
    // ---------- spectating
    case "spectate": {
      const target = findSessionByName(String(msg.name || ""));
      const room = target ? rooms.get(target.room) : null;
      if (!room) return send(c, { t: "spec_end", msg: (msg.name || "they") + " isnt in a match rn" });
      leaveQueue(c);
      leaveRoom(c);
      closeHostedRoom(c);
      for (const r of rooms.values()) r.spectators.delete(c.sid);
      room.spectators.add(c.sid);
      c.spectating = room.id;
      const A = sessions.get(room.a);
      const B = sessions.get(room.b);
      const playing = !!(room.inSong && room.songStart && room.specPick);
      send(c, {
        t: "spec_start",
        a: A ? A.name : "?",
        b: B ? B.name : "?",
        wins: [room.wins[room.a], room.wins[room.b]],
        round: room.round,
        pick: room.specPick || null,
        chars: room.chars ? { a: room.chars[room.a] || null, b: room.chars[room.b] || null } : null,
        customs: room.customs ? { a: room.customs[room.a] || null, b: room.customs[room.b] || null } : null,
        playing,
        elapsed: playing ? Date.now() - room.songStart : 0,
      });
      break;
    }
    case "spectate_stop":
      for (const r of rooms.values()) r.spectators.delete(c.sid);
      c.spectating = null;
      break;
    // ---------- owner announcement
    case "admin_announce": {
      if (!canAdmin(c)) return send(c, { t: "error", msg: "not allowed" });
      const text = String(msg.msg || "").replace(/[\r\n]+/g, " ").slice(0, 120).trim();
      if (!text) return;
      lastAnnounce = { msg: text, id: newId(), at: Date.now() };
      for (const s of sessions.values()) if (!s.kickMsg) send(s, { t: "announce", msg: text, id: lastAnnounce.id });
      console.log(`announcement from ${c.name}: ${text}`);
      send(c, { t: "admin_done", msg: "announced to everyone" });
      break;
    }
    case "bye":
      // the game also says bye when its connection drops (phone app in the background, bad wifi).
      // keep their room so the code still works when they come back (leaving on purpose sends "cancel" first)
      c.hostCode = null;
      removeSession(c);
      break;
    default:
      break;
  }
}

// when each account was last online (owner info)
const lastSeenMap = new Map();
function markSeen(name) {
  const key = String(name).toLowerCase();
  lastSeenMap.set(key, Date.now());
  if (DB_URL && DB_TOKEN) db(["HSET", "seen", key, String(Date.now())]).catch(() => {});
}
async function getSeen(key) {
  if (lastSeenMap.has(key)) return lastSeenMap.get(key);
  if (!DB_URL || !DB_TOKEN) return null;
  try {
    const v = await db(["HGET", "seen", key]);
    return v ? Number(v) : null;
  } catch {
    return null;
  }
}

const MAP_W = 25000; // map picture pixels x10 (lounge + stage room, 2500 x 1200)
const MAP_H = 12000;
function clampMap(v, max) {
  const n = Math.round(Number(v) || 0);
  return Math.max(0, Math.min(max, n));
}
function mapInfo(s) {
  return { name: s.name, x: s.mapX || 0, y: s.mapY || 0, d: s.mapD || "down", m: s.mapM || 0, skin: s.mapSkin || "bf", sz: s.mapSize || 1, ts: s.mapTs || 0, pet: s.mapPet || "none" };
}
// arcade machines in the map (picture pixels: where the players stand)
const ARCADES = { pico: { x: 109, y: 372 }, alien: { x: 255, y: 372 } };
const arcadeWait = { pico: null, alien: null }; // sid waiting for someone
const arcadeRoom = { pico: null, alien: null }; // match being played there
let arcadeLast = "";
function arcadeList() {
  const out = [];
  for (const id of Object.keys(ARCADES)) {
    const room = arcadeRoom[id] ? rooms.get(arcadeRoom[id]) : null;
    if (!room || room.over) arcadeRoom[id] = null;
    const w = arcadeWait[id] ? sessions.get(arcadeWait[id]) : null;
    if (!w || !w.inMap || w.room) arcadeWait[id] = null;
    if (arcadeRoom[id]) {
      const A = sessions.get(room.a);
      const B = sessions.get(room.b);
      out.push({ m: id, s: "play", a: A ? A.name : "?", b: B ? B.name : "?" });
    } else if (arcadeWait[id]) out.push({ m: id, s: "wait", a: w.name });
    else out.push({ m: id, s: "free" });
  }
  return out;
}
function arcadeBroadcast() {
  const list = arcadeList();
  const key = JSON.stringify(list);
  if (key === arcadeLast) return;
  arcadeLast = key;
  for (const s of sessions.values()) if (s.inMap) send(s, { t: "map_arcade", list });
}
setInterval(() => {
  try {
    arcadeBroadcast();
    // players see how many people are watching them
    for (const room of rooms.values()) {
      const n = room.spectators ? room.spectators.size : 0;
      if (room.lastWatch === n) continue;
      room.lastWatch = n;
      for (const sid of [room.a, room.b]) {
        const p = sessions.get(sid);
        if (p) send(p, { t: "watchers", n });
      }
    }
  } catch (e) {
    console.log("arcade tick", e);
  }
}, 2000);

function mapLeave(c) {
  if (!c.inMap) return;
  c.inMap = false;
  for (const k of Object.keys(arcadeWait)) if (arcadeWait[k] === c.sid) arcadeWait[k] = null;
  for (const s of sessions.values()) if (s !== c && s.inMap) send(s, { t: "map_leave", name: c.name });
}

function removeSession(c) {
  if (!sessions.has(c.sid)) return;
  mapLeave(c);
  markSeen(c.name);
  for (const r of rooms.values()) r.spectators.delete(c.sid);
  leaveQueue(c);
  leaveRoom(c);
  closeHostedRoom(c);
  sessions.delete(c.sid);
  broadcastQueueCount();
}

async function onPoll(body) {
  if (shuttingDown) return { msgs: [{ t: "server_down" }] };

  const out = Array.isArray(body.out) ? body.out.slice(0, 50) : [];
  let c = body.sid ? sessions.get(body.sid) : null;

  if (!c) {
    // new player, first message has to be hello
    const hello = out.find((m) => m && m.t === "hello");
    if (!hello) return { error: "bad_session", msgs: [{ t: "error", msg: "session expired" }] };
    if (hello.protocol !== PROTOCOL) return { msgs: [{ t: "error", msg: "ur mod is outdated! get the new version from GameBanana" }] };
    const realName = await checkToken(hello.name, hello.token);
    if (!realName) return { msgs: [{ t: "error", code: "auth", msg: "log in again" }] };
    if (await isBanned(realName)) return { msgs: [{ t: "error", code: "banned", msg: await banMessage(realName.toLowerCase()), appeal: await appealState(realName.toLowerCase()) }] };
    // same account logging in twice: kick the old one
    for (const old of [...sessions.values()])
      if (old.name.toLowerCase() === realName.toLowerCase()) {
        old.hostCode = null; // room stays, the new login can take it back
        leaveQueue(old);
        leaveRoom(old);
        old.kickMsg = "ur account logged in on another device";
      }
    c = { sid: newId(), name: realName, room: null, inbox: [], lastSeen: Date.now(), joined: Date.now(), device: String(hello.device || "").slice(0, 12), tokenHash: sha(hello.token), keyOk: keyMatches(hello.akey) };
    sessions.set(c.sid, c);
    {
      let n = 0;
      for (const s of sessions.values()) if (!s.kickMsg) n++;
      const td = todayStats();
      if (n > td.peak) td.peak = n;
    }
    send(c, { t: "welcome", mapv: MAP_VERSION, name: c.name, online: sessions.size, owner: canAdmin(c), root: canAdmin(c) && isRootOwner(c.name), maintenance: !!serverConfig.maintenance, tokens: await getTokens(c.name.toLowerCase()), chars: await getChars(c.name.toLowerCase()), loads: await getLoads(c.name.toLowerCase()), emotes: await getEmotes(c.name.toLowerCase()), notes: await getNotes(c.name.toLowerCase()), pets: await getPets(c.name.toLowerCase()), frames: Object.assign(await getFrames(c.name.toLowerCase()), { rating: Math.round((await getStats(c.name)).rating) }), fm: await getFM(c.name.toLowerCase()) });
    if (lastAnnounce && Date.now() - lastAnnounce.at < 10 * 60000) send(c, { t: "announce", msg: lastAnnounce.msg, id: lastAnnounce.id });
  }

  c.lastSeen = Date.now();
  if (c.kickMsg) {
    // kicked/banned: tell them once, then they're gone
    const msg = c.kickMsg;
    mapLeave(c);
    sessions.delete(c.sid);
    return { msgs: [{ t: "kicked", msg }] };
  }
  for (const m of out) if (m && m.t !== "hello") await handle(c, m);
  if (!sessions.has(c.sid)) return { msgs: [] }; // said bye

  if (c.endAfter) {
    // changed their name: give them the reply, then they reconnect as the new name
    mapLeave(c);
    sessions.delete(c.sid);
    return { msgs: c.inbox.splice(0), now: Date.now() };
  }
  return { sid: c.sid, msgs: c.inbox.splice(0), now: Date.now() };
}

const server = http.createServer((req, res) => {
  const isPoll = req.url.startsWith("/poll");
  const isAuth = req.url.startsWith("/auth");
  if (req.method === "POST" && (isPoll || isAuth)) {
    let data = "";
    req.setEncoding("utf8");
    req.on("data", (chunk) => {
      data += chunk;
      if (data.length > 65536) req.destroy(); // junk protection
    });
    req.on("end", async () => {
      let body = {};
      try {
        body = JSON.parse(data || "{}");
      } catch {
        body = {};
      }
      const ip = String(req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
      let result;
      try {
        result = isAuth ? await onAuth(body, ip) : await onPoll(body);
      } catch (e) {
        console.log("error:", e.message);
        result = isAuth ? { ok: false, error: "server error, try again" } : { msgs: [] };
      }
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(result));
    });
    return;
  }

  // ---------- custom profile pictures: upload yours, download anyones
  // removed for GameBanana: no buying with real money, no sending / downloading mods between players
  if (["/paypal-ipn", "/kofi-webhook", "/modup", "/modchunk", "/modprep", "/modstatus", "/modfile", "/sc"].some((p) => req.url === p || req.url.startsWith(p + "?") || req.url.startsWith(p + "/"))) {
    res.writeHead(410, { "Content-Type": "text/plain" });
    return res.end("removed");
  }
  if (req.method === "POST" && req.url.startsWith("/pfp")) {
    let data = "";
    req.on("data", (chunk) => {
      data += chunk;
      // pictures: 1 MB as base64 + a bit. gif / webp waiting to be converted: 5 MB
      if (data.length > (req.url.startsWith("/pfpconvert") ? 7100000 : 1500000)) req.destroy();
    });
    req.on("end", async () => {
      const ip = String(req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
      let result;
      try {
        const handler = req.url.startsWith("/pfpconvert") ? onPfpConvert : onPfpUpload;
        result = await handler(JSON.parse(data || "{}") || {}, ip);
      } catch (e) {
        console.log("pfp upload failed:", e.message);
        result = { ok: false, error: "server error, try again" };
      }
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(result));
    });
    return;
  }
  if (req.method === "GET" && req.url.startsWith("/pfp")) {
    const id = new URL(req.url, "http://x").searchParams.get("id") || "";
    getPfpImage(id)
      .catch(() => null)
      .then((data) => {
        res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(data ? { ok: true, data } : { ok: false }));
      });
    return;
  }

  // ---------- mod upload from a player
  if (req.method === "POST" && req.url.startsWith("/modup")) {
    const chunks = [];
    let len = 0;
    req.on("data", (chunk) => {
      len += chunk.length;
      if (len > 8 * 1024 * 1024) return req.destroy();
      chunks.push(chunk);
    });
    req.on("end", () => {
      let body = {};
      try {
        body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
      } catch {}
      let result;
      try {
        result = onModUp(body);
      } catch (e) {
        result = { ok: false, error: "server error: " + e.message };
      }
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(result));
    });
    return;
  }

  if (req.method === "POST" && req.url.startsWith("/modchunk")) {
    const chunks = [];
    let len = 0;
    req.on("data", (chunk) => {
      len += chunk.length;
      if (len > 6 * 1024 * 1024) return req.destroy(); // one chunk max ~4MB of base64
      chunks.push(chunk);
    });
    req.on("end", () => {
      let body = {};
      try {
        body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
      } catch {}
      let result;
      try {
        result = onModChunk(body);
      } catch (e) {
        result = { ok: false, error: "server error: " + e.message };
      }
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify(result));
    });
    return;
  }

  // ---------- appeals: a banned player asks to be unbanned (logged in with their saved login on that device)
  if (req.method === "POST" && req.url.startsWith("/appeal")) {
    let raw = "";
    req.setEncoding("utf8");
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > 5000) req.destroy();
    });
    req.on("end", async () => {
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      try {
        const b = JSON.parse(raw || "{}");
        const realName = await checkToken(String(b.name || ""), String(b.token || ""));
        if (!realName) return res.end(JSON.stringify({ ok: false, msg: "log in again first" }));
        const key = realName.toLowerCase();
        if (!(await isBanned(key))) return res.end(JSON.stringify({ ok: false, msg: "ur not banned" }));
        const old = await getKV("appeals", key);
        if (old && old.state === "pending") return res.end(JSON.stringify({ ok: false, msg: "u already sent an appeal, wait for an answer" }));
        if (old && old.state === "denied" && Date.now() - (old.at || 0) < 3 * 24 * 3600000) return res.end(JSON.stringify({ ok: false, msg: "ur appeal was denied, u can try again in a few days" }));
        const text = String(b.text || "").replace(/[\r\n]+/g, " ").trim().slice(0, 300);
        if (text.length < 5) return res.end(JSON.stringify({ ok: false, msg: "write a bit more" }));
        await setKV("appeals", key, { name: realName, text: filterText(text), at: Date.now(), state: "pending" });
        tellOwners("new ban appeal from " + realName);
        res.end(JSON.stringify({ ok: true, msg: "appeal sent! the owner will look at it" }));
      } catch (e) {
        res.end(JSON.stringify({ ok: false, msg: "something went wrong" }));
      }
    });
    return;
  }

  // ---------- PayPal IPN: PayPal calls this when someone pays with the link from the game
  if (req.method === "POST" && req.url.startsWith("/paypal-ipn")) {
    let raw = "";
    req.setEncoding("utf8");
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > 100000) req.destroy();
    });
    req.on("end", () => {
      res.writeHead(200); // paypal wants an empty 200 right away
      res.end();
      if (PAYPAL_EMAIL) onPaypalIpn(raw).catch((e) => console.log("paypal ipn error:", e.message));
    });
    return;
  }

  // ---------- Ko-fi: they call this when someone pays (form data: data=<json>)
  if (req.method === "POST" && req.url.startsWith("/kofi-webhook")) {
    let raw = "";
    req.setEncoding("utf8");
    req.on("data", (chunk) => {
      raw += chunk;
      if (raw.length > 200000) req.destroy();
    });
    req.on("end", async () => {
      try {
        const d = JSON.parse(new URLSearchParams(raw).get("data") || "{}");
        if (!KOFI_TOKEN || d.verification_token !== KOFI_TOKEN) {
          res.writeHead(401);
          return res.end("bad token");
        }
        await onKofiPaid(d);
      } catch (e) {
        console.log("ko-fi webhook error:", e.message);
      }
      res.writeHead(200);
      res.end("ok");
    });
    return;
  }

  // ---------- customizer: drawn characters / stickers (kept in memory a few hours, players only get them by id)
  if (req.method === "POST" && req.url.startsWith("/cup")) {
    let data = "";
    req.setEncoding("utf8");
    req.on("data", (chunk) => {
      data += chunk;
      if (data.length > 400000) req.destroy();
    });
    req.on("end", () => {
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      let body = null;
      try {
        body = JSON.parse(data || "{}");
      } catch {}
      if (!body || typeof body.pack !== "object" || body.pack === null) return res.end(JSON.stringify({ ok: false }));
      const json = JSON.stringify(body.pack);
      const id = "p" + crypto.createHash("sha1").update(json).digest("hex").slice(0, 16);
      customPacks.delete(id);
      customPacks.set(id, { json, at: Date.now() });
      while (customPacks.size > CUSTOM_MAX) customPacks.delete(customPacks.keys().next().value);
      res.end(JSON.stringify({ ok: true, id }));
    });
    return;
  }
  if (req.method === "GET" && req.url.startsWith("/cget")) {
    const id = String(new URL(req.url, "http://x").searchParams.get("id") || "");
    const p = customPacks.get(id);
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    if (!p || Date.now() - p.at > CUSTOM_TTL_MS) return res.end(JSON.stringify({ ok: false }));
    return res.end('{"ok":true,"pack":' + p.json + "}");
  }

  // ---------- mod packer endpoints
  if (req.method === "POST" && req.url.startsWith("/modprep")) {
    let data = "";
    req.on("data", (chunk) => {
      data += chunk;
      if (data.length > 4096) req.destroy();
    });
    req.on("end", () => {
      let body = {};
      try {
        body = JSON.parse(data || "{}");
      } catch {}
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      if (!allowedModUrl(body.url)) return res.end(JSON.stringify({ ok: false, error: "only GameBanana downloads are allowed" }));
      res.end(JSON.stringify({ ok: true, job: startModJob(body.url, typeof body.name === "string" ? body.name : "") }));
    });
    return;
  }
  if (req.method === "GET" && req.url.startsWith("/modstatus")) {
    const id = new URL(req.url, "http://x").searchParams.get("job");
    const j = modJobs.get(id);
    if (j) j.touched = Date.now();
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(JSON.stringify(j ? { state: j.state, pct: j.pct, msg: j.msg, size: j.size } : { state: "error", msg: "job not found" }));
    return;
  }
  if (req.method === "GET" && req.url.startsWith("/modfile")) {
    const id = new URL(req.url, "http://x").searchParams.get("job");
    const j = modJobs.get(id);
    if (!j || j.state !== "ready" || !fs.existsSync(j.file)) {
      res.writeHead(404);
      return res.end("not ready");
    }
    j.touched = Date.now();
    res.writeHead(200, { "Content-Type": "application/zip", "Content-Length": j.size, "Content-Disposition": 'attachment; filename="mod.zip"' });
    fs.createReadStream(j.file).pipe(res);
    return;
  }

  // iPhone: the game cant open shortcuts:// links itself, so it opens this page and the page opens the Shortcut
  if (req.method === "GET" && req.url.startsWith("/sc")) {
    const job = new URL(req.url, "http://x").searchParams.get("job") || "";
    if (!/^[A-Za-z0-9_.-]{1,140}$/.test(job)) {
      res.writeHead(400);
      return res.end("bad job");
    }
    const host = String(req.headers.host || "");
    const proto = req.headers["x-forwarded-proto"] || (host.startsWith("localhost") || host.startsWith("127.") ? "http" : "https");
    const file = `${proto}://${host}/modfile?job=${encodeURIComponent(job)}`;
    const sc = "shortcuts://run-shortcut?name=" + encodeURIComponent("FNF Online Install") + "&input=text&text=" + encodeURIComponent(file);
    const esc = sc.replace(/&/g, "&amp;").replace(/"/g, "&quot;");
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
    res.end(`<!DOCTYPE html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="0;url=${esc}"><title>FNF Online install</title>
<style>body{font-family:-apple-system,sans-serif;background:#1b1b2f;color:#fff;text-align:center;padding:40px 20px}
a{display:inline-block;margin-top:24px;padding:18px 28px;background:#7c5cff;color:#fff;border-radius:14px;text-decoration:none;font-size:22px;font-weight:700}
p{color:#bbb;font-size:17px}</style></head><body>
<h2>Installing the mod...</h2><p>If Shortcuts didn't open, tap the button. Tap "Open" if iPhone asks.</p>
<a href="${esc}">RUN THE SHORTCUT</a>
<p>No Shortcut yet? <a style="background:#333;font-size:16px;padding:10px 16px" href="https://www.icloud.com/shortcuts/cdbeb3286fbb4c83a82fb8dcd0f135d2">Get it here</a></p>
<script>location.href=${JSON.stringify(sc)};</script></body></html>`);
    return;
  }

  // player count for the online menu
  if (req.method === "GET" && req.url.startsWith("/online")) {
    let online = 0;
    for (const c of sessions.values()) if (!c.kickMsg) online++;
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    const ann = lastAnnounce && Date.now() - lastAnnounce.at < 10 * 60000 ? lastAnnounce : null;
    res.end(
      JSON.stringify({
        online,
        searching: queue.length,
        matches: rooms.size,
        announce: ann ? ann.msg : null,
        announceId: ann ? ann.id : null,
        maintenance: !!serverConfig.maintenance,
        news: serverConfig.news,
      })
    );
    return;
  }

  // top 10 + ur own rank
  if (req.method === "GET" && req.url.startsWith("/leaderboard")) {
    const me = new URL(req.url, "http://x").searchParams.get("me") || "";
    leaderboard(me)
      .then((data) => {
        res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
        res.end(JSON.stringify(data));
      })
      .catch(() => {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ top: [], me: null }));
      });
    return;
  }

  // anything else: simple status page, handy to check in a browser
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(`FNF Online server is running. players online: ${sessions.size}, in queue: ${queue.length}, matches: ${rooms.size}, accounts saved: ${DB_URL && DB_TOKEN ? "yes" : "NO (database not set)"}\n`);
});

// players who stopped polling (closed the game, lost wifi) get removed
setInterval(() => {
  const now = Date.now();
  for (const c of [...sessions.values()]) {
    const limit = c.hostCode && !c.kickMsg ? HOST_TIMEOUT_MS : SESSION_TIMEOUT_MS;
    if (now - c.lastSeen > limit) {
      c.hostCode = null; // dont delete the room, they might come back
      removeSession(c);
    }
  }
  for (const [code, r] of privateRooms) {
    const hostOn = findSessionByName(r.name);
    if (now - r.made > ROOM_LIFE_MS && !(hostOn && hostOn.hostCode === code)) privateRooms.delete(code);
  }
}, 5000);

loadAllAccounts();
loadAdmins();
loadConfig();

server.listen(PORT, () => {
  console.log(`fnf online server on port ${PORT}`);
  console.log("");
  console.log(`same pc:   http://127.0.0.1:${PORT}`);
  const nets = require("os").networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const n of nets[name] || []) {
      if (n.family === "IPv4" && !n.internal) console.log(`same wifi (${name}): http://${n.address}:${PORT}`);
    }
  }
  console.log("");
});

server.on("error", (e) => {
  if (e.code === "EADDRINUSE") {
    console.log(`port ${PORT} is already being used. another server window is probably still open, close it first.`);
  } else {
    console.log("server error:", e.message);
  }
  process.exitCode = 1;
});

// closing the window / ctrl+c / host restarting: tell players for a few seconds, then stop
function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log("shutting down, telling players...");
  setTimeout(() => process.exit(0), 3000);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
process.on("SIGHUP", shutdown);
if (process.platform === "win32") process.on("SIGBREAK", shutdown);
