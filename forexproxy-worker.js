/* ForexHub data + AI proxy — Cloudflare Worker
   v12.0 13.10.26 (Amendments 20): daily system check — cron (weekdays 07:40 AEST) + GET /syscheck,
     POST /syscheck/run; Saturday briefing uses the full Fri 07:00→Sat 07:00 session, not a 15-min stub.
   v11.9 13.10.26: claude-sonnet-5 calls send thinking:{type:"disabled"} — default thinking was
     eating the whole max_tokens on big Ask IQ / scanner prompts, leaving an empty reply.
   v11.8 17.9.26: GET /setups is held in the edge cache for 60 s (SETUPS_CACHE_S) so
     31 polling bots share ONE set of KV reads a minute instead of 3 reads each per poll
     (~67k reads/day → ~4k; the free KV tier is 100k/day and was exceeded 17 Sep).
     Writes (POST /setups, /tv-hook) purge the cache so a new setup shows within a poll.
   v11.7 16.9.26: /briefing — when the market is shut the last 7am→7am session is reported as the previous day (marketClosed, lastBarAt); no "session so far" or gap until it reopens.
   v11.6 15.9.26: POST /tv-hook — TradingView alert webhooks become feed setups
     (src "tv"), stored apart from the site's basket; GET /setups merges them.
     Needs a new secret binding FH_TV_KEY (the webhook password in the URL).
   v11.3 8.9.26: /setups feed for the MT5 EA and cTrader cBot (v15).
   v11.2 8.9.26: 12-hour cache for the v14 IQ event outlooks (iq:o: keys).
   v11.1 8.9.26: /strength 1Y figure tolerates Yahoo's slightly-short 1y window.
   v11.0 8.9.26 (new features 19.8.26 #1, 28.8.26 #1 & #2):
     • GET /tech — RSI, SMA 9/20/50/100/200, EMA 20/50, MACD, stochastic, CCI,
       SuperTrend and TradingView-style MA / oscillator / overall ratings per pair
       per timeframe (15m, 1h, 4h built from 60m bars, 1d, 1w). Feeds the
       Watchlist technicals table.
     • GET /strength — equal-weight currency-strength baskets for the eight
       majors from the 28-pair watchlist, plus the real DXY, with 1W…1Y
       performance and the same technicals. Feeds the Indices tab.
   v10.0 26.8.26 (amendments 19.8.26):
     • /briefing and /price now measure on 15-minute bars (60m fallback). Yahoo's
       hourly bars under-report a session's true high/low, which is why the
       briefing's "117p rng" read far below the range on the chart.
     • Every window figure now ships the evidence that produced it — the two
       prices used, their AEST timestamps and the bar count — so a number that
       disagrees with the broker chart can be attributed instead of argued about.
     • The 4H trend figure is chosen by TIMESTAMP, not by counting 48 bars back.
       Counting bars walked across the weekend on a Monday morning and reported
       "4H" figures that actually spanned Friday.
   v9.0 19.8.26: cost + abuse hardening, calendar failover.
     • /api is no longer an open Anthropic relay: it requires the app key AND an
       allow-listed Origin, and it stops dead at a hard daily budget.
     • AI replies are cached in KV, so the same prompt is billed once per period
       across every device and browser instead of once per localStorage.
     • The calendar keeps its last-known-good copy in KV (global, unlike the edge
       Cache API which is per-colo) and backs off when Forex Factory rate-limits.
   Bindings required: ANTHROPIC_API_KEY (secret), FH_APP_KEY (secret), FH_KV (KV). 12.11 adds FH_POS_KEY (secret) for /positions.  */

const WORKER_VERSION = "12.11";   // 18 Dec 2026 — /positions: open trades reported by FxHub Trader 2.15 (MT5 + cTrader) for the site's Open risk panel; own secret FH_POS_KEY. 12.10: 17 Dec 2026 — /api takes up to 4 pictures (body.images) for Trade idea review. 12.9.2: 5 Dec 2026 — GET /news for FxHub Trader 2.13 News mode (cTrader). 12.9.1:   // 4 Dec 2026 — GET /linked: linked-events history (claims/ADP/JOLTS → NFP, jobs reports, PPI → CPI) with actual vs forecast and measured moves
// prev: "12.7";   // 1 Dec 2026 — /price adds t1h (last-hour move) for the v36 strength meter; same Yahoo calls, no extra cost
// prev: "12.6";   // 18 Nov 2026 — /price adds t24 (rolling last-24h move) for the top-down scanner; same Yahoo calls, no extra cost
const SETUPS_CACHE_S = 60;
const SETUP_MAX_H = 4;    // 12.5 (22 Oct 2026, was 12) — a morning setup must not fill in a different afternoon market
/* Edge-cache key for GET /setups — the app key is stripped so the secret never forms part of a cache key. */
const setupsCacheKey = function (url) { return new Request(url.origin + "/setups?cache=1", { method: "GET" }); };
const YF_HOSTS = ["https://query1.finance.yahoo.com", "https://query2.finance.yahoo.com"];
const UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36";
const NY_HOUR_FMT = new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", hour: "numeric", hourCycle: "h23" });
const nyHour = function (t) { return Number(NY_HOUR_FMT.format(new Date(t * 1000))); };
const NY_DATE_FMT = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit" });
const sleep = function (ms) { return new Promise(function (r) { setTimeout(r, ms); }); };

/* Only these origins may use the app. Anything else gets no CORS grant, so a
   third-party page cannot spend the Anthropic key from a visitor's browser. */
const ALLOWED_ORIGINS = [
  "https://jlivo-ovilj.github.io",
  "http://localhost:8000",
  "http://127.0.0.1:8000"
];

/* Hard ceilings. Nothing here can be raised by the client — the point is that a
   leaked app key costs a known, small amount rather than an open-ended bill. */
const BUDGET = {
  calls: 150,        // Anthropic requests per Brisbane day (cache hits are free)
  searches: 25,      // web-search-enabled requests per day (these are the pricey ones)
  inTokens: 600000,  // cumulative input tokens per day
  outTokens: 120000, // cumulative output tokens per day
  ipCallsPerHour: 45,
  maxPromptChars: 24000,
  maxImageBytes: 1400000 // ~1.4MB of base64 ≈ a full-page screenshot; bigger is refused
};

/* How long a cached AI reply stays valid, by cache-key prefix. Mirrors how often
   each panel is actually worth refreshing, so repeat views are free. */
const AI_TTL = [
  ["scan:", 1800],        // trade scanner — 30 min
  ["pullback:", 3600],
  ["d:", 43200],          // daily analysis — half a day
  ["4h:", 14400],
  ["w:", 259200],         // weekly outlook — 3 days
  ["sent:", 86400],
  ["cal-ai:", 21600],
  ["brief-news2:", 21600],
  ["iq:o:", 43200]         // v14 event outlook — stable until the event lands
];
const ttlFor = function (key) {
  for (let i = 0; i < AI_TTL.length; i++) if (key.indexOf(AI_TTL[i][0]) === 0) return AI_TTL[i][1];
  return 10800;
};

const brisbaneDay = function () {
  return new Date(Date.now() + 10 * 3600 * 1000).toISOString().slice(0, 10);
};
const brisbaneHour = function () {
  return new Date(Date.now() + 10 * 3600 * 1000).toISOString().slice(0, 13);
};
async function sha256(str) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(str));
  return Array.from(new Uint8Array(buf)).map(function (b) { return b.toString(16).padStart(2, "0"); }).join("").slice(0, 40);
}

async function yChart(sym, range, interval, ttl) {
  const q = "/v8/finance/chart/" + sym + "?interval=" + interval + "&range=" + range;
  const opts = { headers: { "User-Agent": UA, "Accept": "application/json" }, cf: { cacheTtl: ttl, cacheEverything: true } };
  for (let attempt = 0; attempt < 2; attempt++) {
    for (let h = 0; h < YF_HOSTS.length; h++) {
      try {
        const r = await fetch(YF_HOSTS[h] + q, opts);
        if (r.ok) {
          const j = await r.json();
          if (j && j.chart && j.chart.result && j.chart.result[0]) return j;
        }
      } catch (e) { /* try the next host */ }
    }
    if (attempt === 0) await sleep(220);
  }
  return null;
}

const pipOf = function (p) { return p.indexOf("JPY") > -1 ? 0.01 : (p.indexOf("XAU") > -1 ? 0.1 : 0.0001); };
const r1 = function (x) { return x == null ? null : Number(x.toFixed(1)); };
const pctOf = function (now, ref) { return (ref == null || !ref) ? null : Number(((now - ref) / ref * 100).toFixed(2)); };

function series(d) {
  const res0 = d && d.chart && d.chart.result && d.chart.result[0];
  if (!res0) return { meta: {}, bars: [] };
  const q = (res0.indicators && res0.indicators.quote && res0.indicators.quote[0]) || {};
  const closes = q.close || [], ts = res0.timestamp || [], bars = [];
  for (let i = 0; i < closes.length; i++) {
    if (closes[i] != null) bars.push({
      t: ts[i] || 0,
      h: q.high && q.high[i] != null ? q.high[i] : closes[i],
      l: q.low && q.low[i] != null ? q.low[i] : closes[i],
      o: q.open && q.open[i] != null ? q.open[i] : closes[i],
      c: closes[i]
    });
  }
  return { meta: res0.meta || {}, bars: bars };
}

/* ── Amendment 19.8.26 (briefing accuracy) ────────────────────────────────────
   Yahoo's 60-minute FX bars smooth away intraday extremes: a session that ran
   165 pips on the broker chart measured 117 on hourly bars because the true high
   and low sat inside a bar whose own high/low Yahoo had already rounded off.
   Intraday work therefore asks for 15-minute bars first and only falls back to
   60m when the finer series is unavailable. `iv` travels with the response so
   the UI can say which resolution produced a figure. */
async function intraBars(sym, ttl) {
  const tries = [["5d", "15m"], ["5d", "30m"], ["5d", "60m"]];
  for (let i = 0; i < tries.length; i++) {
    const d = await yChart(sym, tries[i][0], tries[i][1], ttl);
    const s = series(d);
    if (s.bars.length > 30) { s.iv = tries[i][1]; return s; }
  }
  return { meta: {}, bars: [], iv: null };
}

const AEST_FMT = new Intl.DateTimeFormat("en-AU", {
  timeZone: "Australia/Brisbane", weekday: "short", day: "2-digit", month: "short",
  hour: "2-digit", minute: "2-digit", hourCycle: "h23"
});
const aestStamp = function (t) { return t ? AEST_FMT.format(new Date(t * 1000)) + " AEST" : null; };

/* Index of every bar that opens a new trading day, i.e. the first bar at or after
   the 17:00 New York rollover (= 07:00 Brisbane, DST-correct in both directions
   because it is derived from the New York clock rather than a fixed offset). */
function rolloverIdx(bars) {
  const out = [];
  for (let z = 1; z < bars.length; z++) {
    if (nyHour(bars[z].t) === 17 && nyHour(bars[z - 1].t) !== 17) out.push(z);
  }
  return out;
}

/* The reference bar 'mins' minutes before the last bar, chosen by TIMESTAMP.
   Returns null when the only candidate sits on the far side of a market break
   (weekend or holiday) — a "4H" figure that silently spans a 65-hour weekend is
   worse than no figure, so the caller is told it could not be measured. */
function barBack(bars, mins) {
  if (!bars.length) return null;
  const lastT = bars[bars.length - 1].t, want = lastT - mins * 60;
  let ref = null;
  for (let i = bars.length - 1; i >= 0; i--) { if (bars[i].t <= want) { ref = bars[i]; break; } }
  if (!ref) return null;
  /* How much wall-clock the window actually covers. Allow 50% slack for thin
     periods; beyond that the window has jumped a session break. */
  const span = lastT - ref.t;
  if (span > mins * 60 * 1.5) return { bar: ref, spansBreak: true, spanMin: Math.round(span / 60) };
  return { bar: ref, spansBreak: false, spanMin: Math.round(span / 60) };
}

/* ── Calendar failover source ──────────────────────────────────────────────────
   Forex Factory rate-limits Cloudflare's shared egress addresses almost permanently
   (its own limit is ~2 weekly-file pulls per 5 min per IP), so the worker frequently
   cannot reach it even when the feed is perfectly healthy from a home connection.
   TradingView's public economic-calendar endpoint has no such restriction, so it is
   mapped into the same row shape the app already renders. Same events, same times —
   only the impact wording differs, which the mapper normalises. */
const TV_CCY = { US: "USD", EU: "EUR", DE: "EUR", FR: "EUR", IT: "EUR", ES: "EUR", GB: "GBP", JP: "JPY", AU: "AUD", NZ: "NZD", CA: "CAD", CH: "CHF", CN: "CNY" };
const TV_COUNTRIES = "US,EU,GB,JP,AU,NZ,CA,CH,CN,DE,FR,IT,ES";

/* Forex Factory weeks run Sunday→Saturday. Return the UTC bounds for a week label. */
function weekBounds(which) {
  const now = new Date();
  const sunday = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - now.getUTCDay()));
  const shift = which === "nextweek" ? 7 : (which === "lastweek" ? -7 : 0);
  let from = new Date(sunday.getTime() + shift * 86400000);
  let days = 7;
  if (which === "today") { from = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate())); days = 1; }
  else if (which === "tomorrow") { from = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() + 1)); days = 1; }
  else if (which === "thismonth") { from = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1)); days = 32; }
  else if (which === "nextmonth") { from = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() + 1, 1)); days = 32; }
  return { from: from.toISOString(), to: new Date(from.getTime() + days * 86400000).toISOString() };
}

async function tvCalendar(which) {
  const b = weekBounds(which);
  const src = "https://economic-calendar.tradingview.com/events?from=" + b.from + "&to=" + b.to + "&countries=" + TV_COUNTRIES;
  const r = await fetch(src, {
    headers: { "User-Agent": UA, "Accept": "application/json", "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/" },
    cf: { cacheEverything: true, cacheTtlByStatus: { "200-299": 900, "400-599": 0 } }
  });
  if (!r.ok) throw new Error("fallback HTTP " + r.status);
  const d = await r.json();
  const rows = (d && Array.isArray(d.result)) ? d.result : [];
  const out = [];
  for (let i = 0; i < rows.length; i++) {
    const e = rows[i];
    const ccy = TV_CCY[String(e.country || "").toUpperCase()];
    if (!ccy || !e.title || !e.date) continue;
    const imp = e.importance >= 1 ? "High" : (e.importance === 0 ? "Medium" : "Low");
    const num = function (v) { return (v === null || v === undefined || v === "") ? "" : String(v); };
    out.push({
      title: String(e.title) + (e.period ? " (" + e.period + ")" : ""),
      country: ccy,
      date: e.date,
      impact: imp,
      forecast: num(e.forecast),
      previous: num(e.previous),
      actual: num(e.actual)
    });
  }
  out.sort(function (a, b2) { return new Date(a.date) - new Date(b2.date); });
  return out;
}

/* ── 12.9 — linked-events history helpers ─────────────────────────────────── */
const LINK_FAMILIES = [
  { id: "us-jobs", ccy: "USD", label: "US jobs: weekly claims / ADP / JOLTS → Non-Farm Payrolls",
    leads: [/jobless claims|unemployment claims|initial claims/i, /\badp\b(?!.*weekly)/i, /jolts/i],
    main: /non.?farm (payrolls|employment change)/i, with: [/^unemployment rate/i, /average hourly earnings mom/i] },
  { id: "us-cpi", ccy: "USD", label: "US inflation: PPI → CPI",
    leads: [/^(ppi|producer price index) m(om|\/m)/i], main: /^(inflation rate|cpi|consumer price index) m(om|\/m)/i, with: [/core (inflation rate|cpi) m(om|\/m)/i] },
  { id: "au-jobs", ccy: "AUD", label: "Australian jobs report", leads: [], main: /employment change/i, with: [/^unemployment rate/i, /participation/i] },
  { id: "ca-jobs", ccy: "CAD", label: "Canadian jobs report", leads: [], main: /employment change/i, with: [/^unemployment rate/i] },
  { id: "nz-jobs", ccy: "NZD", label: "NZ jobs report", leads: [], main: /employment change/i, with: [/^unemployment rate/i] },
  { id: "gb-jobs", ccy: "GBP", label: "UK jobs report", leads: [], main: /claimant count change/i, with: [/^unemployment rate/i, /average earnings/i] }
];
const LINK_COUNTRY = { USD: "US", EUR: "EU", GBP: "GB", JPY: "JP", AUD: "AU", NZD: "NZ", CAD: "CA", CHF: "CH" };
const LINK_PAIRS = { USD: ["EURUSD", "USDJPY"], EUR: ["EURUSD", "EURJPY"], GBP: ["GBPUSD", "EURGBP"], JPY: ["USDJPY", "EURJPY"], AUD: ["AUDUSD", "AUDJPY"], NZD: ["NZDUSD", "AUDNZD"], CAD: ["USDCAD", "CADJPY"], CHF: ["USDCHF", "EURCHF"] };
const LOWER_BETTER = /unemployment|claims|jobless|claimant/i;

function linkNum(v) { if (v === null || v === undefined || v === "") return null; const n = Number(v); return isFinite(n) ? n : null; }
/* better / worse / inline for the CURRENCY. In line = within 1.5% of the forecast,
   or within 0.05 for figures that are already percentages (rates, % m/m). */
function linkSurprise(title, actual, forecast, unit) {
  const a = linkNum(actual), f = linkNum(forecast);
  if (a == null) return "pending";
  if (f == null) return "noforecast";
  const d = a - f;
  const pctField = unit === "%" || Math.abs(f) < 20;
  const inline = pctField ? Math.abs(d) <= 0.05 + 1e-9 : Math.abs(d) <= Math.abs(f) * 0.015;
  if (inline) return "inline";
  const up = d > 0;
  return (LOWER_BETTER.test(title) ? !up : up) ? "better" : "worse";
}
async function linkCalendar(country, fromMs, toMs) {
  const rows = [];
  for (let s = fromMs; s < toMs; s += 31 * 86400000) {
    const e = Math.min(toMs, s + 31 * 86400000);
    const src = "https://economic-calendar.tradingview.com/events?from=" + new Date(s).toISOString() + "&to=" + new Date(e).toISOString() + "&countries=" + country;
    const r = await fetch(src, { headers: { "User-Agent": UA, "Accept": "application/json", "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/" },
      cf: { cacheEverything: true, cacheTtlByStatus: { "200-299": 3600, "400-599": 0 } } });
    if (!r.ok) throw new Error("calendar HTTP " + r.status);
    const d = await r.json();
    (d && Array.isArray(d.result) ? d.result : []).forEach(function (x) { if (x && x.title && x.date) rows.push(x); });
  }
  const seen = {};
  return rows.filter(function (x) { const k = x.title + "|" + x.date; if (seen[k]) return false; seen[k] = 1; return true; })
    .sort(function (a, b) { return new Date(a.date) - new Date(b.date); });
}
function linkRow(e) {
  return { title: String(e.title), period: e.period || "", date: e.date, at: Math.floor(new Date(e.date).getTime() / 1000), aest: aestStamp(Math.floor(new Date(e.date).getTime() / 1000)),
    actual: linkNum(e.actual), forecast: linkNum(e.forecast), previous: linkNum(e.previous), unit: e.unit || "", scale: e.scale || "",
    surprise: linkSurprise(e.title, e.actual, e.forecast, e.unit) };
}
/* Measured move for one release on one pair, in pips AND in currency terms
   (+ = the event currency rose). Uses the bars cache passed in. */
function linkMove(bars, at, pair, ccy) {
  if (!bars || !bars.list.length) return null;
  const b = bars.list, step = bars.step, pip = pipOf(pair);
  let pre = null;
  for (let i = 0; i < b.length; i++) { if (b[i].t + step <= at) pre = b[i]; else break; }
  if (!pre || at - (pre.t + step) > 3 * 3600) return null;
  const closeBy = function (T) { let v = null; for (let i = 0; i < b.length; i++) { if (b[i].t + step <= T && b[i].t + step > at) v = b[i].c; else if (b[i].t + step > T) break; } return v; };
  const sign = pair.indexOf(ccy) === 0 ? 1 : -1;
  const pp = function (v) { return v == null ? null : r1((v - pre.c) / pip); };
  let hi = pre.c, lo = pre.c;
  b.forEach(function (x) { if (x.t >= at - step + 1 && x.t < at + 3600) { hi = Math.max(hi, x.h); lo = Math.min(lo, x.l); } });
  const h1 = pp(closeBy(at + 3600)), h4 = pp(closeBy(at + 4 * 3600));
  const m15 = step === 900 ? pp(closeBy(at + 900)) : null;
  return { pre: pre.c, m15: m15, c15: m15 == null ? null : r1(m15 * sign), h1: h1, h4: h4, up: pp(hi), down: pp(lo), ccy1: h1 == null ? null : r1(h1 * sign), ccy4: h4 == null ? null : r1(h4 * sign), res: step === 900 ? "15m" : "1h" };
}
async function linkBars(pair, oldestAt) {
  const nowS = Math.floor(Date.now() / 1000);
  const out = { m15: null, h1: null };
  const s15 = series(await yChart(pair + "=X", "60d", "15m", 1800));
  out.m15 = { step: 900, list: s15.bars, from: s15.bars.length ? s15.bars[0].t : nowS };
  if (oldestAt < out.m15.from + 3600) {
    const s60 = series(await yChart(pair + "=X", oldestAt < nowS - 170 * 86400 ? "1y" : "6mo", "60m", 3600));
    out.h1 = { step: 3600, list: s60.bars };
  }
  return out;
}
function linkMoves(cache, pairs, at, ccy) {
  const m = {};
  pairs.forEach(function (p) {
    const c = cache[p]; if (!c) return;
    const use = (c.m15 && c.m15.list.length && at - 900 >= c.m15.from) ? c.m15 : c.h1;
    const v = linkMove(use, at, p, ccy);
    if (v) m[p] = v;
  });
  return m;
}
async function linkedHistory(ccy, q, months, wantPairs) {
  const country = LINK_COUNTRY[ccy];
  if (!country) return { error: "no calendar history for " + ccy };
  const nowMs = Date.now();
  const fromMs = nowMs - months * 31 * 86400000, toMs = nowMs + 12 * 86400000;
  const fam = LINK_FAMILIES.find(function (f) { return f.ccy === ccy && (f.main.test(q) || f.leads.some(function (r) { return r.test(q); })); }) || null;
  const cal = await linkCalendar(country, fromMs, toMs);
  const pairs = (wantPairs && wantPairs.length ? wantPairs.filter(function (p) { return p.indexOf(ccy) > -1; }) : (LINK_PAIRS[ccy] || [])).slice(0, 7);
  if (!pairs.length) return { error: "no pairs containing " + ccy };
  let leadRe = null, mode = "self", rows = [];
  if (fam) {
    leadRe = fam.leads.find(function (r) { return r.test(q); }) || null;
    mode = leadRe ? "linked" : "bundle";
    const mains = cal.filter(function (e) { return fam.main.test(e.title) && !/weekly|4.?week|average|private|revision|benchmark|government|manufacturing|full.?time|part.?time/i.test(e.title); });
    mains.forEach(function (mn) {
      const t = new Date(mn.date).getTime();
      const comp = cal.filter(function (e) { return e !== mn && Math.abs(new Date(e.date).getTime() - t) < 60000 && fam.with.some(function (r) { return r.test(e.title); }); });
      let lead = null;
      if (leadRe) {
        const cands = cal.filter(function (e) { const et = new Date(e.date).getTime(); return leadRe.test(e.title) && !/continuing|4.?week|weekly/i.test(e.title) && et < t - 60000 && et > t - 10 * 86400000; });
        lead = cands.length ? cands[cands.length - 1] : null;
      }
      rows.push({ lead: lead ? linkRow(lead) : null, main: linkRow(mn), with: comp.map(linkRow) });
    });
  } else {
    const ql = q.toLowerCase().replace(/\(.*?\)/g, "").replace(/[^a-z0-9 ]+/g, " ").trim();
    const words = ql.split(/\s+/).filter(function (w) { return w.length > 2 && !/^(the|and|for|mom|yoy)$/.test(w); });
    const score = function (t) { const tl = t.toLowerCase(); return words.filter(function (w) { return tl.indexOf(w) > -1; }).length; };
    let best = 0, title = null;
    cal.forEach(function (e) { const s = score(e.title); if (s > best) { best = s; title = e.title; } });
    if (!title || best < Math.min(2, words.length)) return { error: "couldn't find past releases of \"" + q + "\" on the " + ccy + " calendar" };
    cal.filter(function (e) { return e.title === title; }).forEach(function (e) { rows.push({ lead: null, main: linkRow(e), with: [] }); });
  }
  if (!rows.length) return { error: "no past releases found" };
  /* Track record (John 3 Dec): every past release of the series he picked — for a
     lead event (weekly claims) that is all of its releases, not just the week before NFP. */
  let track = [];
  if (mode === "linked") track = cal.filter(function (e) { return leadRe.test(e.title) && !/continuing|4.?week|weekly/i.test(e.title); }).map(function (e) { return { main: linkRow(e) }; });
  else track = rows.map(function (r) { return { main: r.main }; });
  const nowS = Math.floor(nowMs / 1000);
  const past = rows.filter(function (r) { return r.main.at < nowS; });
  const oldest = Math.min.apply(null, rows.map(function (r) { return r.lead ? r.lead.at : r.main.at; }).concat(track.map(function (r) { return r.main.at; })));
  const cache = {};
  await Promise.all(pairs.map(async function (p) { try { cache[p] = await linkBars(p, oldest); } catch (e) { cache[p] = null; } }));
  rows.forEach(function (r) {
    if (r.lead && r.lead.at < nowS - 300) r.lead.moves = linkMoves(cache, pairs, r.lead.at, ccy);
    if (r.main.at < nowS - 300) r.main.moves = linkMoves(cache, pairs, r.main.at, ccy);
  });
  track.forEach(function (r) { if (!r.main.moves && r.main.at < nowS - 300) r.main.moves = linkMoves(cache, pairs, r.main.at, ccy); });
  const trackPast = track.filter(function (r) { return r.main.at < nowS - 300; }).map(function (r) { return r.main; });
  const trackNext = track.filter(function (r) { return r.main.at >= nowS - 300; }).map(function (r) { return r.main; })[0] || null;
  const next = rows.filter(function (r) { return r.main.at >= nowS - 300; })[0] || null;
  return { ccy: ccy, q: q, family: fam ? { id: fam.id, label: fam.label } : null, mode: mode, pairs: pairs, months: months,
    rows: past.slice(-months - 1), next: next, track: trackPast, trackNext: trackNext, src: "TradingView calendar · Yahoo prices (15m bars < 58 days, 1h bars older)", ts: new Date().toISOString(), version: WORKER_VERSION };
}

/* Pull the first complete JSON object/array out of a model reply, tolerating
```json fences and any narration before or after it. Returns null if nothing
   parses — callers treat null as "fall back", never as empty data. */
function extractJson(raw) {
  if (!raw) return null;
  let s = String(raw);
  const fence = s.match(/```(?:json)?\s*([\s\S]*?)```/i);
  if (fence) { try { return JSON.parse(fence[1].trim()); } catch (e) { s = fence[1]; } }
  try { return JSON.parse(s.trim()); } catch (e) { /* scan for an embedded value */ }
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (ch !== "{" && ch !== "[") continue;
    const close = ch === "{" ? "}" : "]";
    let depth = 0, inStr = false, esc = false;
    for (let k = i; k < s.length; k++) {
      const c = s[k];
      if (esc) { esc = false; continue; }
      if (c === "\\") { esc = true; continue; }
      if (c === '"') { inStr = !inStr; continue; }
      if (inStr) continue;
      if (c === ch) depth++;
      else if (c === close) {
        depth--;
        if (depth === 0) {
          try { return JSON.parse(s.slice(i, k + 1)); } catch (e) { break; }
        }
      }
    }
  }
  return null;
}

/* ── v11.0 (New features 19.8.26 #1 + 28.8.26 #1/#2) — TECHNICAL INDICATORS ─────
   One indicator library serves three panels: the Watchlist technicals table, the
   currency heat map and the currency-strength matrix. Everything is computed
   from Yahoo bars inside the worker so the browser never has to download 28
   price histories, and every figure travels with the bar count it was measured
   on so a thin series is labelled rather than trusted.

   Bars are {t,o,h,l,c}. All functions tolerate short series and return null
   where the maths cannot be done, rather than a made-up number. */
function sma(c, n, i) { // simple MA ending at index i (default last)
  if (i == null) i = c.length - 1;
  if (i + 1 < n) return null;
  let s = 0; for (let k = i - n + 1; k <= i; k++) s += c[k];
  return s / n;
}
function emaSeries(c, n) {
  const out = new Array(c.length).fill(null);
  if (c.length < n) return out;
  let s = 0; for (let k = 0; k < n; k++) s += c[k];
  out[n - 1] = s / n;
  const a = 2 / (n + 1);
  for (let k = n; k < c.length; k++) out[k] = c[k] * a + out[k - 1] * (1 - a);
  return out;
}
function rsi(c, n) { // Wilder RSI
  n = n || 14;
  if (c.length < n + 1) return null;
  let g = 0, l = 0;
  for (let k = 1; k <= n; k++) { const d = c[k] - c[k - 1]; if (d > 0) g += d; else l -= d; }
  g /= n; l /= n;
  for (let k = n + 1; k < c.length; k++) {
    const d = c[k] - c[k - 1];
    g = (g * (n - 1) + (d > 0 ? d : 0)) / n;
    l = (l * (n - 1) + (d < 0 ? -d : 0)) / n;
  }
  if (l === 0) return 100;
  return 100 - 100 / (1 + g / l);
}
function macd(c) { // 12/26/9
  const f = emaSeries(c, 12), s = emaSeries(c, 26);
  const line = c.map(function (_, i) { return (f[i] != null && s[i] != null) ? f[i] - s[i] : null; });
  const start = line.findIndex(function (v) { return v != null; });
  if (start < 0 || c.length - start < 9) return null;
  const sig = emaSeries(line.slice(start), 9);
  const i = c.length - 1, si = sig[sig.length - 1];
  if (si == null) return null;
  return { line: line[i], signal: si, hist: line[i] - si, prevHist: (sig.length > 1 && sig[sig.length - 2] != null) ? line[i - 1] - sig[sig.length - 2] : null };
}
function stoch(bars, n, dN) { // %K(n) smoothed 3, %D(dN)
  n = n || 14; dN = dN || 3;
  if (bars.length < n + 5) return null;
  const raw = [];
  for (let i = n - 1; i < bars.length; i++) {
    let hi = -Infinity, lo = Infinity;
    for (let k = i - n + 1; k <= i; k++) { if (bars[k].h > hi) hi = bars[k].h; if (bars[k].l < lo) lo = bars[k].l; }
    raw.push(hi === lo ? 50 : (bars[i].c - lo) / (hi - lo) * 100);
  }
  const kS = []; for (let i = 2; i < raw.length; i++) kS.push((raw[i] + raw[i - 1] + raw[i - 2]) / 3);
  if (kS.length < dN) return null;
  let d = 0; for (let i = kS.length - dN; i < kS.length; i++) d += kS[i];
  return { k: kS[kS.length - 1], d: d / dN };
}
function cci(bars, n) {
  n = n || 20;
  if (bars.length < n) return null;
  const tp = bars.map(function (b) { return (b.h + b.l + b.c) / 3; });
  const i = tp.length - 1;
  let m = 0; for (let k = i - n + 1; k <= i; k++) m += tp[k]; m /= n;
  let md = 0; for (let k = i - n + 1; k <= i; k++) md += Math.abs(tp[k] - m); md /= n;
  return md === 0 ? 0 : (tp[i] - m) / (0.015 * md);
}
function atrSeries(bars, n) { // Wilder ATR
  n = n || 14;
  const out = new Array(bars.length).fill(null);
  if (bars.length < n + 1) return out;
  const tr = bars.map(function (b, i) {
    if (i === 0) return b.h - b.l;
    const pc = bars[i - 1].c;
    return Math.max(b.h - b.l, Math.abs(b.h - pc), Math.abs(b.l - pc));
  });
  let a = 0; for (let k = 1; k <= n; k++) a += tr[k]; a /= n;
  out[n] = a;
  for (let k = n + 1; k < bars.length; k++) { a = (a * (n - 1) + tr[k]) / n; out[k] = a; }
  return out;
}
/* SuperTrend(10, 3): +1 while price holds above the trailing support band,
   -1 while it holds below the trailing resistance band. */
function superTrend(bars, n, mult) {
  n = n || 10; mult = mult || 3;
  const atr = atrSeries(bars, n);
  if (bars.length < n + 2) return null;
  let fUp = null, fDn = null, dir = 1;
  for (let i = n; i < bars.length; i++) {
    const b = bars[i], mid = (b.h + b.l) / 2;
    let up = mid + mult * atr[i], dn = mid - mult * atr[i];
    if (fUp != null && !(up < fUp || bars[i - 1].c > fUp)) up = fUp;
    if (fDn != null && !(dn > fDn || bars[i - 1].c < fDn)) dn = fDn;
    if (fUp != null) {
      if (dir === 1 && b.c < dn) dir = -1;
      else if (dir === -1 && b.c > up) dir = 1;
    }
    fUp = up; fDn = dn;
  }
  return dir;
}
/* Aggregate 60-minute bars into 4-hour bars on the New York day: the first 4H bar
   of each FX day opens at the 17:00 NY rollover, so the bars line up with what a
   broker chart shows rather than with UTC midnight. */
function to4h(h1) {
  const out = [];
  let cur = null, count = 0;
  for (let i = 0; i < h1.length; i++) {
    const b = h1[i];
    const hr = nyHour(b.t);
    const slot = Math.floor(((hr - 17 + 24) % 24) / 4);
    if (!cur || count >= 4 || slot !== cur.slot) {
      if (cur) out.push({ t: cur.t, o: cur.o, h: cur.h, l: cur.l, c: cur.c });
      cur = { t: b.t, o: b.o, h: b.h, l: b.l, c: b.c, slot: slot }; count = 1;
    } else { cur.h = Math.max(cur.h, b.h); cur.l = Math.min(cur.l, b.l); cur.c = b.c; count++; }
  }
  if (cur) out.push({ t: cur.t, o: cur.o, h: cur.h, l: cur.l, c: cur.c });
  return out;
}
/* Ratings in the TradingView style: each moving average votes by the close
   against it; each oscillator votes by its own rule; the overall rating is the
   mean of the two. Score −1…+1; label thresholds ±0.5 strong, ±0.1 lean. */
function rateLabel(s) {
  if (s == null) return "—";
  return s >= 0.5 ? "STRONG BUY" : s >= 0.1 ? "BUY" : s <= -0.5 ? "STRONG SELL" : s <= -0.1 ? "SELL" : "NEUTRAL";
}
function technicals(bars, opts) {
  opts = opts || {};
  const c = bars.map(function (b) { return b.c; });
  const n = c.length, last = n ? c[n - 1] : null;
  if (n < 15) return { n: n, ok: false };
  const smaP = [9, 20, 50, 100, 200], smas = {}, maVotes = [];
  smaP.forEach(function (p) {
    const v = sma(c, p);
    smas["s" + p] = v == null ? null : { v: v, above: last > v };
    if (v != null) maVotes.push(last > v ? 1 : last < v ? -1 : 0);
  });
  const e = { e20: null, e50: null };
  const e20 = emaSeries(c, 20)[n - 1], e50 = emaSeries(c, 50)[n - 1];
  if (e20 != null) { e.e20 = { v: e20, above: last > e20 }; maVotes.push(last > e20 ? 1 : -1); }
  if (e50 != null) { e.e50 = { v: e50, above: last > e50 }; maVotes.push(last > e50 ? 1 : -1); }
  const r = rsi(c, 14), m = macd(c), st = stoch(bars, 14, 3), cc = cci(bars, 20), sup = superTrend(bars, 10, 3);
  const mom = n > 10 ? last - c[n - 11] : null;
  const osc = [];
  if (r != null) osc.push(r < 30 ? 1 : r > 70 ? -1 : 0);           // oversold ⇒ buy vote
  if (st) osc.push(st.k < 20 && st.k > st.d ? 1 : st.k > 80 && st.k < st.d ? -1 : 0);
  if (cc != null) osc.push(cc < -100 ? 1 : cc > 100 ? -1 : 0);
  if (m) osc.push(m.hist > 0 ? 1 : m.hist < 0 ? -1 : 0);
  if (mom != null) osc.push(mom > 0 ? 1 : mom < 0 ? -1 : 0);
  const mean = function (a) { return a.length ? a.reduce(function (x, y) { return x + y; }, 0) / a.length : null; };
  const maScore = mean(maVotes), oscScore = mean(osc);
  const overall = (maScore != null && oscScore != null) ? (maScore + oscScore) / 2 : (maScore != null ? maScore : oscScore);
  const atr = atrSeries(bars, 14)[n - 1];
  const prev = n > 1 ? c[n - 2] : null;
  let hi = -Infinity, lo = Infinity;
  for (let k = Math.max(0, n - 20); k < n; k++) { if (bars[k].h > hi) hi = bars[k].h; if (bars[k].l < lo) lo = bars[k].l; }
  return {
    ok: true, n: n, c: last, prev: prev, chg: pctOf(last, prev), t: bars[n - 1].t,
    rsi: r == null ? null : Number(r.toFixed(1)),
    sma: smas, ema: e,
    macd: m ? { line: m.line, signal: m.signal, hist: m.hist, rising: m.prevHist != null ? m.hist > m.prevHist : null } : null,
    stoch: st ? { k: Number(st.k.toFixed(1)), d: Number(st.d.toFixed(1)) } : null,
    cci: cc == null ? null : Number(cc.toFixed(1)),
    mom: mom, superTrend: sup, atr: atr,
    hi20: hi, lo20: lo,
    rating: { ma: maScore, osc: oscScore, all: overall, label: rateLabel(overall), maLabel: rateLabel(maScore), oscLabel: rateLabel(oscScore) }
  };
}
/* Which Yahoo request feeds each timeframe, and how long the answer may be
   cached. 4H has no native interval — it is built from 60m bars. */
const TF_SRC = {
  "15m": { range: "10d", iv: "15m", ttl: 300 },
  "1h": { range: "1mo", iv: "60m", ttl: 600 },
  "4h": { range: "3mo", iv: "60m", ttl: 600, agg: "4h" },
  "1d": { range: "1y", iv: "1d", ttl: 3600 },
  "1w": { range: "5y", iv: "1wk", ttl: 3600 }
};
async function techFor(sym, tf) {
  const src = TF_SRC[tf]; if (!src) return null;
  const d = await yChart(sym, src.range, src.iv, src.ttl);
  let s = series(d), bars = s.bars;
  if (src.agg === "4h") bars = to4h(bars);
  const t = technicals(bars);
  t.iv = src.agg || src.iv;
  if (s.meta && s.meta.regularMarketPrice != null) t.live = s.meta.regularMarketPrice;
  return t;
}
/* ── Currency-strength baskets (28.8.26 #2) ───────────────────────────────────
   The TradingView currency indices (EXY, BXY, …) are ICE products the free feed
   does not carry. Each currency here is an equal-weight basket of its seven
   pairs: strength(t) = exp(mean of ±ln(pair(t)/pair(t0))), + where the currency
   is the base, − where it is the quote, rebased to 100 at the start of the
   window. It moves the way the real index moves — a currency that rises against
   everything rises here — without pretending to be a licensed index. DXY itself
   IS on the feed (DX-Y.NYB) and is included as the real thing. */
const STRENGTH_CCYS = ["USD", "EUR", "GBP", "JPY", "AUD", "NZD", "CAD", "CHF"];
function strengthSeries(closesByPair, dates) {
  const out = {};
  STRENGTH_CCYS.forEach(function (ccy) {
    const rel = [];
    Object.keys(closesByPair).forEach(function (p) {
      const a = p.slice(0, 3), b = p.slice(3);
      if (a === ccy) rel.push({ s: closesByPair[p], sign: 1 });
      else if (b === ccy) rel.push({ s: closesByPair[p], sign: -1 });
    });
    if (!rel.length) return;
    const bars = [];
    for (let i = 0; i < dates.length; i++) {
      let sum = 0, k = 0;
      rel.forEach(function (r) { if (r.s[i] != null && r.s[0] != null) { sum += r.sign * Math.log(r.s[i] / r.s[0]); k++; } });
      if (k) { const v = 100 * Math.exp(sum / k); bars.push({ t: dates[i], o: v, h: v, l: v, c: v }); }
    }
    /* Give the synthetic series a little intrabar range from neighbouring closes
       so ATR/stochastic/CCI have something to measure. */
    for (let i = 1; i < bars.length; i++) {
      const a = bars[i - 1].c, b = bars[i].c;
      bars[i].o = a; bars[i].h = Math.max(a, b); bars[i].l = Math.min(a, b);
    }
    out[ccy] = bars;
  });
  return out;
}
function perfOf(bars) {
  const n = bars.length; if (!n) return null;
  const last = bars[n - 1].c;
  const back = function (days) { return n - 1 - days >= 0 ? pctOf(last, bars[n - 1 - days].c) : null; };
  const lastT = bars[n - 1].t;
  /* A "1y" Yahoo window is often a day or two short of 365 days; accept the
     first bar when the series covers at least 95% of the span rather than
     printing a blank 1Y column. */
  const byTime = function (secs) {
    for (let i = n - 1; i >= 0; i--) { if (lastT - bars[i].t >= secs) return pctOf(last, bars[i].c); }
    if (lastT - bars[0].t >= secs * 0.95) return pctOf(last, bars[0].c);
    return null;
  };
  const yr = new Date(lastT * 1000).getUTCFullYear();
  let ytd = null;
  for (let i = 0; i < n; i++) { if (new Date(bars[i].t * 1000).getUTCFullYear() === yr) { ytd = i > 0 ? pctOf(last, bars[i - 1].c) : null; break; } }
  let vol = null;
  if (n > 21) { const r = []; for (let i = n - 20; i < n; i++) r.push(Math.log(bars[i].c / bars[i - 1].c)); const m = r.reduce(function (a, b) { return a + b; }, 0) / r.length; vol = Number((Math.sqrt(r.reduce(function (a, b) { return a + (b - m) * (b - m); }, 0) / r.length) * 100).toFixed(2)); }
  return { d1: back(1), w1: byTime(7 * 86400), m1: byTime(30 * 86400), m3: byTime(91 * 86400), m6: byTime(182 * 86400), ytd: ytd, y1: byTime(365 * 86400), vol: vol };
}

/* 11.6 — parse the TradingView record and drop anything past its expiry. */
function tvLive(rawRec) {
  if (!rawRec) return [];
  try {
    const rec = JSON.parse(rawRec); const now = Date.now();
    return (rec.setups || []).filter(function (s) { return !s.expires || Date.parse(s.expires) > now; });
  } catch (e) { return []; }
}

const WORKER_DEFAULT = {
  async fetch(req, env) {
    const origin = req.headers.get("Origin") || "";
    const originOk = ALLOWED_ORIGINS.indexOf(origin) > -1;
    /* Data endpoints stay open (they cost nothing but Yahoo bandwidth). The paid
       endpoint reflects only allow-listed origins, so other sites can't read it. */
    const cors = {
      "Access-Control-Allow-Origin": originOk ? origin : "*",
      "Access-Control-Allow-Methods": "POST,GET,OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type,X-FH-App,X-FH-Pos",
      "Access-Control-Max-Age": "86400",
      "Vary": "Origin"
    };
    if (req.method === "OPTIONS") return new Response(null, { headers: cors });

    const url = new URL(req.url);
    const J = function (obj, status) {
      return new Response(JSON.stringify(obj), {
        status: status || 200,
        headers: Object.assign({ "Content-Type": "application/json", "Cache-Control": "no-store" }, cors)
      });
    };
    const KV = env.FH_KV || null;

    /* ── Version: GET /version — lets the app show which proxy build it is talking to ── */
    if (url.pathname === "/version") {
      return J({ version: WORKER_VERSION, ts: new Date().toISOString() });
    }

    /* ── Health check ── */
    if (url.pathname === "/health") {
      const t0 = Date.now();
      const y = await yChart("EURUSD=X", "1d", "5m", 30);
      let cal = false, calNote = "";
      try {
        const r = await fetch("https://nfs.faireconomy.media/ff_calendar_thisweek.json", { headers: { "User-Agent": UA }, cf: { cacheTtl: 900, cacheEverything: true } });
        cal = r.ok; if (!r.ok) calNote = "HTTP " + r.status;
      } catch (e) { calNote = "unreachable"; }
      let budget = null;
      if (KV) { try { budget = JSON.parse((await KV.get("budget:" + brisbaneDay())) || "null"); } catch (e) { } }
      return J({
        version: WORKER_VERSION,
        yahoo: !!y, calendar: cal, calendarNote: calNote, kv: !!KV,
        appKeySet: !!env.FH_APP_KEY, budgetToday: budget, limits: BUDGET,
        ms: Date.now() - t0, ts: new Date().toISOString()
      });
    }

    /* ── Economic calendar: GET /calendar?w=thisweek|nextweek|thismonth ──
       D2/D11: Forex Factory allows only ~2 weekly-file downloads per 5 minutes per
       IP, and Workers egress from shared addresses, so on-demand fetching sat on a
       permanent 429 and the calendar was blank. The feed is now pulled at most once
       per REFRESH_S, kept in KV (global — the edge Cache API is per-colo, so a
       copy warmed in Sydney did nothing for a request served from Brisbane), and a
       429 starts a cooldown instead of triggering more doomed retries. */
    if (url.pathname === "/calendar" && req.method === "GET") {
      const w = (url.searchParams.get("w") || "thisweek").replace(/[^a-z]/g, "");
      const allowed = ["thisweek", "nextweek", "lastweek", "thismonth", "nextmonth", "today", "tomorrow"];
      const which = allowed.indexOf(w) > -1 ? w : "thisweek";
      const src = "https://nfs.faireconomy.media/ff_calendar_" + which + ".json";
      const REFRESH_S = 1800;      // don't ask upstream more than twice an hour
      const COOLDOWN_S = 600;      // after a 429, don't ask again for 10 minutes
      const kvKey = "cal:" + which;
      const coolKey = "calcool:" + which;

      let stored = null;
      if (KV) { try { stored = JSON.parse((await KV.get(kvKey)) || "null"); } catch (e) { } }
      const ageS = stored && stored.ts ? (Date.now() - new Date(stored.ts).getTime()) / 1000 : Infinity;
      const fresh = stored && stored.events && stored.events.length && ageS < REFRESH_S;
      if (fresh) {
        return J({ events: stored.events, week: which, count: stored.events.length, ts: stored.ts, stale: false, src: "cache" });
      }

      let cooling = false;
      if (KV) { try { cooling = !!(await KV.get(coolKey)); } catch (e) { } }
      /* Failover ladder: Forex Factory → TradingView → last-known-good KV copy. */
      const serveStored = async function (why) {
        try {
          const alt = await tvCalendar(which);
          if (alt.length) {
            const ts2 = new Date().toISOString();
            if (KV) {
              try { await KV.put(kvKey, JSON.stringify({ events: alt, ts: ts2, src: "tradingview" }), { expirationTtl: 14 * 86400 }); } catch (e) { }
            }
            return J({ events: alt, week: which, count: alt.length, ts: ts2, stale: false, src: "tradingview", note: why });
          }
        } catch (e) { /* fall through to the stored copy */ }
        if (stored && stored.events && stored.events.length) {
          return J({ events: stored.events, week: which, count: stored.events.length, ts: stored.ts, stale: true, error: why, src: "stale" });
        }
        return J({ events: [], week: which, count: 0, error: why, src: "none" }, 200);
      };
      if (cooling) return await serveStored("primary provider rate-limited");

      try {
        const r = await fetch(src, {
          headers: { "User-Agent": UA, "Accept": "application/json" },
          cf: { cacheEverything: true, cacheTtlByStatus: { "200-299": REFRESH_S, "300-399": 0, "400-499": 0, "500-599": 0 } }
        });
        if (!r.ok) {
          if (KV && (r.status === 429 || r.status >= 500)) {
            try { await KV.put(coolKey, "1", { expirationTtl: COOLDOWN_S }); } catch (e) { }
          }
          return await serveStored("primary provider HTTP " + r.status);
        }
        const d = await r.json();
        const events = Array.isArray(d) ? d : [];
        if (!events.length) return await serveStored("primary provider returned no events");
        const ts = new Date().toISOString();
        if (KV) {
          try { await KV.put(kvKey, JSON.stringify({ events: events, ts: ts, src: "forexfactory" }), { expirationTtl: 14 * 86400 }); } catch (e) { }
        }
        return J({ events: events, week: which, count: events.length, ts: ts, stale: false, src: "forexfactory" });
      } catch (e) {
        return await serveStored(e.message || "primary provider unreachable");
      }
    }

    /* ── Historical rates for the correlation matrix: GET /fx?start=&end= ── */
    if (url.pathname === "/fx" && req.method === "GET") {
      const clean = function (s) { return /^\d{4}-\d{2}-\d{2}$/.test(s || "") ? s : null; };
      const start = clean(url.searchParams.get("start")), end = clean(url.searchParams.get("end"));
      if (!start || !end) return J({ error: "start and end must be YYYY-MM-DD" }, 400);
      const base = (url.searchParams.get("from") || "EUR").replace(/[^A-Za-z]/g, "").toUpperCase().slice(0, 3) || "EUR";
      try {
        const r = await fetch("https://api.frankfurter.dev/v1/" + start + ".." + end + "?from=" + base,
          { headers: { "Accept": "application/json" }, cf: { cacheTtl: 3600, cacheEverything: true } });
        if (!r.ok) return J({ error: "rates provider returned HTTP " + r.status, rates: null }, 200);
        const d = await r.json();
        if (!d || !d.rates) return J({ error: "rates provider returned no data", rates: null }, 200);
        return J({ rates: d.rates, base: d.base || base, ts: new Date().toISOString() });
      } catch (e) {
        return J({ error: "could not reach the rates provider", rates: null }, 200);
      }
    }

    /* ── 12.1 (15 Oct 2026) — MEASURED event moves: GET /move?at=<unix s>&pairs=USDCAD,EURUSD
       The IQ Event Review used to get NO price data at all — only the event name and
       a screenshot — and was told to "read the moves" from the image. On 14 Oct
       (US CPI) it read the CAD Building Permits "-15.8%" from a calendar screenshot
       as a USD/CAD price move and wrote a whole USD-sell-off story when USD actually
       rallied ~100 pips. This endpoint gives the review real 5-minute prices around
       the release so the direction of every pair is MEASURED, never guessed.
       Per pair: price just before the release, +15m, +60m and latest, each as pips
       and %, plus the furthest it ran up/down in the first hour. */
    if (url.pathname === "/move" && req.method === "GET") {
      let at = Number(url.searchParams.get("at") || 0);
      if (at > 1e12) at = Math.floor(at / 1000);           // accept ms too
      const nowS = Math.floor(Date.now() / 1000);
      if (!at || at < nowS - 55 * 86400 || at > nowS + 86400) return J({ error: "at must be a unix time within the last 55 days" }, 400);
      const pairs = (url.searchParams.get("pairs") || "").split(",").map(function (p) { return p.replace(/[^A-Za-z]/g, "").toUpperCase(); })
        .filter(function (p) { return p.length === 6; }).slice(0, 12);
      if (!pairs.length) return J({ error: "pairs required" }, 400);
      const age = nowS - at;
      const range = age < 4 * 86400 ? "5d" : "1mo";
      const ttl = age > 3 * 3600 ? 1800 : 60;
      const out = {}, missing = [];
      await Promise.all(pairs.map(async function (p) {
        try {
          const s = series(await yChart(p + "=X", range, "5m", ttl));
          const b = s.bars;
          if (!b.length) { missing.push(p); return; }
          const pip = pipOf(p);
          const dp = p.indexOf("JPY") > -1 ? 3 : 5;
          const rp = function (x) { return x == null ? null : Number(x.toFixed(dp)); };
          // close of the last 5m bar that had fully finished by time T
          const closeBy = function (T) { let v = null, vt = null; for (let i = 0; i < b.length; i++) { if (b[i].t + 300 <= T) { v = b[i].c; vt = b[i].t + 300; } else break; } return v == null ? null : { p: v, t: vt }; };
          const pre = closeBy(at);
          if (!pre || at - pre.t > 3 * 3600) { missing.push(p); return; } // market closed / no data before the release
          const after = b.filter(function (x) { return x.t >= at; });
          const leg = function (T) {
            if (nowS < T) return null;
            const c = closeBy(T); if (!c || c.t <= at) return null;
            return { price: rp(c.p), pips: r1((c.p - pre.p) / pip), pct: pctOf(c.p, pre.p), at: aestStamp(c.t) };
          };
          let hi = pre.p, lo = pre.p; // 12.2: start the range at the pre-release price so "up" can never be negative
          after.forEach(function (x) { if (x.t < at + 3600) { hi = Math.max(hi, x.h, x.o, x.c); lo = Math.min(lo, x.l, x.o, x.c); } });
          const last = b[b.length - 1];
          out[p] = {
            pre: rp(pre.p), preAt: aestStamp(pre.t),
            m15: leg(at + 900), m60: leg(at + 3600),
            latest: last.t >= at ? { price: rp(last.c), pips: r1((last.c - pre.p) / pip), pct: pctOf(last.c, pre.p), at: aestStamp(last.t + 300), hrs: Number(((last.t + 300 - at) / 3600).toFixed(1)) } : null,
            upPips: hi == null ? null : r1((hi - pre.p) / pip),
            downPips: lo == null ? null : r1((lo - pre.p) / pip),
            bars: after.length
          };
        } catch (e) { missing.push(p); }
      }));
      return J({ at: at, atAest: aestStamp(at), moves: out, missing: missing, src: "yahoo 5m", ts: new Date().toISOString() });
    }

    /* ── 12.9.2 (5 Dec 2026) — NEWS TIMES FOR THE BOTS: GET /news?ccy=AUD,USD&h=36
       FxHub Trader 2.13 News mode needs high-impact release times; cTrader has no calendar,
       so the cBot reads this (MT5 uses its own calendar). Plain text, one line per release:
       "<unix seconds>|<CCY>|<title>". High = TradingView importance 1, plus the key Medium
       releases (jobs, claims, CPI, GDP, rates, retail sales) the site already treats as High. */
    if (url.pathname === "/news" && req.method === "GET") {
      const want = String(url.searchParams.get("ccy") || "").toUpperCase().split(",").map(function (c) { return c.replace(/[^A-Z]/g, "").slice(0, 3); }).filter(function (c) { return c.length === 3; }).slice(0, 4);
      const hrs = Math.min(72, Math.max(1, Number(url.searchParams.get("h") || 36) || 36));
      const CC = { USD: ["US"], EUR: ["EU", "DE", "FR", "IT", "ES"], GBP: ["GB"], JPY: ["JP"], AUD: ["AU"], NZD: ["NZ"], CAD: ["CA"], CHF: ["CH"] };
      const countries = [];
      (want.length ? want : Object.keys(CC)).forEach(function (c) { (CC[c] || []).forEach(function (k) { if (countries.indexOf(k) < 0) countries.push(k); }); });
      if (!countries.length) return new Response("# no known currency\n", { status: 400, headers: { "content-type": "text/plain", "access-control-allow-origin": "*" } });
      const KEY = /payroll|employment|unemployment|jobless|claims|cpi|consumer price|inflation|gdp|interest rate|rate decision|retail sales/i;
      try {
        const nowMs = Date.now();
        const rows = await linkCalendar(countries.join(","), nowMs - 6 * 3600000, nowMs + hrs * 3600000);
        const lines = [];
        rows.forEach(function (e) {
          const ccy = TV_CCY[String(e.country || "").toUpperCase()];
          if (!ccy || (want.length && want.indexOf(ccy) < 0)) return;
          const imp = Number(e.importance);
          if (!(imp >= 1 || (imp === 0 && KEY.test(e.title)))) return;
          lines.push(Math.floor(new Date(e.date).getTime() / 1000) + "|" + ccy + "|" + String(e.title).replace(/[|\r\n]+/g, " "));
        });
        return new Response("# FxHub news " + WORKER_VERSION + " " + new Date().toISOString() + "\n" + lines.join("\n") + "\n",
          { headers: { "content-type": "text/plain; charset=utf-8", "access-control-allow-origin": "*", "cache-control": "max-age=300" } });
      } catch (e) {
        return new Response("ERR calendar unavailable: " + String(e && e.message || e) + "\n", { status: 502, headers: { "content-type": "text/plain", "access-control-allow-origin": "*" } });
      }
    }

    /* ── 12.9 (4 Dec 2026) — LINKED EVENTS HISTORY: GET /linked?ccy=USD&q=<event name>&months=6
       John (4 Dec, US claims the night before NFP): "group the 2 news items together to
       show the respective outcomes and any predictions". For an event that belongs to a
       known family (claims / ADP / JOLTS → NFP + unemployment rate + earnings; AU, CA, GB,
       NZ jobs; CPI) this returns each past cycle: the lead release, the main release that
       followed and its same-minute companions, with actual vs forecast, a better / worse /
       in-line call for the CURRENCY, and MEASURED price moves (pre → +1h, +4h, first-hour
       spike) on two pairs. Not in a family → the event's own past releases.
       Calendar = TradingView (history since 2003), prices = Yahoo 15m (< 58 days) or
       60m (older, flagged "1h bars" — the release minute can sit inside the bar). */
    if (url.pathname === "/linked" && req.method === "GET") {
      const ccy = String(url.searchParams.get("ccy") || "").toUpperCase().replace(/[^A-Z]/g, "").slice(0, 3);
      const q = String(url.searchParams.get("q") || "").slice(0, 120);
      let months = Math.min(9, Math.max(2, Number(url.searchParams.get("months") || 6) || 6));
      if (!ccy || !q) return J({ error: "ccy and q required" }, 400);
      const kvKey = "linked:v1:" + ccy + ":" + q.toLowerCase().replace(/[^a-z0-9]+/g, "-") + ":" + months + ":" + String(url.searchParams.get("pairs") || "").toUpperCase().replace(/[^A-Z,]/g, "");
      if (KV && !url.searchParams.get("fresh")) {
        try { const c = await KV.get(kvKey, "json"); if (c && c.ts && Date.now() - new Date(c.ts).getTime() < 3 * 3600 * 1000) { c.cached = true; return J(c); } } catch (e) { }
      }
      try {
        const wp = (url.searchParams.get("pairs") || "").split(",").map(function (p) { return p.replace(/[^A-Za-z]/g, "").toUpperCase(); }).filter(function (p) { return p.length === 6; });
        const out = await linkedHistory(ccy, q, months, wp);
        if (KV && out && !out.error && out.rows && out.rows.length) { try { await KV.put(kvKey, JSON.stringify(out), { expirationTtl: 12 * 3600 }); } catch (e) { } }
        return J(out, out.error ? 404 : 200);
      } catch (e) { return J({ error: "linked history failed: " + String(e && e.message || e) }, 502); }
    }

    /* ── 12.3 (15 Oct 2026) — MEASURED LEVELS: GET /levels?pairs=EURUSD,GBPJPY (≤8)
       The AI panels that give support / resistance / entry / stop / target used to
       get one quote line per pair and nothing else, so every level was invented.
       This returns levels measured from real bars so the AI can only choose from
       them, and the site can check what comes back:
         prior day H/L/C, prior week H/L/C, this week H/L so far, classic pivots
         from the prior day, 14-day ATR, and the nearest swing highs above / swing
         lows below price on 4H and daily bars (2-bar fractals). */
    if (url.pathname === "/levels" && req.method === "GET") {
      const pairs = (url.searchParams.get("pairs") || "").split(",").map(function (p) { return p.replace(/[^A-Za-z]/g, "").toUpperCase(); })
        .filter(function (p) { return p.length === 6; }).slice(0, 8);
      if (!pairs.length) return J({ error: "pairs required" }, 400);
      const out = {}, missing = [];
      await Promise.all(pairs.map(async function (p) {
        try {
          /* 12.4 — daily bars are BUILT from 1H bars on the FX day (5pm New York →
             5pm New York, the broker's day). Yahoo's own daily bars use a different
             boundary and their close was 48 pips off MT5 for EUR/USD on 14 Oct,
             which skewed the prior-day close and every pivot. */
          const H1 = series(await yChart(p + "=X", "6mo", "60m", 600)).bars;
          if (H1.length < 200) { missing.push(p); return; }
          const fxDay = function (t) { return NY_DATE_FMT.format(new Date((t + 7 * 3600) * 1000)); };
          const D = []; let dcur = null;
          H1.forEach(function (b) { const k = fxDay(b.t); if (!dcur || dcur.k !== k) { dcur = { k: k, t: b.t, o: b.o, h: b.h, l: b.l, c: b.c }; D.push(dcur); } else { dcur.h = Math.max(dcur.h, b.h); dcur.l = Math.min(dcur.l, b.l); dcur.c = b.c; } });
          if (D.length < 20) { missing.push(p); return; }
          const pip = pipOf(p), dp = p.indexOf("JPY") > -1 ? 3 : 5;
          const rp = function (x) { return x == null ? null : Number(x.toFixed(dp)); };
          const price = H1[H1.length - 1].c;
          // the last FX day is still in progress when it is today's FX day
          const curDay = D[D.length - 1].k === fxDay(Math.floor(Date.now() / 1000));
          const done = curDay ? D.slice(0, -1) : D.slice();
          const pd = done[done.length - 1];
          // ATR(14) on completed days
          let trs = [];
          for (let i = Math.max(1, done.length - 14); i < done.length; i++) { const b = done[i], pc = done[i - 1].c; trs.push(Math.max(b.h - b.l, Math.abs(b.h - pc), Math.abs(b.l - pc))); }
          const atr = trs.length ? trs.reduce(function (a, b) { return a + b; }, 0) / trs.length : null;
          // weeks (Monday 00:00 UTC buckets)
          // week of an FX day (its date key is YYYY-MM-DD); weeks start Monday
          const wk = function (b) { const d = new Date(b.k + "T00:00:00Z"); const day = (d.getUTCDay() + 6) % 7; return Math.floor(d.getTime() / 86400000) - day; };
          const thisW = wk(D[D.length - 1]);
          const agg = function (list) { return list.length ? { h: Math.max.apply(null, list.map(function (b) { return b.h; })), l: Math.min.apply(null, list.map(function (b) { return b.l; })), c: list[list.length - 1].c } : null; };
          const tw = agg(D.filter(function (b) { return wk(b) === thisW; }));
          const prevWk = D.filter(function (b) { return wk(b) < thisW; });
          const pwKey = prevWk.length ? wk(prevWk[prevWk.length - 1]) : null;
          const pw = agg(prevWk.filter(function (b) { return wk(b) === pwKey; }));
          // classic pivots from the prior day
          const P = (pd.h + pd.l + pd.c) / 3;
          const piv = { p: rp(P), r1: rp(2 * P - pd.l), s1: rp(2 * P - pd.h), r2: rp(P + (pd.h - pd.l)), s2: rp(P - (pd.h - pd.l)) };
          // 4H bars from 1H (UTC 0/4/8/12/16/20 buckets)
          const H4 = []; let cur = null;
          H1.forEach(function (b) { const k = Math.floor(b.t / 14400); if (!cur || cur.k !== k) { cur = { k: k, t: k * 14400, o: b.o, h: b.h, l: b.l, c: b.c }; H4.push(cur); } else { cur.h = Math.max(cur.h, b.h); cur.l = Math.min(cur.l, b.l); cur.c = b.c; } });
          // 2-bar fractal swings; nearest 3 above / below current price
          const swings = function (bars) {
            const hi = [], lo = [];
            for (let i = 2; i < bars.length - 2; i++) {
              const b = bars[i];
              if (b.h > bars[i - 1].h && b.h > bars[i - 2].h && b.h >= bars[i + 1].h && b.h >= bars[i + 2].h) hi.push({ p: rp(b.h), at: aestStamp(b.t) });
              if (b.l < bars[i - 1].l && b.l < bars[i - 2].l && b.l <= bars[i + 1].l && b.l <= bars[i + 2].l) lo.push({ p: rp(b.l), at: aestStamp(b.t) });
            }
            const above = hi.filter(function (x) { return x.p > price; }).sort(function (a, b) { return a.p - b.p; }).slice(0, 3);
            const below = lo.filter(function (x) { return x.p < price; }).sort(function (a, b) { return b.p - a.p; }).slice(0, 3);
            return { hi: above, lo: below };
          };
          out[p] = {
            price: rp(price), priceAt: aestStamp(H1[H1.length - 1].t + 3600),
            pd: { h: rp(pd.h), l: rp(pd.l), c: rp(pd.c), day: pd.k },
            pw: pw ? { h: rp(pw.h), l: rp(pw.l), c: rp(pw.c) } : null,
            tw: tw ? { h: rp(tw.h), l: rp(tw.l) } : null,
            piv: piv, atr: rp(atr), atrPips: atr == null ? null : r1(atr / pip),
            sw4h: swings(H4.slice(-150)), swD: swings(D.slice(-90)), dayBasis: "FX day 5pm New York"
          };
        } catch (e) { missing.push(p); }
      }));
      return J({ levels: out, missing: missing, src: "yahoo 60m; daily bars built on the 5pm New York FX day; 4H in UTC buckets", ts: new Date().toISOString() });
    }

    /* ── Live FX quotes: GET /price?pairs=EURUSD,USDJPY ── */
    if (url.pathname === "/price" && req.method === "GET") {
      try {
        const pairsParam = url.searchParams.get("pairs") || url.searchParams.get("pair") || "";
        const pairs = pairsParam.split(",").map(function (p) { return p.trim().toUpperCase(); }).filter(Boolean).slice(0, 15);
        const out = {}, failed = [];
        const wantSeries = url.searchParams.get("series") === "1";
        /* 12.8 — one absolute 15-minute grid for every pair, so the site can line the
           28 series up without guessing: last 24h, 97 points, close at or before each tick. */
        const gStep = 900, gEnd = Math.floor(Date.now() / 1000 / gStep) * gStep, gStart = gEnd - 96 * gStep;
        const today = new Date().toISOString().slice(0, 10);
        const dayStr = function (t) { return new Date(t * 1000).toISOString().slice(0, 10); };
        await Promise.all(pairs.map(async function (p) {
          try {
            const sym = p.replace("/", "") + "=X";
            const both = await Promise.all([
              yChart(sym, "2d", "5m", 60),
              yChart(sym, "3mo", "1d", 1800)
            ]);
            const intra = series(both[0]), daily = series(both[1]);
            const ib = intra.bars, db = daily.bars, meta = intra.meta || {};
            const price = meta.regularMarketPrice != null ? meta.regularMarketPrice
              : (ib.length ? ib[ib.length - 1].c : (db.length ? db[db.length - 1].c : null));
            if (price == null) { failed.push(p); return; }
            const pip = pipOf(p);
            const roAll = rolloverIdx(ib);
            const roIdx = roAll.length ? roAll[roAll.length - 1] : -1;
            // D6: record WHICH reference we actually used, so the UI can label the
            // figure honestly instead of hardcoding "since the 7am AEST rollover".
            let refSrc;
            let ref;
            if (roIdx > 0) { ref = ib[roIdx - 1].c; refSrc = "rollover"; }
            else if (meta.chartPreviousClose != null) { ref = meta.chartPreviousClose; refSrc = "prevClose"; }
            else if (ib.length) { ref = ib[0].c; refSrc = "windowStart"; }
            else { ref = price; refSrc = "none"; }
            let span, spanSrc;
            if (roIdx > 0) { span = ib.slice(roIdx); spanSrc = "session"; }
            else {
              spanSrc = "trailing24h";
              const lastT = ib.length ? ib[ib.length - 1].t : 0;
              span = ib.filter(function (b) { return lastT - b.t <= 86400; });
              if (!span.length) { span = ib; spanSrc = "wholeWindow"; }
            }
            let hi = price, lo = price;
            for (let y = 0; y < span.length; y++) { if (span[y].h > hi) hi = span[y].h; if (span[y].l < lo) lo = span[y].l; }
            const chg = pctOf(price, ref);
            /* Amendment 19.8.26 — the 4H figure used to count back 48 five-minute
               bars. Bars only exist while the market is open, so on a Monday
               morning 48 bars reached back across the whole weekend into Friday
               and the column headed "4H" reported a weekend move. Pick the
               reference by clock time and report when the window is not a clean
               four hours instead of quietly widening it. */
            const b4 = barBack(ib, 240);
            const t4h = b4 ? pctOf(price, b4.bar.c) : null;
            const t4hSpanMin = b4 ? b4.spanMin : null;
            const t4hSpansBreak = b4 ? b4.spansBreak : false;
            /* 12.6 — 10 Nov item 2: a rolling 24h "Daily" (now vs the price 24h ago by
               the clock) so early in the session the Daily column isn't a 3h sliver.
               Uses the same 2-day 5-minute bars already fetched — no extra calls. */
            /* 12.7 — v36 strength meter "Last 1h" window, from the same 5m bars. */
            const b1 = barBack(ib, 60);
            const t1h = b1 ? pctOf(price, b1.bar.c) : null;
            const b24 = barBack(ib, 1440);
            const t24 = b24 ? pctOf(price, b24.bar.c) : null;
            /* Minutes of trading elapsed since the 7am AEST rollover, so the UI can
               say "Daily covers 1h 56m" rather than implying a full day. */
            const sessionAgeMin = roIdx > 0 && ib.length
              ? Math.round((ib[ib.length - 1].t - ib[roIdx].t) / 60) : null;
            let j = -1;
            for (let k = db.length - 1; k >= 0; k--) { if (dayStr(db[k].t) < today) { j = k; break; } }
            if (j < 0) j = db.length - 1;
            const wRef = j - 4 >= 0 ? db[j - 4].c : null;
            const mRef = j - 20 >= 0 ? db[j - 20].c : null;
            out[p] = {
              p: price, hi: hi, lo: lo, chg: chg, t4h: t4h, td: chg,
              tw: pctOf(price, wRef), tm: pctOf(price, mRef),
              dp: r1((price - ref) / pip),
              wp: wRef != null ? r1((price - wRef) / pip) : null,
              mp: mRef != null ? r1((price - mRef) / pip) : null,
              refSrc: refSrc,   // rollover | prevClose | windowStart | none
              spanSrc: spanSrc, // session | trailing24h | wholeWindow
              /* Amendment 19.8.26 — evidence travelling with the figures */
              t4hSpanMin: t4hSpanMin,       // minutes the "4H" column really covers
              t4hSpansBreak: t4hSpansBreak, // true ⇒ that window jumped a market break
              t1h: t1h,                                  // 12.7 — % move vs 1h ago
              t24: t24,                                  // % move vs 24h ago (rolling)
              t24SpanMin: b24 ? b24.spanMin : null,      // minutes it really covers
              t24SpansBreak: b24 ? b24.spansBreak : false,
              sessionAgeMin: sessionAgeMin, // minutes since the 7am AEST rollover
              refPrice: ref,
              refAt: roIdx > 0 ? aestStamp(ib[roIdx - 1].t) : null
            };
            if (wantSeries) {
              const c = []; let k = 0, lastC = null;
              for (let g = gStart; g <= gEnd; g += gStep) {
                while (k < ib.length && ib[k].t + 300 <= g) { lastC = ib[k].c; k++; }
                c.push(lastC == null ? null : Number(lastC.toPrecision(7)));
              }
              out[p].ser = { t0: gStart, step: gStep, c: c };
            }
          } catch (e) { failed.push(p); }
        }));
        return J({ quotes: out, missing: failed, src: "yahoo", ts: new Date().toISOString() });
      } catch (e) {
        return J({ error: e.message, quotes: {}, missing: [] }, 500);
      }
    }

    /* ── Morning-briefing daily stats: GET /briefing?pairs=... ── */
    if (url.pathname === "/briefing" && req.method === "GET") {
      try {
        const bp = (url.searchParams.get("pairs") || "").split(",").map(function (p) { return p.trim().toUpperCase(); }).filter(Boolean).slice(0, 15);
        const stats = {}, failed = [];
        const today = new Date().toISOString().slice(0, 10);
        const dayStr = function (t) { return new Date(t * 1000).toISOString().slice(0, 10); };
        await Promise.all(bp.map(async function (p) {
          try {
            const sym = p.replace("/", "") + "=X";
            /* 15-minute bars where Yahoo has them (60m is the last resort). The
               previous-session high/low is the number the user cross-checks
               against a broker chart, and hourly bars consistently under-report
               it — 118 pips against a charted 165. */
            const two = await Promise.all([
              yChart(sym, "3mo", "1d", 1800),
              intraBars(sym, 300)
            ]);
            const dd = series(two[0]), hh = two[1];
            const bars = dd.bars, meta = dd.meta || {};
            if (bars.length < 3) { failed.push(p); return; }
            const pip = pipOf(p);
            let j = -1;
            for (let k = bars.length - 1; k >= 0; k--) { if (dayStr(bars[k].t) < today) { j = k; break; } }
            if (j < 1) j = bars.length - 2;
            const prev = bars[j], prior = bars[j - 1];
            const rangePips = (prev.h - prev.l) / pip;
            let n = 0, sum = 0;
            for (let m2 = j; m2 > j - 14 && m2 >= 0; m2--) { sum += (bars[m2].h - bars[m2].l) / pip; n++; }
            const atr = n ? sum / n : rangePips;
            let gapPips = null, sessionMovePips = null, prevDayMovePips = null, prevDayRangePips = null;
            let gapSrc = null, gapMeasurable = false;
            /* Amendment 19.8.26 — every window figure now carries the evidence that
               produced it: the two prices compared, their AEST timestamps, and how
               many bars the window contained. When a briefing number disagrees with
               the broker chart the UI can show exactly what was measured instead of
               leaving the user to guess whether it is a bug or a feed difference. */
            let prevFrom = null, prevTo = null, prevHigh = null, prevLow = null;
            let prevOpenRef = null, prevCloseRef = null, prevBars = 0, prevPartial = false;
            let gapFrom = null, gapTo = null, gapFromAt = null, gapToAt = null;
            let gapWeekend = false, gapBreakMin = null;
            let marketClosed = false, lastBarAt = null;
            const barIv = hh.iv;
            /* Bars in a full 7am→7am session at this resolution — used to tell a
               complete window from one the feed only partly covered. */
            const perHour = barIv === "15m" ? 4 : barIv === "30m" ? 2 : 1;
            try {
              const hb = hh.bars;
              /* D7: Yahoo stitches its intraday FX bars contiguous — every bar opens
                 exactly where the last one closed — so a gap computed across a weekday
                 rollover is always ~0 and means "this feed cannot see gaps", NOT
                 "there was no gap". Detect that up front so the UI never prints a
                 fake "No gap". The weekend break is the exception: no bars exist over
                 the weekend, so the Friday-close → Monday-open gap IS real here. */
              let joins = 0, flat = 0;
              for (let s2 = Math.max(1, hb.length - 40); s2 < hb.length; s2++) {
                joins++;
                if (Math.abs(hb[s2].o - hb[s2 - 1].c) < pip * 0.05) flat++;
              }
              gapMeasurable = !(joins >= 10 && flat / joins > 0.9);
              const ro = rolloverIdx(hb);
              /* 11.7 (16 Sep amendment 1) — when the market is shut (weekend, holiday)
                 the last 7am→7am session is COMPLETE, not "in progress". Before this,
                 a Monday-07:52 briefing called Friday's fall "this session so far" and
                 showed Thursday as the previous day. A bar older than 3 hours can only
                 mean a closed market (FX prints continuously otherwise). */
              const lastBarT = hb.length ? hb[hb.length - 1].t : 0;
              marketClosed = hb.length > 0 && (Date.now() / 1000 - lastBarT) > 3 * 3600;
              lastBarAt = hb.length ? aestStamp(lastBarT) : null;
              if (ro.length && marketClosed) {
                let zc = ro[ro.length - 1], last = hb.length - 1;
                /* 12.0 (Amendments 20 item 1): the market shuts at the 07:00 rollover on
                   Saturday, so the feed often prints one stray bar AFTER that rollover.
                   Taking "the last rollover → last bar" then gave a 15-minute 'session'
                   (Sat 07:00→07:15) with 0-pip ranges. When the window after the last
                   rollover is under 4 hours, the real last session is the one before it. */
                if (ro.length >= 2 && (hb[last].t - hb[zc].t) < 4 * 3600) {
                  last = zc - 1; zc = ro[ro.length - 2];
                }
                prevOpenRef = hb[zc - 1].c;
                prevCloseRef = hb[last].c;
                prevDayMovePips = r1((prevCloseRef - prevOpenRef) / pip);
                let phi = null, plo = null;
                for (let w = zc; w <= last; w++) {
                  if (phi == null || hb[w].h > phi) phi = hb[w].h;
                  if (plo == null || hb[w].l < plo) plo = hb[w].l;
                }
                prevBars = last - zc + 1;
                prevFrom = aestStamp(hb[zc].t);
                prevTo = aestStamp(hb[last].t);
                if (phi != null && plo != null) { prevHigh = phi; prevLow = plo; prevDayRangePips = r1((phi - plo) / pip); }
                prevPartial = prevBars < 20 * perHour;
                /* The next rollover's gap (Friday close → Monday open) does not exist
                   yet, so there is nothing to measure and no "session so far". */
                gapPips = null; gapSrc = null; gapMeasurable = false;
                sessionMovePips = null;
              } else if (ro.length) {
                const z1 = ro[ro.length - 1];
                gapFrom = hb[z1 - 1].c; gapTo = hb[z1].o;
                gapFromAt = aestStamp(hb[z1 - 1].t); gapToAt = aestStamp(hb[z1].t);
                gapBreakMin = Math.round((hb[z1].t - hb[z1 - 1].t) / 60);
                /* A break longer than 12 hours can only be the weekend, and that is
                   the one rollover whose gap this feed can actually see. */
                gapWeekend = gapBreakMin > 12 * 60;
                if (gapWeekend) gapMeasurable = true;
                gapPips = (gapTo - gapFrom) / pip;
                gapSrc = barIv || "hourly";
                const livePrice = meta.regularMarketPrice != null ? meta.regularMarketPrice : prev.c;
                sessionMovePips = r1((livePrice - hb[z1 - 1].c) / pip);
                if (ro.length >= 2) {
                  const z0 = ro[ro.length - 2];
                  prevOpenRef = hb[z0 - 1].c;   // last print of the session before it
                  prevCloseRef = hb[z1 - 1].c;  // last print of the session measured
                  prevDayMovePips = r1((prevCloseRef - prevOpenRef) / pip);
                  let phi = null, plo = null;
                  for (let w = z0; w < z1; w++) {
                    if (phi == null || hb[w].h > phi) phi = hb[w].h;
                    if (plo == null || hb[w].l < plo) plo = hb[w].l;
                  }
                  prevBars = z1 - z0;
                  prevFrom = aestStamp(hb[z0].t);
                  prevTo = aestStamp(hb[z1 - 1].t);
                  if (phi != null && plo != null) { prevHigh = phi; prevLow = plo; prevDayRangePips = r1((phi - plo) / pip); }
                  /* A 7am→7am FX session is ~24 hours. Materially fewer bars than
                     that means the feed had holes, and a high/low taken from a holed
                     window will read low against the broker chart — say so rather
                     than presenting it as a complete session. */
                  prevPartial = prevBars < 20 * perHour;
                }
              }
            } catch (e) { /* fall back to daily */ }
            if (gapPips == null && !marketClosed) {
              const next = bars[j + 1];
              gapPips = next ? (next.o - prev.c) / pip : null;
              if (gapPips != null) { gapSrc = "daily"; gapMeasurable = false; }
            }
            stats[p] = {
              price: meta.regularMarketPrice != null ? meta.regularMarketPrice : prev.c,
              prevClose: prev.c,
              prevDate: dayStr(prev.t),
              movePips: r1((prev.c - prior.c) / pip),
              sessionMovePips: sessionMovePips,
              prevDayMovePips: prevDayMovePips,
              prevDayRangePips: prevDayRangePips,
              rangePips: r1(rangePips),
              atrPips: r1(atr),
              activity: atr ? Number((rangePips / atr).toFixed(2)) : null,
              gapPips: r1(gapPips),
              gapSrc: gapSrc,               // 15m | 30m | 60m | daily | null
              gapMeasurable: gapMeasurable, // false ⇒ feed is stitched, gap cannot be seen
              /* Amendment 19.8.26 — the working behind the gap number */
              gapFrom: gapFrom, gapTo: gapTo,
              gapFromAt: gapFromAt, gapToAt: gapToAt,
              gapWeekend: gapWeekend,       // true ⇒ Friday close → Monday open
              gapBreakMin: gapBreakMin,     // minutes of market closure across the gap
              /* Amendment 19.8.26 — the working behind the mover / range numbers */
              barIv: barIv,                 // resolution the window was measured on
              prevFrom: prevFrom, prevTo: prevTo,
              prevHigh: prevHigh, prevLow: prevLow,
              prevOpenRef: prevOpenRef, prevCloseRef: prevCloseRef,
              prevBars: prevBars, prevPartial: prevPartial,
              marketClosed: marketClosed,   // 11.7: true ⇒ figures are the last completed session
              lastBarAt: lastBarAt,
              // D6: which window sessionMove/prevDayMove actually came from
              moveSrc: sessionMovePips != null ? "session7am"
                : (prevDayMovePips != null ? "prevSession7am" : "dailyClose")
            };
          } catch (e) { failed.push(p); }
        }));
        return J({ stats: stats, missing: failed, ts: new Date().toISOString() });
      } catch (e) {
        return J({ error: e.message, stats: {}, missing: [] }, 500);
      }
    }

    /* ── Anthropic proxy: POST /api ──
       D12 (19.8.26): this used to be an unauthenticated relay with
       Access-Control-Allow-Origin:* — anyone who read the page source could spend
       the Anthropic key. Three layers now stand in front of it:
         1. app key header + allow-listed Origin
         2. per-IP hourly cap
         3. a hard daily budget on calls, searches and tokens
       Layer 3 is the one that matters: even a leaked key cannot produce an
       open-ended bill. KV-cached replies bypass all of it — they cost nothing. */
    /* ── Technicals: GET /tech?pairs=EURUSD,…(≤10)&tf=15m|1h|4h|1d|1w ──
       v11.0 — feeds the Watchlist technicals table. One Yahoo fetch per pair, so
       a 10-pair call is 10 subrequests; the browser chunks the 28-pair list the
       same way it does for /price. The assembled reply is cached in KV for the
       timeframe's TTL so a second viewer within the window costs nothing. */
    if (url.pathname === "/tech" && req.method === "GET") {
      try {
        const tf = (url.searchParams.get("tf") || "1d").toLowerCase();
        if (!TF_SRC[tf]) return J({ error: "tf must be one of " + Object.keys(TF_SRC).join(", ") }, 400);
        const pairs = (url.searchParams.get("pairs") || "").split(",").map(function (p) { return p.trim().toUpperCase().replace("/", ""); }).filter(function (p) { return /^[A-Z]{6}$/.test(p); }).slice(0, 10);
        if (!pairs.length) return J({ error: "pairs required" }, 400);
        const key = "tech:" + tf + ":" + pairs.slice().sort().join(",");
        if (KV) { try { const hit = await KV.get(key); if (hit) { const o = JSON.parse(hit); o.cached = true; return J(o); } } catch (e) { } }
        const out = {}, failed = [];
        await Promise.all(pairs.map(async function (p) {
          try {
            const t = await techFor(p + "=X", tf);
            if (t && t.ok) out[p] = t; else failed.push(p);
          } catch (e) { failed.push(p); }
        }));
        const resp = { tf: tf, tech: out, missing: failed, src: "yahoo", ts: new Date().toISOString(), cached: false };
        if (KV && Object.keys(out).length) { try { await KV.put(key, JSON.stringify(resp), { expirationTtl: TF_SRC[tf].ttl }); } catch (e) { } }
        return J(resp);
      } catch (e) {
        return J({ error: e.message, tech: {}, missing: [] }, 500);
      }
    }

    /* ── Currency strength: GET /strength ──
       v11.0 — eight equal-weight baskets built from the 28-pair watchlist plus
       the real DXY. One year of daily closes for 28 pairs is 29 subrequests, so
       the whole answer is built once and held in KV for an hour. */
    if (url.pathname === "/strength" && req.method === "GET") {
      try {
        const key = "strength:v2";   // 12.8 — v2: sparks carry a year (was 60 days)
        const force = url.searchParams.get("force") === "1";
        if (KV && !force) { try { const hit = await KV.get(key); if (hit) { const o = JSON.parse(hit); o.cached = true; return J(o); } } catch (e) { } }
        const PAIRS28 = ["AUDCAD", "AUDCHF", "AUDJPY", "AUDNZD", "AUDUSD", "CADCHF", "CADJPY", "CHFJPY", "EURAUD", "EURCAD", "EURCHF", "EURGBP", "EURJPY", "EURNZD", "EURUSD", "GBPAUD", "GBPCAD", "GBPCHF", "GBPJPY", "GBPNZD", "GBPUSD", "NZDCAD", "NZDCHF", "NZDJPY", "NZDUSD", "USDCAD", "USDCHF", "USDJPY"];
        const byPair = {}, failed = [];
        let dxy = null;
        await Promise.all(PAIRS28.map(async function (p) {
          try { const s = series(await yChart(p + "=X", "1y", "1d", 3600)); if (s.bars.length > 30) byPair[p] = s.bars; else failed.push(p); }
          catch (e) { failed.push(p); }
        }).concat([(async function () { try { dxy = series(await yChart("DX-Y.NYB", "1y", "1d", 3600)); } catch (e) { dxy = null; } })()]));
        /* Align every pair on one date axis (Yahoo can drop a day here and there). */
        const dateSet = {};
        Object.keys(byPair).forEach(function (p) { byPair[p].forEach(function (b) { dateSet[new Date(b.t * 1000).toISOString().slice(0, 10)] = b.t; }); });
        const days = Object.keys(dateSet).sort();
        const dates = days.map(function (d) { return dateSet[d]; });
        const closes = {};
        Object.keys(byPair).forEach(function (p) {
          const m = {}; byPair[p].forEach(function (b) { m[new Date(b.t * 1000).toISOString().slice(0, 10)] = b.c; });
          let lastV = null;
          closes[p] = days.map(function (d) { if (m[d] != null) lastV = m[d]; return lastV; }); // forward-fill gaps
        });
        const baskets = strengthSeries(closes, dates);
        const out = {};
        Object.keys(baskets).forEach(function (ccy) {
          const bars = baskets[ccy];
          out[ccy] = { kind: "basket", name: ccy + " strength (basket of " + (Object.keys(closes).filter(function (p) { return p.indexOf(ccy) > -1; }).length) + " pairs)", perf: perfOf(bars), tech: technicals(bars), spark: bars.slice(-260).map(function (b) { return Number(b.c.toFixed(2)); }) };
        });
        if (dxy && dxy.bars.length > 30) {
          out.DXY = { kind: "index", name: "U.S. Dollar Index (ICE, real)", perf: perfOf(dxy.bars), tech: technicals(dxy.bars), spark: dxy.bars.slice(-260).map(function (b) { return Number(b.c.toFixed(2)); }), live: dxy.meta && dxy.meta.regularMarketPrice };
        }
        const resp = { strength: out, pairsUsed: Object.keys(closes).length, missing: failed, from: days[0] || null, to: days[days.length - 1] || null, ts: new Date().toISOString(), cached: false };
        if (KV && Object.keys(out).length >= 8) { try { await KV.put(key, JSON.stringify(resp), { expirationTtl: 3600 }); } catch (e) { } }
        return J(resp);
      } catch (e) {
        return J({ error: e.message, strength: {} }, 500);
      }
    }

    /* ── Setup feed for the terminals: POST /setups (site) · GET /setups?k= (EA / cBot) ──
       v11.3 (New features 28.8.26 #3). The site publishes every validated scanner
       and pullback setup here; the MT5 EA and cTrader cBot poll it and draw the
       entry / TP / SL box on the matching chart. TradingView cannot be driven
       this way (no drawing API), which is why the site also offers copy-as-text.
       The read side takes the app key as a query parameter because a terminal
       cannot send custom headers or an Origin. */
    /* ── Open trades: POST /positions?k=<FH_POS_KEY> (bots) · GET /positions (site, X-FH-Pos header) ──
       12.11 (18 Dec 2026). One FxHub Trader instance per platform reports the
       account's open trades (pair, side, lots, entry, profit, line/scanner). Only
       trades — no account number, balance or login. Its own secret, FH_POS_KEY, is
       NOT the app key (that one is visible in the page source); the site keeps it
       in the browser, entered once per device.
       Cost: bots post every 2 min or on change. KV is written only when the trade
       list changes or every 30 min; "last heard" goes to the free edge cache, so a
       busy day stays well inside the free KV write allowance. */
    if (url.pathname === "/positions") {
      try {
        if (!env.FH_POS_KEY) return J({ error: "Open-trade reporting is not configured (missing FH_POS_KEY)." }, 503);
        const pk = req.headers.get("X-FH-Pos") || url.searchParams.get("k") || "";
        if (pk !== env.FH_POS_KEY) return J({ error: "Not authorised." }, 401);
        if (origin && !originOk) return J({ error: "Origin not allowed." }, 403);
        if (!KV) return J({ error: "No KV binding." }, 503);
        const PLATS = ["mt5", "ctrader"];
        const seenKey = function (p) { return new Request(url.origin + "/positions-seen/" + p, { method: "GET" }); };
        if (req.method === "POST") {
          const raw = (await req.text()).slice(0, 12000);
          let body; try { body = JSON.parse(raw); } catch (e) { return J({ error: "Body is not JSON." }, 400); }
          const plat = PLATS.indexOf(String(body.platform || "").toLowerCase()) > -1 ? String(body.platform).toLowerCase() : "";
          if (!plat) return J({ error: "platform must be mt5 or ctrader." }, 400);
          const n = function (v) { const x = parseFloat(v); return isFinite(x) ? x : null; };
          const trades = (Array.isArray(body.trades) ? body.trades : []).slice(0, 60).map(function (t) {
            return { pair: String(t.pair || "").replace(/[^A-Za-z]/g, "").toUpperCase().slice(0, 6),
              dir: /BUY|LONG/i.test(String(t.dir || "")) ? "BUY" : "SELL", lots: n(t.lots), entry: n(t.entry), pl: n(t.pl),
              src: /sync|scan/i.test(String(t.src || "")) ? "scanner" : (/line/i.test(String(t.src || "")) ? "line" : "other"),
              opened: String(t.opened || "").slice(0, 25) };
          }).filter(function (t) { return /^[A-Z]{6}$/.test(t.pair) && t.lots != null; });
          const now = new Date().toISOString();
          const fp = trades.map(function (t) { return t.pair + t.dir + t.lots + "@" + t.entry; }).sort().join("|");
          let prev = null; try { prev = JSON.parse((await KV.get("pos:" + plat)) || "null"); } catch (e) { prev = null; }
          const stale = !prev || (Date.now() - Date.parse(prev.ts || 0)) > 30 * 60000;
          let written = false;
          if (!prev || prev.fp !== fp || stale) {
            await KV.put("pos:" + plat, JSON.stringify({ ts: now, fp: fp, ccy: String(body.ccy || "").slice(0, 3), ver: String(body.ver || "").slice(0, 12), trades: trades }), { expirationTtl: 7 * 86400 });
            written = true;
          }
          try { await caches.default.put(seenKey(plat), new Response(now, { headers: { "Cache-Control": "public, max-age=86400" } })); } catch (e) { }
          return J({ ok: true, platform: plat, trades: trades.length, written: written, ts: now });
        }
        if (req.method === "GET") {
          const out = {};
          for (const p of PLATS) {
            let rec = null; try { rec = JSON.parse((await KV.get("pos:" + p)) || "null"); } catch (e) { rec = null; }
            if (!rec) continue;
            let seen = rec.ts;
            try { const h = await caches.default.match(seenKey(p)); if (h) { const t = await h.text(); if (Date.parse(t) > Date.parse(seen)) seen = t; } } catch (e) { }
            out[p] = { seen: seen, changed: rec.ts, ccy: rec.ccy, ver: rec.ver, trades: rec.trades };
          }
          return J({ ok: true, ts: new Date().toISOString(), platforms: out, version: WORKER_VERSION });
        }
        return J({ error: "Use GET or POST." }, 405);
      } catch (e) { return J({ error: e.message }, 500); }
    }
    if (url.pathname === "/setups" && req.method === "POST") {
      try {
        if (!env.FH_APP_KEY) return J({ error: "Proxy is not configured (missing app key)." }, 503);
        if ((req.headers.get("X-FH-App") || "") !== env.FH_APP_KEY) return J({ error: "Not authorised for this proxy." }, 401);
        if (origin && !originOk) return J({ error: "Origin not allowed." }, 403);
        if (!KV) return J({ error: "No KV binding — setups cannot be stored." }, 503);
        const body = await req.json();
        const src = body.src === "pullback" ? "pullback" : "scanner";
        const list = Array.isArray(body.setups) ? body.setups.slice(0, 12).map(function (s) {
          const pair = String(s.pair || "").replace(/[^A-Za-z]/g, "").toUpperCase();
          const n = function (v) { const x = parseFloat(v); return isFinite(x) ? x : null; };
          /* v11.4 — two fields added for the site's TRADE / CHART buttons.
             mode:"chart" means DRAW ONLY: the terminal must show the box and lines
             but must never place the order, whatever its own order setting says.
             Anything unrecognised falls back to "trade", which is how every
             setup behaved before this existed, so an older site keeps working.
             strength carries the scanner's against/with-strength verdict so a
             later review can test whether the flag predicted anything.
             11.5 — ref is the trade reference (NZDUSDS-141530) that lets a trade
             in the broker's history be traced back to the card that made it.
             Note how this whitelist drops anything it does not name, silently:
             that is exactly how strength went missing through all of 11.3. */
          const mode = String(s.mode || "").toLowerCase() === "chart" ? "chart" : "trade";
          /* 12.3 (15 Oct 2026) — each setup keeps the time it was SENT. Before, the
             whole basket was re-posted on every Send and stamped with the post time,
             so a 23-hour-old setup reached the bots looking brand new. */
          const nowMs = Date.now();
          let at = Date.parse(String(s.at || ""));
          if (!isFinite(at) || at > nowMs + 60000) at = nowMs;
          return { pair: pair, dir: /LONG|BUY/i.test(String(s.dir || "")) ? "LONG" : "SHORT", entry: n(s.entry), sl: n(s.sl), tp: n(s.tp), rr: n(s.rr), prob: String(s.prob || "").slice(0, 12), order: String(s.order || "").slice(0, 16), mode: mode, ref: String(s.ref || "").slice(0, 20), strength: String(s.strength || "").slice(0, 10), strengthWhy: String(s.strengthWhy || "").slice(0, 90), at: new Date(at).toISOString() };
        }).filter(function (s) { return /^[A-Z]{6}$/.test(s.pair) && s.entry != null && s.sl != null && s.tp != null; }) : [];
        const rec = { src: src, ts: new Date().toISOString(), count: list.length, setups: list };
        await KV.put("setups:" + src, JSON.stringify(rec), { expirationTtl: 86400 });
        try { await caches.default.delete(setupsCacheKey(url)); } catch (e) { }
        return J({ ok: true, stored: list.length, src: src, ts: rec.ts });
      } catch (e) { return J({ error: e.message }, 500); }
    }
    /* ── TradingView webhook: POST /tv-hook?k=<FH_TV_KEY> ──
       v11.6 (15.9.26). A TradingView alert whose message is JSON lands here and
       becomes a feed setup with src "tv", so the MT5 EA / cTrader cBot treat it
       exactly like a card sent from the site. TradingView cannot send headers,
       so the password travels in the URL — a separate secret (FH_TV_KEY), not
       the app key that is visible in the page source.
       Message shape (all numbers as numbers or numeric strings):
         { "pair":"EURUSD", "dir":"LONG", "entry":1.1, "sl":1.09, "tp":1.12,
           "mode":"chart"|"trade", "ttl":10, "ref":"LB-0915", "note":"..." }
       or { "action":"clear" } to drop every TradingView setup, or
          { "action":"cancel", "pair":"EURUSD" } to drop that pair's.
       Same pair+dir+entry replaces the earlier copy (a re-fired alert does not
       duplicate). Each setup expires ttl hours after it arrived (default 10,
       max 24) — the London breakout is only valid for a session. Mode defaults
       to chart: nothing from TradingView trades unless the alert says so. */
    if (url.pathname === "/tv-hook" && req.method === "POST") {
      try {
        if (!env.FH_TV_KEY) return J({ error: "Webhook is not configured (missing FH_TV_KEY)." }, 503);
        if ((url.searchParams.get("k") || "") !== env.FH_TV_KEY) return J({ error: "Not authorised." }, 401);
        if (!KV) return J({ error: "No KV binding — setups cannot be stored." }, 503);
        const raw = (await req.text()).slice(0, 4000);
        let body; try { body = JSON.parse(raw); } catch (e) { return J({ error: "Alert message is not JSON.", got: raw.slice(0, 120) }, 400); }
        const cur = tvLive(await KV.get("setups:tv"));
        const now = new Date().toISOString();
        const action = String(body.action || "").toLowerCase();
        const pair = String(body.pair || body.ticker || "").split(":").pop().replace(/[^A-Za-z]/g, "").toUpperCase().slice(0, 6);
        let next = cur;
        if (action === "clear") next = [];
        else if (action === "cancel") next = cur.filter(function (s) { return s.pair !== pair; });
        else {
          const n = function (v) { const x = parseFloat(v); return isFinite(x) ? x : null; };
          const dir = /LONG|BUY/i.test(String(body.dir || "")) ? "LONG" : (/SHORT|SELL/i.test(String(body.dir || "")) ? "SHORT" : "");
          const s = { pair: pair, dir: dir, entry: n(body.entry), sl: n(body.sl), tp: n(body.tp), rr: n(body.rr), prob: String(body.prob || "").slice(0, 12), order: String(body.order || "").slice(0, 16),
            mode: String(body.mode || "").toLowerCase() === "trade" ? "trade" : "chart", ref: String(body.ref || "").slice(0, 20), strength: String(body.strength || "").slice(0, 10), strengthWhy: String(body.note || body.strengthWhy || "").slice(0, 90), at: now };
          if (!/^[A-Z]{6}$/.test(s.pair) || !s.dir || s.entry == null || s.sl == null || s.tp == null) return J({ error: "Need pair (6 letters), dir LONG/SHORT, entry, sl, tp.", got: s }, 400);
          if (s.rr == null) { const risk = Math.abs(s.entry - s.sl); s.rr = risk > 0 ? Number((Math.abs(s.tp - s.entry) / risk).toFixed(2)) : null; }
          /* Signature (John, 15 Sep): every TradingView setup's reference starts
             with TV- so the order comment / label and the journal column say
             where the trade came from. Site refs look like NZDUSDS-141530. */
          if (!/^TV-/i.test(s.ref)) s.ref = ("TV-" + (s.ref || s.pair + "-" + now.slice(5, 16).replace(/[-T:]/g, ""))).slice(0, 20);
          const ttl = Math.min(24, Math.max(1, n(body.ttl) || 10));
          s.expires = new Date(Date.now() + ttl * 3600 * 1000).toISOString();
          const key = function (x) { return x.pair + "|" + x.dir + "|" + x.entry; };
          next = cur.filter(function (x) { return key(x) !== key(s); }).concat([s]).slice(-20);
        }
        await KV.put("setups:tv", JSON.stringify({ ts: now, setups: next }), { expirationTtl: 86400 });
        try { await caches.default.delete(setupsCacheKey(url)); } catch (e) { }
        return J({ ok: true, action: action || "add", live: next.length, ts: now });
      } catch (e) { return J({ error: e.message }, 500); }
    }
    if (url.pathname === "/setups" && req.method === "GET") {
      try {
        if (!env.FH_APP_KEY || (url.searchParams.get("k") || "") !== env.FH_APP_KEY) return J({ error: "Not authorised." }, 401);
        if (!KV) return J({ error: "No KV binding." }, 503);
        /* 11.8 — every bot instance polls this; serve from the edge cache when fresh. */
        const cKey = setupsCacheKey(url);
        let cache = null;
        try { cache = caches.default; const hit = await cache.match(cKey); if (hit) { const h = new Headers(hit.headers); h.set("X-FH-Cache", "hit"); return new Response(hit.body, { status: 200, headers: h }); } } catch (e) { cache = null; }
        const both = await Promise.all([KV.get("setups:scanner"), KV.get("setups:pullback"), KV.get("setups:tv")]);
        const sc = both[0] ? JSON.parse(both[0]) : null, pb = both[1] ? JSON.parse(both[1]) : null;
        const all = [];
        /* 12.3 — a setup keeps its own send time and is dropped once it is older than
           SETUP_MAX_H (the bots do not check age themselves). Records written by an
           older site have no per-setup time and fall back to the record time. */
        const maxMs = SETUP_MAX_H * 3600000, nowT = Date.now();
        let staleDropped = 0;
        const keep = function (s, rec, src) { s.src = src; s.at = s.at || rec.ts; if (nowT - Date.parse(s.at) > maxMs) { staleDropped++; return; } all.push(s); };
        if (sc) sc.setups.forEach(function (s) { keep(s, sc, "scanner"); });
        if (pb) pb.setups.forEach(function (s) { keep(s, pb, "pullback"); });
        /* 11.6 — TradingView setups live in their own record so the site's
           replace-the-basket POST above can never wipe them, and each one
           carries its own timestamp and expiry (see /tv-hook). */
        const tv = tvLive(both[2]);
        tv.forEach(function (s) { s.src = "tv"; all.push(s); });
        const body = JSON.stringify({ ts: new Date().toISOString(), scannerAt: sc ? sc.ts : null, pullbackAt: pb ? pb.ts : null, tvCount: tv.length, maxAgeH: SETUP_MAX_H, staleDropped: staleDropped, setups: all });
        const hdr = { "Content-Type": "application/json", "Cache-Control": "public, max-age=" + SETUPS_CACHE_S, "Access-Control-Allow-Origin": "*", "X-FH-Cache": "miss" };
        if (cache) { try { await cache.put(cKey, new Response(body, { status: 200, headers: hdr })); } catch (e) { } }
        return new Response(body, { status: 200, headers: hdr });
      } catch (e) { return J({ error: e.message }, 500); }
    }

    if (url.pathname === "/api" && req.method === "POST") {
      try {
        if (!env.FH_APP_KEY) return J({ error: "Proxy is not configured (missing app key)." }, 503);
        const key = req.headers.get("X-FH-App") || "";
        if (key !== env.FH_APP_KEY) return J({ error: "Not authorised for this proxy." }, 401);
        if (origin && !originOk) return J({ error: "Origin not allowed." }, 403);

        const body = await req.json();
        const prompt = typeof body.prompt === "string" ? body.prompt : "test";
        if (prompt.length > BUDGET.maxPromptChars) return J({ error: "Prompt too long." }, 413);
        /* 12.10 (17 Dec 2026) — up to 4 pictures in one call (Trade idea review: chart,
           second timeframe, calendar, IQ card). body.image (one picture) still works. */
        const imgs = Array.isArray(body.images)
          ? body.images.filter(x => x && typeof x.data === "string" && x.data).slice(0, 4).map(x => ({ data: x.data, mimeType: x.mimeType || "image/jpeg" }))
          : (body.image ? [{ data: String(body.image), mimeType: body.mimeType || "image/png" }] : []);
        if (imgs.some(x => x.data.length > BUDGET.maxImageBytes)) {
          return J({ error: "That image is too large — please crop or downscale it below about 1MB." }, 413);
        }
        if (imgs.reduce((n, x) => n + x.data.length, 0) > BUDGET.maxImageBytes * 3) {
          return J({ error: "Those pictures are too large together — use fewer or smaller ones." }, 413);
        }
        /* Raised from 3000 (19.8.26): the scanners were being cut off mid-setup at
           the old ceiling, which is what produced the half-rendered "ENTRY TRI"
           card. Output tokens are still bounded by BUDGET.outTokens per day. */
        const maxTokens = Math.max(300, Math.min(3500, parseInt(body.maxTokens, 10) || 1200));
        const ALLOWED = ["claude-haiku-4-5", "claude-sonnet-4-6", "claude-sonnet-5"];
        const model = ALLOWED.indexOf(body.model) > -1 ? body.model : "claude-haiku-4-5";
        const useSearch = body.webSearch === true && !imgs.length;
        const tools = useSearch ? [{ type: "web_search_20250305", name: "web_search" }] : [];
        const wantJson = body.expectJson === true;

        /* ── Shared reply cache (the main saving) ──────────────────────────────
           Keyed by the exact prompt, so the daily analysis you already paid for on
           your phone is free on your laptop, and clearing your browser no longer
           re-bills it. Images are never cached (large, and always one-off). */
        const ck = typeof body.ck === "string" ? body.ck.slice(0, 80).replace(/[^\w:.\-]/g, "") : "";
        let cacheKey = null;
        if (KV && !imgs.length && body.noCache !== true) {
          cacheKey = "ai:" + (ck ? ck + ":" : "") + model + ":" + (useSearch ? "s" : "n") + ":" + (await sha256(prompt));
          try {
            const hit = await KV.get(cacheKey, { type: "json" });
            if (hit && (hit.text || hit.json != null)) {
              return J({
                text: hit.text || "", json: hit.json != null ? hit.json : null, jsonError: null,
                usage: null, model: hit.model || model, searched: !!hit.searched, cached: true, at: hit.at || null
              });
            }
          } catch (e) { /* a cache miss must never block the call */ }
        }

        /* ── Budget + rate limit ── */
        const day = brisbaneDay(), bKey = "budget:" + day;
        let spend = { calls: 0, searches: 0, inTokens: 0, outTokens: 0 };
        if (KV) {
          try { spend = Object.assign(spend, JSON.parse((await KV.get(bKey)) || "{}")); } catch (e) { }
          if (spend.calls >= BUDGET.calls) {
            return J({ error: "Daily AI budget reached (" + BUDGET.calls + " calls). Cached panels still work; the budget resets at midnight AEST." }, 429);
          }
          if (useSearch && spend.searches >= BUDGET.searches) {
            return J({ error: "Daily web-search budget reached. Try again after midnight AEST, or refresh a panel that does not need live search." }, 429);
          }
          if (spend.inTokens >= BUDGET.inTokens || spend.outTokens >= BUDGET.outTokens) {
            return J({ error: "Daily AI token budget reached. It resets at midnight AEST." }, 429);
          }
          const ip = req.headers.get("CF-Connecting-IP") || "unknown";
          const ipKey = "ipq:" + (await sha256(ip)).slice(0, 16) + ":" + brisbaneHour();
          let ipCount = 0;
          try { ipCount = parseInt((await KV.get(ipKey)) || "0", 10) || 0; } catch (e) { }
          if (ipCount >= BUDGET.ipCallsPerHour) {
            return J({ error: "Too many AI requests from this connection in the last hour. Please wait a few minutes." }, 429);
          }
          try { await KV.put(ipKey, String(ipCount + 1), { expirationTtl: 7200 }); } catch (e) { }
        }

        let messageContent;
        if (imgs.length) {
          messageContent = imgs.map(x => ({ type: "image", source: { type: "base64", media_type: x.mimeType, data: x.data } }))
            .concat([{ type: "text", text: prompt || "Analyse this image." }]);
        } else {
          messageContent = prompt;
        }

        const resp = await fetch("https://api.anthropic.com/v1/messages", {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "x-api-key": env.ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
            "anthropic-beta": "web-search-2025-03-05"
          },
          body: JSON.stringify(Object.assign(
            { model: model, max_tokens: maxTokens, tools: tools, messages: [{ role: "user", content: messageContent }] },
            /* v11.9: Sonnet 5 thinks by default and the thinking is billed against
               max_tokens — on a heavy Ask IQ question it spent all 1,800 tokens
               thinking and returned NO text ("The AI sent back an empty reply").
               These prompts are self-contained analysis; turn thinking off. */
            model === "claude-sonnet-5" ? { thinking: { type: "disabled" } } : {}))
        });
        const data = await resp.json();

        /* Record the spend before anything can throw, so a failed parse still counts. */
        if (KV) {
          const u = (data && data.usage) || {};
          const next = {
            calls: (spend.calls || 0) + 1,
            searches: (spend.searches || 0) + (useSearch ? 1 : 0),
            inTokens: (spend.inTokens || 0) + (u.input_tokens || 0),
            outTokens: (spend.outTokens || 0) + (u.output_tokens || 0),
            ts: new Date().toISOString()
          };
          try { await KV.put(bKey, JSON.stringify(next), { expirationTtl: 40 * 86400 }); } catch (e) { }
        }

        if (data && data.error) return J({ error: data.error.message }, 400);
        let text = "";
        if (data && data.content && Array.isArray(data.content)) {
          let lastNonText = -1;
          for (let i = 0; i < data.content.length; i++) if (data.content[i].type !== "text") lastNonText = i;
          for (let i2 = lastNonText + 1; i2 < data.content.length; i2++) if (data.content[i2].type === "text") text += data.content[i2].text;
          if (text.replace(/\s/g, "") === "") {
            for (let i3 = 0; i3 < data.content.length; i3++) if (data.content[i3].type === "text") text += data.content[i3].text;
          }
        }
        /* v11.3: a reply cut off at max_tokens cannot contain a complete outer
           object — extractJson would otherwise return the first INNER object that
           happens to close (one pair), which the caller then mistakes for the
           answer. Report it as a truncation so the client can retry leaner. */
        if (body.expectJson === true && data && data.stop_reason === "max_tokens") {
          return J({ text: text, json: null, jsonError: "truncated at max_tokens", stop: "max_tokens", usage: data.usage || null, model: model, searched: useSearch, cached: false });
        }
        /* D3: when the caller asks for structured output (body.expectJson), pull the
           JSON value out of the reply and return it parsed. This is the real fix for
           AI narration and [cite_start]/[1] tags leaking into the news list: the news
           renderer consumes `json`, never the prose. Regex-stripping prose was tried
           in earlier revisions and does not hold — do not go back to it. */
        let parsed = null, jsonError = null;
        if (wantJson) {
          parsed = extractJson(text);
          if (parsed == null) jsonError = "model did not return parsable JSON";
        }

        /* Only cache a usable reply — never a refusal or an unparsable one, or the
           cache would serve the failure for hours and hide the real answer. */
        /* 12.3 — a reply cut off at max_tokens is never cached (it was, for text). */
        const usable = (data && data.stop_reason === "max_tokens") ? false : (wantJson ? (parsed != null) : (text && text.replace(/\s/g, "").length > 40));
        const genAt = new Date().toISOString();
        if (KV && cacheKey && usable) {
          try {
            await KV.put(cacheKey, JSON.stringify({ text: text, json: parsed, model: model, searched: useSearch, at: genAt }),
              { expirationTtl: ttlFor(ck) });
          } catch (e) { /* best effort */ }
        }

        return J({
          text: text, json: parsed, jsonError: jsonError, stop: data && data.stop_reason ? data.stop_reason : null,
          usage: data.usage || null, model: model, searched: useSearch, cached: false, at: genAt
        });
      } catch (e) {
        return J({ error: e.message }, 500);
      }
    }

    /* ── 12.0 daily system check (Amendments 20 item 3) ──
       GET /syscheck → last result (no secrets in it, so open like the data routes).
       POST /syscheck/run (X-FH-App) → run it now; the site's "Run check now" button. */
    if (url.pathname === "/syscheck" && req.method === "GET") {
      let last = null, hist = [];
      if (KV) {
        try { last = JSON.parse((await KV.get("syscheck:last")) || "null"); } catch (e) { }
        try { hist = JSON.parse((await KV.get("syscheck:hist")) || "[]"); } catch (e) { }
      }
      return J({ last: last, history: hist, version: WORKER_VERSION });
    }
    if (url.pathname === "/syscheck/run" && req.method === "POST") {
      if (!env.FH_APP_KEY || (req.headers.get("X-FH-App") || "") !== env.FH_APP_KEY) return J({ error: "Not authorised for this proxy." }, 401);
      if (origin && !originOk) return J({ error: "Origin not allowed." }, 403);
      const res = await runSystemCheck(env, "manual");
      return J({ last: res });
    }

    return J({ error: "unknown endpoint: " + url.pathname }, 404);
  },

  /* Cloudflare cron trigger (schedule set on the worker: weekdays 07:40 AEST). */
  async scheduled(event, env, ctx) {
    ctx.waitUntil(runSystemCheck(env, "daily"));
  }
};

/* ── 12.0 System check ────────────────────────────────────────────────────────
   Calls every route the site depends on THROUGH THE WORKER'S OWN HANDLER (no
   network hop, same code path a visitor hits) and judges each reply on content,
   not just HTTP 200 — "200 with an empty list" is exactly the kind of fault that
   used to reach John first. One real AI question is included because the empty-
   reply fault of Sep–Oct 2026 only showed on a realistic, heavy prompt. */
async function runSystemCheck(env, trigger) {
  const handler = WORKER_DEFAULT.fetch;
  const base = "https://forexproxy.internal";
  const hdrs = { "Origin": "https://jlivo-ovilj.github.io", "X-FH-App": env.FH_APP_KEY || "" };
  const call = async function (path, init) {
    const t0 = Date.now();
    try {
      const r = await handler(new Request(base + path, Object.assign({ headers: hdrs }, init || {})), env);
      let d = null; try { d = await r.json(); } catch (e) { }
      return { status: r.status, d: d, ms: Date.now() - t0 };
    } catch (e) { return { status: 0, d: { error: String(e && e.message || e) }, ms: Date.now() - t0 }; }
  };
  const P7 = "EURUSD,GBPUSD,USDJPY,AUDUSD,USDCAD,USDCHF,NZDUSD";
  const tests = [
    ["Live prices", "/price?pairs=" + P7, null, function (d) {
      const n = d && d.quotes ? Object.keys(d.quotes).length : 0;
      return { ok: n >= 6, note: n + " of 7 pairs priced" };
    }],
    ["Morning briefing", "/briefing?pairs=" + P7, null, function (d) {
      const st = d && d.stats ? Object.values(d.stats) : [];
      const withMove = st.filter(function (x) { return x && (x.prevDayMovePips != null); }).length;
      return { ok: st.length >= 6 && withMove >= 5, note: st.length + " pairs, " + withMove + " with a previous-session move" + (st[0] && st[0].marketClosed ? " (market closed)" : "") };
    }],
    ["Currency indices", "/strength", null, function (d) {
      const s = d && d.strength ? d.strength : {};
      const good = ["USD", "EUR", "GBP", "JPY", "AUD", "NZD", "CAD", "CHF"].filter(function (c) { return s[c] && s[c].tech && s[c].tech.ok; }).length;
      return { ok: good === 8, note: good + " of 8 currency baskets calculated" };
    }],
    ["Technicals", "/tech?tf=1d&pairs=EURUSD,USDJPY,GBPUSD", null, function (d) {
      const t = d && d.tech ? Object.keys(d.tech).length : 0;
      return { ok: t >= 2, note: t + " of 3 pairs rated" };
    }],
    ["Economic calendar", "/calendar?w=thisweek", null, function (d) {
      const n = d && d.events ? d.events.length : 0;
      return { ok: n > 0, note: n + " events" + (d && d.stale ? " (stale copy: " + (d.error || "") + ")" : "") + (d && d.src ? " · " + d.src : "") };
    }],
    ["Setups feed (bots)", "/setups?k=" + encodeURIComponent(env.FH_APP_KEY || ""), null, function (d, st) {
      return { ok: st === 200 && !(d && d.error), note: st === 200 ? "reachable" : ((d && d.error) || "HTTP " + st) };
    }],
    ["AI (Ask IQ / scanners)", "/api", {
      method: "POST",
      body: JSON.stringify({
        model: "claude-sonnet-5", maxTokens: 900, noCache: true,
        prompt: "System check. Using only this data, rank these four pairs by how independent they are of each other and give a short markdown table with one reason each. 30-day correlations: EUR/USD vs GBP/USD 0.84, EUR/USD vs USD/JPY -0.42, EUR/USD vs AUD/NZD 0.05, GBP/USD vs USD/JPY -0.35, GBP/USD vs AUD/NZD 0.11, USD/JPY vs AUD/NZD -0.08."
      })
    }, function (d) {
      const len = d && d.text ? String(d.text).replace(/\s/g, "").length : 0;
      const think = d && d.usage && d.usage.output_tokens_details ? d.usage.output_tokens_details.thinking_tokens : null;
      return { ok: len >= 150, note: len >= 150 ? "answered (" + len + " chars)" : ("EMPTY/short reply" + (d && d.error ? ": " + d.error : "") + (think ? " · " + think + " thinking tokens" : "") + (d && d.stop ? " · stop " + d.stop : "")) };
    }]
  ];
  const results = [];
  for (let i = 0; i < tests.length; i++) {
    const t = tests[i];
    const r = await call(t[1], t[2]);
    let v;
    try { v = r.status === 200 ? t[3](r.d, r.status) : { ok: false, note: (r.d && r.d.error) || ("HTTP " + r.status) }; }
    catch (e) { v = { ok: false, note: "check failed: " + e.message }; }
    results.push({ name: t[0], ok: !!v.ok, note: v.note, ms: r.ms });
  }
  const failed = results.filter(function (x) { return !x.ok; }).map(function (x) { return x.name; });
  const out = { ts: new Date().toISOString(), trigger: trigger, version: WORKER_VERSION, ok: failed.length === 0, failed: failed, results: results };
  const KV = env.FH_KV || null;
  if (KV) {
    try { await KV.put("syscheck:last", JSON.stringify(out)); } catch (e) { }
    try {
      let hist = JSON.parse((await KV.get("syscheck:hist")) || "[]");
      hist.unshift({ ts: out.ts, ok: out.ok, failed: failed, trigger: trigger });
      await KV.put("syscheck:hist", JSON.stringify(hist.slice(0, 20)));
    } catch (e) { }
  }
  return out;
}
export default WORKER_DEFAULT;
