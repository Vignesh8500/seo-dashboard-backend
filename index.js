
const crypto = require('crypto');
const dns = require('dns');
dns.setServers(['8.8.8.8', '8.8.4.4']);
require('dotenv').config();
const mongoose = require('mongoose');
const express = require('express');
const cors = require('cors');
const jwt = require('jsonwebtoken');
const bcrypt = require('bcrypt');
const rateLimit = require('express-rate-limit');
const { Client, Snapshot, User, Digest } = require('./models');   //added digest
const axios = require('axios');
const cron = require('node-cron');
const { google } = require('googleapis');
const { BetaAnalyticsDataClient } = require('@google-analytics/data');
const Anthropic = require('@anthropic-ai/sdk');


// ---------- SETUP ----------
const app = express();
if (!process.env.JWT_SECRET) {
  console.error('JWT_SECRET is not set. Add it to your .env file.');
  process.exit(1);
}
app.set('trust proxy', 1); // Render runs behind a proxy; needed for correct client IPs
app.use(cors());
app.use(express.json());

// const db = new Database('data.db');
// db.exec(`
//   CREATE TABLE IF NOT EXISTS clients (
//     id INTEGER PRIMARY KEY AUTOINCREMENT,
//     name TEXT NOT NULL,
//     ga4_property_id TEXT NOT NULL,
//     gsc_site_url TEXT NOT NULL,
//     semrush_domain TEXT,
//     status TEXT DEFAULT 'pending',
//     created_at TEXT DEFAULT (datetime('now'))
//   );
//   CREATE TABLE IF NOT EXISTS snapshots (
//     client_id INTEGER PRIMARY KEY,
//     data TEXT,
//     insights TEXT,
//     updated_at TEXT,
//     FOREIGN KEY (client_id) REFERENCES clients(id)
//   );
// `);

mongoose.connect(process.env.MONGODB_URI)
  .then(() => console.log('MongoDB connected'))
  .catch(err => console.error('MongoDB connection error:', err.message));

const analyticsClient = new BetaAnalyticsDataClient({
  keyFilename: process.env.GOOGLE_SERVICE_ACCOUNT_KEY_PATH,
});

const googleAuth = new google.auth.GoogleAuth({
  keyFile: process.env.GOOGLE_SERVICE_ACCOUNT_KEY_PATH,
  scopes: ['https://www.googleapis.com/auth/webmasters.readonly'],
});

const anthropic = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY });

// ---------- DATA FETCHERS ----------

async function getTrafficData(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'date' }],
    metrics: [{ name: 'sessions' }, { name: 'activeUsers' }, { name: 'keyEvents' }],
  });
  if (!response.rows) return [];

  const rows = response.rows.map(row => ({
    date: row.dimensionValues[0].value,
    sessions: Number(row.metricValues[0].value),
    users: Number(row.metricValues[1].value),
    conversions: Number(row.metricValues[2].value),
  }));

  rows.sort((a, b) => a.date.localeCompare(b.date));
  console.log('Traffic dates in order:', rows.map(r => r.date).join(', '));
  return rows;
}

async function getAcquisitionData(propertyId) {
  // Channel-level grouping (Organic Search, Organic Social, Paid Social, Direct, Referral, etc.)
  const [channelResponse] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'sessionDefaultChannelGroup' }],
    metrics: [{ name: 'sessions' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
  });

  // Source/medium detail (google/organic, linkedin.com/referral, instagram/paid social, etc.)
  const [sourceResponse] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'sessionSource' }, { name: 'sessionMedium' }],
    metrics: [{ name: 'sessions' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
    limit: 15,
  });

  const channels = (channelResponse.rows || []).map(row => ({
    channel: row.dimensionValues[0].value,
    sessions: Number(row.metricValues[0].value),
  }));

  const sources = (sourceResponse.rows || []).map(row => ({
    source: row.dimensionValues[0].value,
    medium: row.dimensionValues[1].value,
    sessions: Number(row.metricValues[0].value),
  }));

  return { channels, sources };
}

async function getDeviceData(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'deviceCategory' }],
    metrics: [{ name: 'sessions' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
  });
  if (!response.rows) return [];
  return response.rows.map(row => ({
    device: row.dimensionValues[0].value, // "desktop" | "mobile" | "tablet"
    sessions: Number(row.metricValues[0].value),
  }));
}

async function getSearchData(siteUrl) {
  const authClient = await googleAuth.getClient();
  const searchconsole = google.searchconsole({ version: 'v1', auth: authClient });
  const end = new Date();
  const start = new Date();
  start.setDate(start.getDate() - 28);
  const fmt = d => d.toISOString().split('T')[0];

  const res = await searchconsole.searchanalytics.query({
    siteUrl,
    requestBody: {
      startDate: fmt(start),
      endDate: fmt(end),
      dimensions: ['query'],
      rowLimit: 15,
    },
  });
  return res.data.rows || [];
}

async function getDomainOverview(domain) {
  const res = await axios.get('https://api.semrush.com/', {
    params: {
      type: 'domain_ranks',
      key: process.env.SEMRUSH_API_KEY,
      domain,
      database: 'us',
      export_columns: 'Dn,Rk,Or,Ot,Oc,Ad',
    },
  });
  const text = res.data.trim();
  if (!text || text.startsWith('ERROR')) throw new Error(text || 'Empty Semrush response');
  const [header, ...rows] = text.split('\n');
  const keys = header.split(';');
  return rows.map(row => {
    const vals = row.split(';');
    return Object.fromEntries(keys.map((k, i) => [k, vals[i]]));
  });
}

async function generateInsights(data) {
  const semrushNote = data.semrushStatus === 'ok'
    ? ''
    : '\n\nNote: Semrush data is not connected for this client — do not comment on its absence, just analyze the other sources.';

  try {
    const msg = await anthropic.messages.create({
      model: 'claude-sonnet-5',
      max_tokens: 2000,
      messages: [{
        role: 'user',
        content: `You are an SEO analyst. Given this GA4 traffic, GA4 events, Search Console query, and indexing data, write a concise summary (max 220 words) covering: key trends, any anomalies, indexing issues if notIndexed is high relative to submitted, and 3 concrete action items.${semrushNote}\n\nData:\n${JSON.stringify(data)} Note: "conversions" counts GA4 key events. If it is 0, do not treat that as a funnel failure; say that key events may not be configured in GA4 and suggest marking the relevant events.`,
      }],
    });
    return msg.content[0].text;
  } catch (e) {
    console.error('Claude insights failed:', e.message);
    return `Insights unavailable right now (${e.status === 400 ? 'Anthropic billing/credit issue' : 'API error'}). Data below is still current.`;
  }
}

async function refreshClient(client) {
  const [traffic, search, events, indexing, acquisition, devices, countries, topPages, pageBreakdown, pageKeywords] = await Promise.all([
    getTrafficData(client.ga4PropertyId),
    getSearchData(client.gscSiteUrl),
    getEventsData(client.ga4PropertyId),
    getIndexingStatus(client.gscSiteUrl).catch(e => { console.error(`Indexing failed for ${client.name}:`, e.message); return null; }),
    getAcquisitionData(client.ga4PropertyId).catch(e => { console.error(`Acquisition failed for ${client.name}:`, e.message); return { channels: [], sources: [] }; }),
    getDeviceData(client.ga4PropertyId).catch(e => { console.error(`Device data failed for ${client.name}:`, e.message); return []; }),
    getCountryData(client.ga4PropertyId).catch(e => { console.error(`Country data failed for ${client.name}:`, e.message); return []; }),
    getTopPages(client.ga4PropertyId).catch(e => { console.error(`Top pages failed for ${client.name}:`, e.message); return []; }),
    getPageBreakdown(client.ga4PropertyId).catch(e => { console.error(`Page breakdown failed for ${client.name}:`, e.message); return {}; }),
    getPageKeywords(client.gscSiteUrl).catch(e => { console.error(`Page keywords failed for ${client.name}:`, e.message); return {}; }),
  ]);

  const cmsEnd = fmtDate(new Date());
  const cmsStart = fmtDate(addDays(parseDate(cmsEnd), -27));
  const workDone = await getCmsWorkDone(client, cmsStart, cmsEnd).catch(e => {
    console.error(`CMS fetch failed for ${client.name}:`, e.message);
    return { connected: !!client.cmsApiKeyEnc, platform: client.cmsPlatform || null, published: [], updated: [], error: e.message };
  });

  let domain = null;
  let semrushStatus = 'not_added';
  if (client.semrushDomain) {
    try {
      domain = await getDomainOverview(client.semrushDomain);
      semrushStatus = 'ok';
    } catch (e) {
      semrushStatus = 'error';
      console.error(`Semrush fetch failed for ${client.name}:`, e.message);
    }
  }

  const blogPages = topPages.map(p => {
    const match = Object.entries(pageKeywords).find(([url]) => url.endsWith(p.path));
    return {
      ...p,
      topSources: pageBreakdown[p.path]?.topSources || [],
      topDevices: pageBreakdown[p.path]?.topDevices || [],
      topKeywords: match ? match[1] : [],
    };
  });

  const data = { traffic, search, events, indexing, acquisition, devices, countries, blogPages, domain, semrushStatus, workDone };
  const insights = await generateInsights(data);

  await Snapshot.findOneAndUpdate(
    { clientId: client._id },
    { clientId: client._id, data, insights, updatedAt: new Date() },
    { upsert: true, new: true }
  );

  return { data, insights };
}



async function getEventsData(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'eventName' }],
    metrics: [{ name: 'eventCount' }],
    orderBys: [{ metric: { metricName: 'eventCount' }, desc: true }],
    limit: 50, // GA4's practical ceiling for distinct event names on most properties
  });
  if (!response.rows) return [];
  return response.rows.map(row => ({
    name: row.dimensionValues[0].value,
    count: Number(row.metricValues[0].value),
  }));
}

async function getIndexingStatus(siteUrl) {
  const authClient = await googleAuth.getClient();
  const searchconsole = google.searchconsole({ version: 'v1', auth: authClient });

  const res = await searchconsole.sitemaps.list({ siteUrl });
  const sitemaps = res.data.sitemap || [];

  let submitted = 0;
  sitemaps.forEach(sm => {
    (sm.contents || []).forEach(c => {
      submitted += Number(c.submitted || 0);
    });
  });

  return {
    submitted,
    sitemapCount: sitemaps.length,
    lastSubmitted: sitemaps[0]?.lastSubmitted || null,
  };
}

// Sessions by country — powers the map
async function getCountryData(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'country' }],
    metrics: [{ name: 'sessions' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
    limit: 250,
  });
  if (!response.rows) return [];
  return response.rows.map(row => ({
    country: row.dimensionValues[0].value,
    sessions: Number(row.metricValues[0].value),
  }));
}

// Top pages by traffic — the base list for the Blog Pages section
// Top blog pages by traffic
async function getTopPages(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'pagePath' }],
    metrics: [{ name: 'sessions' }, { name: 'screenPageViews' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
    limit: 200, // pull wide, then filter down to blog posts only
  });
  if (!response.rows) return [];

  return response.rows
    .map(row => ({
      path: row.dimensionValues[0].value,
      sessions: Number(row.metricValues[0].value),
      pageViews: Number(row.metricValues[1].value),
    }))
    .filter(p => p.path.startsWith('/blog'))
    .slice(0, 25);
}

// Per-page source + device breakdown, filtered to blog pages
async function getPageBreakdown(propertyId) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: '28daysAgo', endDate: 'today' }],
    dimensions: [{ name: 'pagePath' }, { name: 'sessionSource' }, { name: 'deviceCategory' }],
    metrics: [{ name: 'sessions' }],
    orderBys: [{ metric: { metricName: 'sessions' }, desc: true }],
    limit: 5000,
  });
  if (!response.rows) return {};

  const byPage = {};
  response.rows.forEach(row => {
    const path = row.dimensionValues[0].value;
    if (!path.startsWith('/blog')) return; // skip non-blog pages entirely

    const source = row.dimensionValues[1].value;
    const device = row.dimensionValues[2].value;
    const sessions = Number(row.metricValues[0].value);

    if (!byPage[path]) byPage[path] = { sources: {}, devices: {} };
    byPage[path].sources[source] = (byPage[path].sources[source] || 0) + sessions;
    byPage[path].devices[device] = (byPage[path].devices[device] || 0) + sessions;
  });

  const result = {};
  Object.entries(byPage).forEach(([path, { sources, devices }]) => {
    result[path] = {
      topSources: Object.entries(sources).sort((a, b) => b[1] - a[1]).slice(0, 3).map(([name, sessions]) => ({ name, sessions })),
      topDevices: Object.entries(devices).sort((a, b) => b[1] - a[1]).slice(0, 3).map(([name, sessions]) => ({ name, sessions })),
    };
  });
  return result;
}

// Top search queries per blog page, from GSC
async function getPageKeywords(siteUrl) {
  const authClient = await googleAuth.getClient();
  const searchconsole = google.searchconsole({ version: 'v1', auth: authClient });
  const end = new Date();
  const start = new Date();
  start.setDate(start.getDate() - 28);
  const fmt = d => d.toISOString().split('T')[0];

  const res = await searchconsole.searchanalytics.query({
    siteUrl,
    requestBody: {
      startDate: fmt(start),
      endDate: fmt(end),
      dimensions: ['page', 'query'],
      rowLimit: 5000,
    },
  });

  const byPage = {};
  (res.data.rows || []).forEach(row => {
    const [page, query] = row.keys;
    // page here is a full URL (https://site.com/blog/...), so check it contains /blog
    if (!page.includes('/blog')) return;
    if (!byPage[page]) byPage[page] = [];
    byPage[page].push({ query, clicks: row.clicks });
  });

  const result = {};
  Object.entries(byPage).forEach(([page, queries]) => {
    result[page] = queries.sort((a, b) => b.clicks - a.clicks).slice(0, 3);
  });
  return result;
}

// ---------- AUTH ----------

const loginLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  limit: 10,
  standardHeaders: true,
  legacyHeaders: false,
  message: { message: 'Too many login attempts. Try again in 15 minutes.' },
});

// Verifies the token AND re-checks the user in the database, so deleting
// a user (or changing their role) takes effect immediately.
async function requireAuth(req, res, next) {
  const header = req.headers.authorization || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  if (!token) return res.status(401).json({ message: 'Not authenticated.' });

  try {
    const payload = jwt.verify(token, process.env.JWT_SECRET);
    const user = await User.findById(payload.id);
    if (!user) return res.status(401).json({ message: 'Account no longer exists.' });
    req.user = {
  id: user._id.toString(), username: user.username, role: user.role,
  allClients: user.role === 'admin' || user.allClients !== false,
  clientIds: (user.clientIds || []).map(String),
};
    next();
  } catch {
    return res.status(401).json({ message: 'Session expired. Please log in again.' });
  }
}

function requireAdmin(req, res, next) {
  if (req.user?.role !== 'admin') {
    return res.status(403).json({ message: 'Admin access required.' });
  }
  next();
}

function canAccessClient(user, clientId) {
  return user.allClients || user.clientIds.includes(String(clientId));
}

function requireClientAccess(req, res, next) {
  if (!canAccessClient(req.user, req.params.clientId)) {
    return res.status(403).json({ message: 'You do not have access to this client.' });
  }
  next();
}

app.post('/api/auth/login', loginLimiter, async (req, res) => {
  const username = String(req.body.username || '').trim().toLowerCase();
  const password = String(req.body.password || '');
  if (!username || !password) {
    return res.status(400).json({ message: 'Username and password are required.' });
  }

  const user = await User.findOne({ username });
  const valid = user && await bcrypt.compare(password, user.passwordHash);
  if (!valid) return res.status(401).json({ message: 'Invalid username or password.' });

  const token = jwt.sign({ id: user._id.toString() }, process.env.JWT_SECRET, { expiresIn: '7d' });
  res.json({ token, user: { username: user.username, role: user.role } });
});

app.get('/api/auth/me', requireAuth, (req, res) => {
  res.json({ username: req.user.username, role: req.user.role });
});

// ----- Admin: manage user accounts -----

app.get('/api/users', requireAuth, requireAdmin, async (req, res) => {
  const users = await User.find().sort({ createdAt: 1 });
  res.json(users.map(u => ({
  id: u._id, username: u.username, role: u.role, createdAt: u.createdAt,
  allClients: u.role === 'admin' || u.allClients !== false,
  clientIds: (u.clientIds || []).map(String),
})));
});

app.post('/api/users', requireAuth, requireAdmin, async (req, res) => {
  const username = String(req.body.username || '').trim().toLowerCase();
  const password = String(req.body.password || '');
  const role = req.body.role === 'admin' ? 'admin' : 'user';

  if (username.length < 3) return res.status(400).json({ message: 'Username must be at least 3 characters.' });
  if (password.length < 8) return res.status(400).json({ message: 'Password must be at least 8 characters.' });
  if (await User.findOne({ username })) return res.status(409).json({ message: 'That username is already taken.' });

  const user = await User.create({
  username,
  passwordHash: await bcrypt.hash(password, 12),
  role,
  allClients: role === 'admin', // new regular users start with no clients until you assign them
  clientIds: [],
});
  res.json({ id: user._id, username: user.username, role: user.role });
});

app.patch('/api/users/:id/password', requireAuth, requireAdmin, async (req, res) => {
  const password = String(req.body.password || '');
  if (password.length < 8) return res.status(400).json({ message: 'Password must be at least 8 characters.' });
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'User not found.' });

  const user = await User.findById(req.params.id);
  if (!user) return res.status(404).json({ message: 'User not found.' });

  user.passwordHash = await bcrypt.hash(password, 12);
  await user.save();
  res.json({ status: 'ok' });
});

app.delete('/api/users/:id', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'User not found.' });
  if (req.params.id === req.user.id) return res.status(400).json({ message: "You can't delete your own account." });
  await User.findByIdAndDelete(req.params.id);
  res.json({ status: 'ok' });
});

app.put('/api/users/:id/access', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'User not found.' });
  const user = await User.findById(req.params.id);
  if (!user) return res.status(404).json({ message: 'User not found.' });
  if (user.role === 'admin') return res.status(400).json({ message: 'Admins can already view every client.' });

  const ids = Array.isArray(req.body.clientIds) ? [...new Set(req.body.clientIds.map(String))] : [];
  if (!ids.every(id => mongoose.isValidObjectId(id))) return res.status(400).json({ message: 'Invalid client selection.' });
  if (ids.length && (await Client.countDocuments({ _id: { $in: ids } })) !== ids.length) {
    return res.status(400).json({ message: 'One of the selected clients no longer exists.' });
  }

  user.allClients = req.body.allClients === true;
  user.clientIds = ids;
  await user.save();
  res.json({ status: 'ok' });
});


// ---------- COMPARISON ("What changed") ----------

class HttpError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

const DAY_MS = 86400000;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const fmtDate = d => d.toISOString().slice(0, 10);
const parseDate = s => new Date(`${s}T00:00:00Z`);
const addDays = (d, n) => new Date(d.getTime() + n * DAY_MS);
const pctChange = (cur, prev) => (prev > 0 ? ((cur - prev) / prev) * 100 : cur > 0 ? null : 0);

function clampNum(value, fallback, min, max) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

// Turns ?days=28 or ?start=&end= into the selected range plus the equal-length range before it
function resolveRange(q) {
  const today = parseDate(fmtDate(new Date()));
  let start, end;

  if (q.start || q.end) {
    if (!DATE_RE.test(q.start || '') || !DATE_RE.test(q.end || '')) {
      throw new HttpError(400, 'Pick both a start and an end date.');
    }
    start = parseDate(q.start);
    end = parseDate(q.end);
    if (isNaN(start) || isNaN(end)) throw new HttpError(400, 'That date is not valid.');
  } else {
    const days = [7, 28, 90].includes(Number(q.days)) ? Number(q.days) : 28;
    end = addDays(today, -1);
    start = addDays(end, -(days - 1));
  }

  if (start > end) throw new HttpError(400, 'Start date must be before the end date.');
  if (end >= today) throw new HttpError(400, 'End date must be before today.');
  const len = Math.round((end - start) / DAY_MS) + 1;
  if (len > 365) throw new HttpError(400, 'Pick a range of 365 days or less.');

  const prevEnd = addDays(start, -1);
  const prevStart = addDays(prevEnd, -(len - 1));
  return { start: fmtDate(start), end: fmtDate(end), prevStart: fmtDate(prevStart), prevEnd: fmtDate(prevEnd), len };
}

// Search Console data lags ~3 days. Shift the whole window earlier so both periods stay complete.
function shiftForGsc(r) {
  const limit = addDays(parseDate(fmtDate(new Date())), -3);
  const end = parseDate(r.end);
  if (end <= limit) return { ...r, shiftedDays: 0 };
  const shift = Math.round((end - limit) / DAY_MS);
  const mv = s => fmtDate(addDays(parseDate(s), -shift));
  return { start: mv(r.start), end: mv(r.end), prevStart: mv(r.prevStart), prevEnd: mv(r.prevEnd), len: r.len, shiftedDays: shift };
}

async function getGa4Totals(propertyId, start, end) {
  const [response] = await analyticsClient.runReport({
    property: `properties/${propertyId}`,
    dateRanges: [{ startDate: start, endDate: end }],
    metrics: [{ name: 'sessions' }, { name: 'activeUsers' }, { name: 'keyEvents' }],
  });
  const row = response.rows?.[0];
  const v = i => Number(row?.metricValues?.[i]?.value || 0);
  return { sessions: v(0), users: v(1), keyEvents: v(2) };
}

// No dimensions = one totals row. With dimensions, pages through up to 75k rows.
async function gscQuery(siteUrl, start, end, dimensions = [], country = null) {
  const authClient = await googleAuth.getClient();
  const sc = google.searchconsole({ version: 'v1', auth: authClient });
  const PAGE = 25000;
  const rows = [];
  const countryFilter = country && country !== 'ALL'
    ? {
        dimensionFilterGroups: [{
          filters: [{ dimension: 'country', operator: 'equals', expression: String(country).toUpperCase() }],
        }],
      }
    : {};
  for (let startRow = 0; startRow < PAGE * 3; startRow += PAGE) {
    const res = await sc.searchanalytics.query({
      siteUrl,
      requestBody: {
        startDate: start,
        endDate: end,
        rowLimit: PAGE,
        startRow,
        ...(dimensions.length ? { dimensions } : {}),
        ...countryFilter,
      },
    });
    const batch = res.data.rows || [];
    rows.push(...batch);
    if (batch.length < PAGE) break;
  }
  return rows;
}

function findMovers(curRows, prevRows, t, filterKey = () => true) {
  const toMap = rows => new Map(rows.map(r => [r.keys[0], r]));
  const cur = toMap(curRows);
  const prev = toMap(prevRows);
  const items = [];

  for (const key of new Set([...cur.keys(), ...prev.keys()])) {
    if (!filterKey(key)) continue;
    const c = cur.get(key);
    const p = prev.get(key);
    const clicks = c?.clicks || 0;
    const prevClicks = p?.clicks || 0;
    const position = c?.position ?? null;
    const prevPosition = p?.position ?? null;
    items.push({
      key,
      clicks,
      prevClicks,
      impressions: c?.impressions || 0,
      prevImpressions: p?.impressions || 0,
      position,
      prevPosition,
      clickChangePct: pctChange(clicks, prevClicks), // null = new (no clicks last period)
      positionDelta: position != null && prevPosition != null ? prevPosition - position : null, // positive = moved up
    });
  }

  const enoughImpr = i => Math.max(i.impressions, i.prevImpressions) >= t.minImpressions;
  const top = (arr, cmp) => arr.sort(cmp).slice(0, 15);

  return {
    positionUp: top(
      items.filter(i => i.positionDelta != null && i.positionDelta >= t.position && enoughImpr(i)),
      (a, b) => b.positionDelta - a.positionDelta
    ),
    positionDown: top(
      items.filter(i => i.positionDelta != null && i.positionDelta <= -t.position && enoughImpr(i)),
      (a, b) => a.positionDelta - b.positionDelta
    ),
    clickLosers: top(
      items.filter(i => i.prevClicks >= t.minClicks && i.clickChangePct <= -t.clickPct),
      (a, b) => (a.clicks - a.prevClicks) - (b.clicks - b.prevClicks)
    ),
    clickWinners: top(
      items.filter(i => i.clicks >= t.minClicks && (i.clickChangePct == null || i.clickChangePct >= t.clickPct)),
      (a, b) => (b.clicks - b.prevClicks) - (a.clicks - a.prevClicks)
    ),
  };
}

// const compareCache = new Map();
// const COMPARE_CACHE_MS = 10 * 60 * 1000;

// app.get('/api/dashboard/:clientId/compare', requireAuth, async (req, res) => {
  

//   try {

//     if (!mongoose.isValidObjectId(req.params.clientId)) {
//     return res.status(404).json({ message: 'Client not found.' });
//   }
//   const client = await Client.findById(req.params.clientId);
//   if (!client) return res.status(404).json({ message: 'Client not found.' });
  
//     const range = resolveRange(req.query);
//     const t = {
//       position: clampNum(req.query.positionDelta, 3, 1, 50),
//       clickPct: clampNum(req.query.clickPct, 20, 1, 100),
//       minClicks: clampNum(req.query.minClicks, 5, 1, 10000),
//       minImpressions: clampNum(req.query.minImpressions, 20, 1, 100000),
//     };
//     const blogOnly = req.query.blogOnly === 'true';

//     const cacheKey = JSON.stringify([client._id, range, t, blogOnly]);
//     const hit = compareCache.get(cacheKey);
//     if (hit && Date.now() - hit.at < COMPARE_CACHE_MS) return res.json(hit.body);

//     const g = shiftForGsc(range);
//     const [gaCur, gaPrev, gscTotCur, gscTotPrev, qCur, qPrev, pCur, pPrev] = await Promise.all([
//       getGa4Totals(client.ga4PropertyId, range.start, range.end),
//       getGa4Totals(client.ga4PropertyId, range.prevStart, range.prevEnd),
//       gscQuery(client.gscSiteUrl, g.start, g.end),
//       gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd),
//       gscQuery(client.gscSiteUrl, g.start, g.end, ['query']),
//       gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd, ['query']),
//       gscQuery(client.gscSiteUrl, g.start, g.end, ['page']),
//       gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd, ['page']),
//     ]);

//     const tot = rows => rows[0] || { clicks: 0, impressions: 0, ctr: 0, position: 0 };
//     const sc = tot(gscTotCur);
//     const sp = tot(gscTotPrev);
//     const metric = (cur, prev) => ({ cur, prev, changePct: pctChange(cur, prev) });

//     const body = {
//       range,
//       gscRange: g,
//       thresholds: { ...t, blogOnly },
//       totals: {
//         sessions: metric(gaCur.sessions, gaPrev.sessions),
//         users: metric(gaCur.users, gaPrev.users),
//         keyEvents: metric(gaCur.keyEvents, gaPrev.keyEvents),
//         clicks: metric(sc.clicks, sp.clicks),
//         impressions: metric(sc.impressions, sp.impressions),
//         ctr: metric(sc.ctr * 100, sp.ctr * 100),
//         position: {
//           cur: sc.position || null,
//           prev: sp.position || null,
//           delta: sc.position && sp.position ? sp.position - sc.position : null, // positive = improved
//         },
//       },
//       queries: findMovers(qCur, qPrev, t),
//       pages: findMovers(pCur, pPrev, t, blogOnly ? key => key.includes('/blog') : () => true),
//     };

//     if (compareCache.size > 200) compareCache.clear();
//     compareCache.set(cacheKey, { at: Date.now(), body });
//     res.json(body);
//   } catch (e) {
//     if (e instanceof HttpError) return res.status(e.status).json({ message: e.message });
//     console.error('Compare failed:', e.message);
//     res.status(500).json({ message: `Comparison failed: ${e.message}` });
//   }
// });





// =====================================================================
// COMPARISON v2 + EXPLANATIONS + WEEKLY DIGEST  (version 2: with switches + test mode)
//
// WHERE: if you pasted the earlier version of this block, delete it completely
// (from `const compareCache = new Map();` to the line `}, 30 * 1000);` at its end)
// and paste this whole file in its place. If you never pasted it, delete everything
// from `const compareCache = new Map();` to the end of the old compare route and
// paste this in its place. Either way it stays above `// ---------- ROUTES`.
//
// ALSO at the top of index.js:
//   const crypto = require('crypto');
//   const { Client, Snapshot, User, Digest } = require('./models');
// =====================================================================

const compareCache = new Map();
const COMPARE_CACHE_MS = 10 * 60 * 1000;

// ---------- Rule-based "likely cause" reasoning (our own data only) ----------
const LEVELS = ['low', 'medium', 'high'];
const downLevel = c => LEVELS[Math.max(0, LEVELS.indexOf(c) - 1)];

function explainItem(i, t) {
  const imprPct = pctChange(i.impressions, i.prevImpressions); // null = no impressions last period
  const pd = i.positionDelta; // positive = moved up
  const volume = Math.max(i.impressions, i.prevImpressions);
  let cause, confidence, note = '';

  if (i.prevClicks === 0 && i.clicks > 0) {
    cause = 'New or newly visible'; confidence = 'medium'; note = 'No clicks in the previous period.';
  } else {
    // Direction: a big position move wins, otherwise follow the clicks
    let dir;
    if (pd != null && Math.abs(pd) >= t.position) dir = pd > 0 ? 'up' : 'down';
    else dir = i.clicks > i.prevClicks ? 'up' : i.clicks < i.prevClicks ? 'down' : 'flat';

    if (dir === 'flat') {
      cause = 'No clear change'; confidence = 'low';
    } else if (dir === 'up') {
      if (pd != null && pd >= 1) { cause = 'Ranking gain'; confidence = imprPct == null || imprPct >= 10 ? 'high' : 'medium'; }
      else if (imprPct == null || imprPct >= 20) { cause = 'Higher demand or visibility'; confidence = 'medium'; }
      else { cause = 'Better click-through'; confidence = 'low'; note = 'Position and impressions are flat. Check whether the title or snippet changed.'; }
      if (i.clicks < i.prevClicks) note = (note ? note + ' ' : '') + 'Clicks have not followed the ranking yet.';
    } else {
      if (i.impressions === 0) { cause = 'Lost visibility in results'; confidence = 'medium'; }
      else if (pd != null && pd <= -1) { cause = 'Ranking loss'; confidence = imprPct != null && imprPct <= -10 ? 'high' : 'medium'; }
      else if (imprPct != null && imprPct <= -20) { cause = 'Lower demand or visibility'; confidence = 'medium'; }
      else { cause = 'Lower click-through'; confidence = 'low'; note = 'Position and impressions are steady. Possible SERP change, check the live results manually.'; }
      if (i.clicks > i.prevClicks) note = (note ? note + ' ' : '') + 'Clicks have not dropped yet.';
    }
    if (volume < 100) {
      confidence = downLevel(confidence);
      note = (note ? note + ' ' : '') + 'Low volume, treat as a signal only.';
    }
  }
  return { cause, confidence, note };
}

function explainTotals(t) {
  const out = [];
  const s = t.sessions.changePct, c = t.clicks.changePct, k = t.keyEvents.changePct;
  const ip = t.impressions.changePct, pd = t.position.delta;

  if (s != null && s <= -10) {
    out.push(c != null && c <= -10
      ? { metric: 'Sessions', text: 'Down, and Search Console clicks fell too, so organic search is the likely driver.', confidence: 'medium' }
      : { metric: 'Sessions', text: 'Down by more than organic clicks, so the drop is likely from other channels (direct, referral, paid, social) or tracking. Check the GA4 channel report.', confidence: 'low' });
  } else if (s != null && s >= 10) {
    out.push(c != null && c >= 10
      ? { metric: 'Sessions', text: 'Up, and Search Console clicks rose too, so organic search is the likely driver.', confidence: 'medium' }
      : { metric: 'Sessions', text: 'Up by more than organic clicks, so the rise likely comes from other channels (direct, referral, paid, social). Check the GA4 channel report.', confidence: 'low' });
  }

  if (c != null && c <= -10) {
    if (pd != null && pd <= -1) out.push({ metric: 'Clicks', text: 'Down while average position worsened, a likely ranking loss.', confidence: 'medium' });
    else if (ip != null && ip <= -10) out.push({ metric: 'Clicks', text: 'Down with fewer impressions, likely lower demand or visibility.', confidence: 'medium' });
    else out.push({ metric: 'Clicks', text: 'Down while impressions and position held, so click-through fell. Possible SERP change, check the live results manually.', confidence: 'low' });
  } else if (c != null && c >= 10) {
    if (pd != null && pd >= 1) out.push({ metric: 'Clicks', text: 'Up while average position improved, a likely ranking gain.', confidence: 'medium' });
    else if (ip != null && ip >= 10) out.push({ metric: 'Clicks', text: 'Up with more impressions, likely higher demand or visibility.', confidence: 'medium' });
    else out.push({ metric: 'Clicks', text: 'Up while impressions and position held, so click-through improved.', confidence: 'low' });
  }

  if (t.keyEvents.prev === 0 && t.keyEvents.cur === 0) {
    out.push({ metric: 'Key events', text: 'None recorded in either period. Check that key events are marked in GA4.', confidence: 'high' });
  } else if (k != null && k <= -20 && !(s != null && s <= -10)) {
    out.push({ metric: 'Key events', text: 'Down without a matching traffic drop. Check event tracking and the form or booking flow.', confidence: 'low' });
  }
  return out;
}

const withWhy = (moves, t) =>
  Object.fromEntries(Object.entries(moves).map(([k, arr]) => [k, arr.map(i => ({ ...i, why: explainItem(i, t) }))]));

// ---------- Comparison (shared by the dashboard route and the weekly digest) ----------
async function buildComparison(client, query) {
  const range = resolveRange(query);
  const t = {
    position: clampNum(query.positionDelta, 3, 1, 50),
    clickPct: clampNum(query.clickPct, 20, 1, 100),
    minClicks: clampNum(query.minClicks, 5, 1, 10000),
    minImpressions: clampNum(query.minImpressions, 20, 1, 100000),
  };
  const blogOnly = query.blogOnly === true || query.blogOnly === 'true';
  const rawCountry = typeof query.country === 'string' ? query.country.trim().toUpperCase() : '';
  const searchCountry = rawCountry && rawCountry !== 'ALL' ? rawCountry : null;

  const cacheKey = JSON.stringify([client._id, range, t, blogOnly, searchCountry]);
  const hit = compareCache.get(cacheKey);
  if (hit && Date.now() - hit.at < COMPARE_CACHE_MS) return hit.body;

  const g = shiftForGsc(range);
  const [gaCur, gaPrev, gscTotCur, gscTotPrev, qCur, qPrev, pCur, pPrev] = await Promise.all([
    getGa4Totals(client.ga4PropertyId, range.start, range.end),
    getGa4Totals(client.ga4PropertyId, range.prevStart, range.prevEnd),
    gscQuery(client.gscSiteUrl, g.start, g.end, [], searchCountry),
    gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd, [], searchCountry),
    gscQuery(client.gscSiteUrl, g.start, g.end, ['query'], searchCountry),
    gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd, ['query'], searchCountry),
    gscQuery(client.gscSiteUrl, g.start, g.end, ['page'], searchCountry),
    gscQuery(client.gscSiteUrl, g.prevStart, g.prevEnd, ['page'], searchCountry),
  ]);

  // LinkedIn traffic and CMS work done. Failures here must never break the comparison.
  const [liRes, workDone] = await Promise.all([
    Promise.all([
      getLinkedInTraffic(client.ga4PropertyId, range.start, range.end),
      getLinkedInTraffic(client.ga4PropertyId, range.prevStart, range.prevEnd),
    ]).catch(e => { console.error('LinkedIn report failed:', e.message); return [null, null]; }),
    getCmsWorkDone(client, range.start, range.end).catch(e => {
      console.error('CMS work done fetch failed:', e.message);
      return { connected: !!client.cmsApiKeyEnc, platform: client.cmsPlatform || null, published: [], updated: [], error: e.message };
    }),
  ]);
  const [liCur, liPrev] = liRes;

  const tot = rows => rows[0] || { clicks: 0, impressions: 0, ctr: 0, position: 0 };
  const sc = tot(gscTotCur);
  const sp = tot(gscTotPrev);
  const metric = (cur, prev) => ({ cur, prev, changePct: pctChange(cur, prev) });

  const totals = {
    sessions: metric(gaCur.sessions, gaPrev.sessions),
    users: metric(gaCur.users, gaPrev.users),
    keyEvents: metric(gaCur.keyEvents, gaPrev.keyEvents),
    clicks: metric(sc.clicks, sp.clicks),
    impressions: metric(sc.impressions, sp.impressions),
    ctr: metric(sc.ctr * 100, sp.ctr * 100),
    position: {
      cur: sc.position || null,
      prev: sp.position || null,
      delta: sc.position && sp.position ? sp.position - sc.position : null, // positive = improved
    },
  };

  const topQueries = [...qCur]
    .sort((a, b) => (b.clicks || 0) - (a.clicks || 0) || (b.impressions || 0) - (a.impressions || 0))
    .slice(0, 6)
    .map(r => ({
      query: r.keys?.[0] || '',
      clicks: r.clicks || 0,
      impressions: r.impressions || 0,
      position: r.position ?? null,
    }));

  const qPrevMap = new Map(qPrev.map(r => [r.keys?.[0] || '', r]));
  const queryWatchCandidates = [...qCur]
    .filter(r => {
      const q = r.keys?.[0] || '';
      const prev = qPrevMap.get(q);
      const maxImpr = Math.max(r.impressions || 0, prev?.impressions || 0);
      const maxClicks = Math.max(r.clicks || 0, prev?.clicks || 0);
      return maxImpr >= 15 || maxClicks >= 3;
    })
    .map(r => {
      const q = r.keys?.[0] || '';
      const prev = qPrevMap.get(q);
      return {
        query: q,
        clicks: r.clicks || 0,
        prevClicks: prev?.clicks || 0,
        impressions: r.impressions || 0,
        prevImpressions: prev?.impressions || 0,
        position: r.position ?? null,
        prevPosition: prev?.position ?? null,
        clickDelta: (r.clicks || 0) - (prev?.clicks || 0),
      };
    });

  const highImprZeroClick = queryWatchCandidates
    .filter(q => q.impressions >= 20 && q.clicks === 0)
    .sort((a, b) => b.impressions - a.impressions)
    .slice(0, 4);

  const notableQueryMovers = queryWatchCandidates
    .filter(q => Math.abs(q.clickDelta) >= 2)
    .sort((a, b) => Math.abs(b.clickDelta) - Math.abs(a.clickDelta))
    .slice(0, 4);

  const pPrevMap = new Map(pPrev.map(r => [r.keys?.[0] || '', r]));
  const pKeys = new Set([...pCur.map(r => r.keys?.[0] || ''), ...pPrev.map(r => r.keys?.[0] || '')]);
  const pCurMap = new Map(pCur.map(r => [r.keys?.[0] || '', r]));
  const topPageChanges = [...pKeys]
    .filter(Boolean)
    .map(url => {
      const c = pCurMap.get(url);
      const p = pPrevMap.get(url);
      const clicks = c?.clicks || 0;
      const prevClicks = p?.clicks || 0;
      return {
        page: pathOf(url),
        clicks,
        prevClicks,
        impressions: c?.impressions || 0,
        clickDelta: clicks - prevClicks,
      };
    })
    .filter(x => Math.max(x.clicks, x.prevClicks) >= 2 && Math.abs(x.clickDelta) >= 2)
    .sort((a, b) => Math.abs(b.clickDelta) - Math.abs(a.clickDelta))
    .slice(0, 4);

  const body = {
    range,
    gscRange: g,
    searchCountry,
    thresholds: { ...t, blogOnly },
    totals,
    explanations: explainTotals(totals),
    linkedin: buildLinkedIn(liCur, liPrev),
    workDone,
    topQueries,
    highImprZeroClick,
    notableQueryMovers,
    topPageChanges,
    queries: withWhy(findMovers(qCur, qPrev, t), t),
    pages: withWhy(findMovers(pCur, pPrev, t, blogOnly ? key => key.includes('/blog') : () => true), t),
  };

  if (compareCache.size > 200) compareCache.clear();
  compareCache.set(cacheKey, { at: Date.now(), body });
  return body;
}

app.get('/api/dashboard/:clientId/compare', requireAuth, requireClientAccess, async (req, res) => {
  try {
    if (!mongoose.isValidObjectId(req.params.clientId)) {
      return res.status(404).json({ message: 'Client not found.' });
    }
    const client = await Client.findById(req.params.clientId);
    if (!client) return res.status(404).json({ message: 'Client not found.' });
    res.json(await buildComparison(client, req.query));
  } catch (e) {
    if (e instanceof HttpError) return res.status(e.status).json({ message: e.message });
    console.error('Compare failed:', e.message);
    res.status(500).json({ message: `Comparison failed: ${e.message}` });
  }
});

// ---------- Sending: Slack webhook + email (HTTPS API, because Render free blocks SMTP) ----------
const SLACK_RE = /^https:\/\/hooks\.slack\.com\/services\/[A-Za-z0-9/_-]+$/;
const EMAIL_RE = /^[^\s@,;]+@[^\s@,;]+\.[^\s@,;]+$/;
const escapeHtml = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

const sendErr = e => {
  const d = e?.response?.data;
  if (d) return (typeof d === 'string' ? d : JSON.stringify(d)).slice(0, 300);
  return String(e?.message || e).slice(0, 300);
};

async function sendSlack(url, text) {
  if (!SLACK_RE.test(url)) throw new Error('Slack webhook URL is not valid.');
  await axios.post(url, { text }, { timeout: 10000, maxRedirects: 0 });
}

// Microsoft 365 (Microsoft Graph, app-only). The token is cached until shortly before it expires.
// clean(): removes spaces, line breaks and surrounding quotes that sneak in when pasting into Render.
const clean = v => String(v || '').trim().replace(/^["']+|["']+$/g, '').trim();

let msToken = { value: null, exp: 0 };
async function getMsToken() {
  if (msToken.value && Date.now() < msToken.exp - 60000) return msToken.value;
  const r = await axios.post(
    `https://login.microsoftonline.com/${encodeURIComponent(clean(process.env.MS_TENANT_ID))}/oauth2/v2.0/token`,
    new URLSearchParams({
      client_id: clean(process.env.MS_CLIENT_ID),
      client_secret: clean(process.env.MS_CLIENT_SECRET),
      scope: 'https://graph.microsoft.com/.default',
      grant_type: 'client_credentials',
    }).toString(),
    { headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, timeout: 15000 }
  );
  msToken = { value: r.data.access_token, exp: Date.now() + r.data.expires_in * 1000 };
  return msToken.value;
}

async function sendEmail({ to, subject, text }) {
  const html = textToHtml(text);
  const recipients = [].concat(to);

  // Option 1: Microsoft 365 mailbox through Microsoft Graph (plain HTTPS, so it works on Render free).
  if (process.env.MS_CLIENT_ID) {
    const sender = clean(process.env.MS_SENDER_EMAIL);
    if (!process.env.MS_TENANT_ID || !process.env.MS_CLIENT_SECRET || !sender) {
      throw new Error('Microsoft 365 email is not fully set up (need MS_TENANT_ID, MS_CLIENT_ID, MS_CLIENT_SECRET, MS_SENDER_EMAIL).');
    }
    const token = await getMsToken();
    await axios.post(
      `https://graph.microsoft.com/v1.0/users/${encodeURIComponent(sender)}/sendMail`,
      {
        message: {
          subject,
          body: { contentType: 'HTML', content: html },
          toRecipients: recipients.map(address => ({ emailAddress: { address } })),
        },
        saveToSentItems: true,
      },
      { headers: { Authorization: `Bearer ${token}` }, timeout: 20000 }
    );
    return;
  }

  // Option 2: a Power Automate flow (HTTP trigger -> "Send an email (V2)").
  if (process.env.PA_FLOW_URL) {
    if (!process.env.PA_FLOW_SECRET) throw new Error('PA_FLOW_SECRET is not set on the server.');
    const r = await axios.post(
      process.env.PA_FLOW_URL,
      { secret: process.env.PA_FLOW_SECRET, to: recipients, subject, html },
      { timeout: 60000 }
    );
    if (!r.data || typeof r.data !== 'object' || r.data.ok !== true) {
      const why = r.data && typeof r.data === 'object' && r.data.error
        ? r.data.error
        : 'unexpected reply. The flow must end with a Response action returning {"ok": true}.';
      throw new Error(`Power Automate: ${why}`);
    }
    return;
  }

  // Option 3: a Gmail account, through a small Google Apps Script web app.
  if (process.env.GMAIL_SCRIPT_URL) {
    if (!process.env.GMAIL_SCRIPT_SECRET) throw new Error('GMAIL_SCRIPT_SECRET is not set on the server.');
    const r = await axios.post(
      process.env.GMAIL_SCRIPT_URL,
      { secret: process.env.GMAIL_SCRIPT_SECRET, to: recipients, subject, text, html },
      { timeout: 30000 } // Apps Script answers with a redirect; axios follows it
    );
    if (!r.data || typeof r.data !== 'object' || r.data.ok !== true) {
      const why = r.data && typeof r.data === 'object'
        ? (r.data.error || 'unknown error')
        : 'unexpected reply. Check the web app is deployed with access set to "Anyone".';
      throw new Error(`Gmail script: ${why}`);
    }
    return;
  }

  // Option 4: Resend (needs a verified domain to email other people).
  if (!process.env.RESEND_API_KEY || !process.env.EMAIL_FROM) {
    throw new Error('Email is not configured on the server (set the MS_* variables, or PA_FLOW_URL + PA_FLOW_SECRET, or GMAIL_SCRIPT_URL + GMAIL_SCRIPT_SECRET, or RESEND_API_KEY + EMAIL_FROM).');
  }
  await axios.post(
    'https://api.resend.com/emails',
    { from: process.env.EMAIL_FROM, to: recipients, subject, text, html },
    { headers: { Authorization: `Bearer ${process.env.RESEND_API_KEY}` }, timeout: 15000 }
  );
}

// ---------- Email layout, dashboard-login footer, LinkedIn ----------
const n0 = v => Math.round(Number(v) || 0).toLocaleString('en-US');
const pctTxt = p => (p == null ? 'new' : `${p > 0 ? '+' : ''}${p.toFixed(1)}%`);
const mmss = sec => { const t = Math.round(sec || 0); return `${Math.floor(t / 60)}:${String(t % 60).padStart(2, '0')}`; };
const dayTxt = s => new Date(`${s}T00:00:00Z`).toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });

// Structured HTML email formatter: renders GFM tables, [Title](url) links, **semi-bold** spans, and bullet lists.
function textToHtml(text) {
  const formatInline = raw => {
    const tokens = String(raw).split(/(\[[^\]]+\]\(https?:\/\/[^)\s]+\)|\*\*[^*]+\*\*|https?:\/\/[^\s<>"',;)]+)/g);
    return tokens.map(tok => {
      const mdLink = tok.match(/^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/);
      if (mdLink) {
        return `<a href="${escapeHtml(mdLink[2])}" style="color:#2563eb;text-decoration:underline">${escapeHtml(mdLink[1])}</a>`;
      }
      if (tok.startsWith('**') && tok.endsWith('**') && tok.length > 4) {
        return `<strong style="font-weight:600;color:#111827">${escapeHtml(tok.slice(2, -2))}</strong>`;
      }
      if (/^https?:\/\//.test(tok)) {
        return `<a href="${escapeHtml(tok)}" style="color:#2563eb;text-decoration:underline;word-break:break-word">${escapeHtml(tok)}</a>`;
      }
      return escapeHtml(tok);
    }).join('');
  };

  const lines = String(text).split(/\r?\n/);
  const blocks = [];
  let i = 0;

  while (i < lines.length) {
    const trimmed = lines[i].trim();
    if (!trimmed) {
      i++;
      continue;
    }

    // Markdown pipe table
    if (trimmed.startsWith('|') && i + 1 < lines.length && /^\|[\s:|-]+\|?$/.test(lines[i + 1].trim())) {
      const parseCells = row => row.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim());
      const headers = parseCells(trimmed);
      i += 2;
      const bodyRows = [];
      while (i < lines.length && lines[i].trim().startsWith('|')) {
        bodyRows.push(parseCells(lines[i]));
        i++;
      }
      const ths = headers.map(h => `<th style="border:1px solid #d1d5db;padding:8px 12px;text-align:left;font-weight:600;background:#f9fafb;color:#111827">${formatInline(h)}</th>`).join('');
      const trs = bodyRows.map(r => `<tr>${r.map(c => `<td style="border:1px solid #d1d5db;padding:8px 12px;color:#1f2937">${formatInline(c)}</td>`).join('')}</tr>`).join('');
      blocks.push(`<table style="border-collapse:collapse;width:100%;margin:10px 0 14px;font-size:13.5px"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table>`);
      continue;
    }

    // Bullet list
    if (trimmed.startsWith('• ')) {
      const items = [];
      while (i < lines.length && lines[i].trim().startsWith('• ')) {
        items.push(`<li style="margin:4px 0">${formatInline(lines[i].trim().slice(2).trim())}</li>`);
        i++;
      }
      blocks.push(`<ul style="margin:6px 0 12px;padding-left:20px;color:#1f2937">${items.join('')}</ul>`);
      continue;
    }

    blocks.push(`<div style="margin:6px 0;line-height:1.6">${formatInline(trimmed)}</div>`);
    i++;
  }

  return `<div style="background:#f8fafc;padding:24px 16px;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Arial,sans-serif;font-size:14px;line-height:1.6;color:#1f2937"><div style="max-width:640px;margin:0 auto;background:#ffffff;border:1px solid #e5e7eb;border-radius:10px;padding:24px 28px">${blocks.join('')}</div></div>`;
}

function normalizeSiteOrigin(siteUrl) {
  const s = String(siteUrl || '').trim();
  if (!s) return '';
  if (s.startsWith('sc-domain:')) {
    const host = s.slice('sc-domain:'.length).replace(/\/+$/, '').trim();
    return host ? `https://${host}` : '';
  }
  try {
    return new URL(s).origin;
  } catch {
    return s.replace(/\/+$/, '');
  }
}

function wpAuthHeaders(rawKey) {
  const key = String(rawKey || '').trim();
  if (key.includes(':')) {
    return { Authorization: `Basic ${Buffer.from(key, 'utf8').toString('base64')}` };
  }
  return { Authorization: `Bearer ${key}` };
}

async function resolveWpOrigin(gscSiteUrl) {
  const origin = normalizeSiteOrigin(gscSiteUrl);
  if (!origin) throw new Error('Site URL is missing.');
  try {
    const res = await axios.get(`${origin}/wp-json/`, { timeout: 10000, maxRedirects: 5 });
    const finalUrl = res.request?.res?.responseUrl;
    if (finalUrl) return new URL(finalUrl).origin;
  } catch (e) {
    const finalUrl = e?.request?.res?.responseUrl;
    if (finalUrl) {
      try { return new URL(finalUrl).origin; } catch { /* fallback below */ }
    }
  }
  return origin;
}

function parseUtcMs(str) {
  if (!str) return NaN;
  const s = String(str).trim();
  const iso = /[zZ]|[+-]\d{2}:?\d{2}$/.test(s) ? s : `${s}Z`;
  return Date.parse(iso);
}

async function pickWebflowSite(apiKey, gscSiteUrl) {
  const res = await axios.get('https://api.webflow.com/v2/sites', {
    headers: { Authorization: `Bearer ${apiKey}`, Accept: 'application/json' },
    timeout: 15000,
  });
  const sites = res.data?.sites || [];
  if (!sites.length) throw new Error('No Webflow sites found for this API token.');
  const origin = normalizeSiteOrigin(gscSiteUrl);
  let targetHost = '';
  try { targetHost = new URL(origin).hostname.replace(/^www\./, '').toLowerCase(); } catch { /* ignore */ }
  const match = targetHost
    ? sites.find(s =>
        (s.customDomains || []).some(d => String(d.url || '').replace(/^www\./, '').toLowerCase() === targetHost) ||
        String(s.shortName || '').toLowerCase() === targetHost.split('.')[0]
      )
    : null;
  const site = match || sites[0];
  const primaryDomain = site.customDomains?.[0]?.url;
  const siteOrigin = origin || (primaryDomain ? `https://${primaryDomain}` : `https://${site.shortName}.webflow.io`);
  return { site, siteOrigin };
}

async function detectAndVerifyCmsKey(rawKey, gscSiteUrl) {
  const key = String(rawKey || '').trim();
  if (!key) return null;

  // WordPress Application Passwords are provided as "username:application_password"
  if (key.includes(':')) {
    const wpOrigin = await resolveWpOrigin(gscSiteUrl);
    try {
      await axios.get(`${wpOrigin}/wp-json/wp/v2/types`, {
        headers: { ...wpAuthHeaders(key), Accept: 'application/json' },
        timeout: 15000,
      });
      return { platform: 'wordpress' };
    } catch (e) {
      const status = e.response?.status;
      if (status === 401 || status === 403) {
        throw new Error('WordPress authentication failed. Use "username:application_password" from Users -> Profile -> Application Passwords.');
      }
      throw new Error(`WordPress REST API check failed (${status || e.message}). Ensure ${wpOrigin}/wp-json/ is accessible.`);
    }
  }

  // Otherwise try Webflow Data API v2 Site Token first
  try {
    await pickWebflowSite(key, gscSiteUrl);
    return { platform: 'webflow' };
  } catch (wfErr) {
    const wfStatus = wfErr.response?.status;
    // Fallback: try WordPress Bearer token (e.g., JWT/API Key plugin)
    try {
      const wpOrigin = await resolveWpOrigin(gscSiteUrl);
      await axios.get(`${wpOrigin}/wp-json/wp/v2/types`, {
        headers: { ...wpAuthHeaders(key), Accept: 'application/json' },
        timeout: 12000,
      });
      return { platform: 'wordpress' };
    } catch {
      if (wfStatus === 401 || wfStatus === 403) {
        throw new Error('API key check failed. For Webflow, ensure the Site Token has sites:read, pages:read, and cms:read scopes. For WordPress, enter "username:application_password".');
      }
      throw new Error(`Could not verify Webflow/WordPress API key (${wfErr.message}).`);
    }
  }
}

async function getWebflowWorkDone(apiKey, gscSiteUrl, start, end) {
  const headers = { Authorization: `Bearer ${apiKey}`, Accept: 'application/json' };
  const { site, siteOrigin } = await pickWebflowSite(apiKey, gscSiteUrl);
  const startMs = Date.parse(`${start}T00:00:00.000Z`);
  const endMs = Date.parse(`${end}T23:59:59.999Z`);

  const [pagesRes, colsRes] = await Promise.all([
    axios.get(`https://api.webflow.com/v2/sites/${site.id}/pages`, { headers, params: { limit: 100 }, timeout: 15000 }),
    axios.get(`https://api.webflow.com/v2/sites/${site.id}/collections`, { headers, timeout: 15000 }),
  ]);

  const published = [];
  const updated = [];

  for (const p of (pagesRes.data?.pages || [])) {
    if (p.draft || p.archived) continue;
    const createdAt = parseUtcMs(p.createdOn);
    const updatedAt = parseUtcMs(p.lastUpdated);
    const path = p.publishedPath || (p.slug ? `/${p.slug}` : '/');
    const item = {
      title: p.title || path,
      url: `${siteOrigin}${path.startsWith('/') ? path : `/${path}`}`,
      type: 'Page',
      date: (p.lastUpdated || p.createdOn || '').slice(0, 10),
    };
    if (createdAt >= startMs && createdAt <= endMs) {
      item.date = (p.createdOn || '').slice(0, 10);
      published.push(item);
    } else if (updatedAt >= startMs && updatedAt <= endMs && (!Number.isFinite(createdAt) || updatedAt - createdAt > 10 * 60 * 1000)) {
      updated.push(item);
    }
  }

  const collections = colsRes.data?.collections || [];
  await Promise.all(collections.map(async col => {
    let offset = 0;
    const limit = 100;
    while (offset < 500) {
      const r = await axios.get(`https://api.webflow.com/v2/collections/${col.id}/items`, {
        headers,
        params: { limit, offset },
        timeout: 15000,
      });
      const items = r.data?.items || [];
      for (const it of items) {
        if (it.isDraft || it.isArchived || !it.lastPublished) continue;
        const createdAt = parseUtcMs(it.createdOn);
        const pubAt = parseUtcMs(it.lastPublished);
        const updAt = parseUtcMs(it.lastUpdated || it.lastPublished);
        const slug = it.fieldData?.slug || '';
        const title = it.fieldData?.name || it.fieldData?.title || slug || 'Untitled';
        const path = col.slug && slug ? `/${col.slug}/${slug}` : (slug ? `/${slug}` : '');
        if (!path) continue;
        const base = {
          title,
          url: `${siteOrigin}${path}`,
          type: col.displayName || 'CMS',
          date: '',
        };
        const firstPublishWindow = Number.isFinite(createdAt) && Number.isFinite(pubAt) && (pubAt - createdAt <= 48 * 3600 * 1000);
        if ((createdAt >= startMs && createdAt <= endMs) || (firstPublishWindow && pubAt >= startMs && pubAt <= endMs)) {
          published.push({ ...base, date: (it.lastPublished || it.createdOn || '').slice(0, 10) });
        } else if ((updAt >= startMs && updAt <= endMs) || (pubAt >= startMs && pubAt <= endMs)) {
          updated.push({ ...base, date: (it.lastUpdated || it.lastPublished || '').slice(0, 10) });
        }
      }
      const total = r.data?.pagination?.total || 0;
      offset += items.length;
      if (items.length < limit || offset >= total) break;
    }
  }));

  published.sort((a, b) => b.date.localeCompare(a.date));
  updated.sort((a, b) => b.date.localeCompare(a.date));

  return {
    connected: true,
    platform: 'webflow',
    siteName: site.displayName || siteOrigin,
    range: { start, end },
    published: published.slice(0, 50),
    updated: updated.slice(0, 50),
    error: null,
  };
}

async function getWordPressWorkDone(apiKey, gscSiteUrl, start, end) {
  const wpOrigin = await resolveWpOrigin(gscSiteUrl);
  const headers = { ...wpAuthHeaders(apiKey), Accept: 'application/json' };
  const startMs = Date.parse(`${start}T00:00:00.000Z`);
  const endMs = Date.parse(`${end}T23:59:59.999Z`);

  const SKIP_TYPES = new Set(['attachment', 'nav_menu_item', 'wp_block', 'wp_template', 'wp_template_part', 'wp_navigation', 'wp_font_family', 'wp_font_face']);
  let contentTypes = [
    { restBase: 'posts', label: 'Blog post' },
    { restBase: 'pages', label: 'Page' },
  ];

  try {
    const typesRes = await axios.get(`${wpOrigin}/wp-json/wp/v2/types`, { headers, timeout: 15000 });
    const discovered = Object.values(typesRes.data || {})
      .filter(t => t.rest_base && !SKIP_TYPES.has(t.slug))
      .map(t => ({
        restBase: t.rest_base,
        label: t.slug === 'post' ? 'Blog post' : t.slug === 'page' ? 'Page' : (t.name || t.rest_base),
      }));
    if (discovered.length) contentTypes = discovered;
  } catch { /* fallback to posts & pages */ }

  const published = [];
  const updated = [];
  const seen = new Set();

  await Promise.all(contentTypes.map(async ({ restBase, label }) => {
    try {
      const r = await axios.get(`${wpOrigin}/wp-json/wp/v2/${restBase}`, {
        headers,
        params: {
          per_page: 100,
          modified_after: `${start}T00:00:00Z`,
          orderby: 'modified',
          order: 'desc',
          _fields: 'id,title,link,date_gmt,modified_gmt,status,type',
        },
        timeout: 15000,
      });
      for (const p of (Array.isArray(r.data) ? r.data : [])) {
        if (!p.link || seen.has(p.link)) continue;
        seen.add(p.link);
        const createdAt = parseUtcMs(p.date_gmt);
        const updatedAt = parseUtcMs(p.modified_gmt);
        const title = String(p.title?.rendered || p.link).replace(/<[^>]+>/g, '').trim();
        const base = { title, url: p.link, type: label, date: '' };
        if (createdAt >= startMs && createdAt <= endMs) {
          published.push({ ...base, date: (p.date_gmt || '').slice(0, 10) });
        } else if (updatedAt >= startMs && updatedAt <= endMs && (!Number.isFinite(createdAt) || updatedAt - createdAt > 10 * 60 * 1000)) {
          updated.push({ ...base, date: (p.modified_gmt || '').slice(0, 10) });
        }
      }
    } catch { /* skip inaccessible custom post type */ }
  }));

  published.sort((a, b) => b.date.localeCompare(a.date));
  updated.sort((a, b) => b.date.localeCompare(a.date));

  return {
    connected: true,
    platform: 'wordpress',
    siteName: wpOrigin,
    range: { start, end },
    published: published.slice(0, 50),
    updated: updated.slice(0, 50),
    error: null,
  };
}

async function getCmsWorkDone(client, start, end) {
  if (!client?.cmsApiKeyEnc) {
    return { connected: false, platform: null, range: { start, end }, published: [], updated: [], error: null };
  }
  const apiKey = decryptSecret(client.cmsApiKeyEnc);
  if (client.cmsPlatform === 'wordpress') {
    return getWordPressWorkDone(apiKey, client.gscSiteUrl, start, end);
  }
  return getWebflowWorkDone(apiKey, client.gscSiteUrl, start, end);
}

// Saved dashboard passwords are encrypted at rest. CREDENTIAL_KEY must be set on the server.
const credKey = () => crypto.createHash('sha256').update(String(process.env.CREDENTIAL_KEY || '')).digest();
function encryptSecret(plain) {
  if (String(process.env.CREDENTIAL_KEY || '').length < 16) throw new Error('Set CREDENTIAL_KEY (16+ characters) on the server before saving a dashboard password.');
  const iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv('aes-256-gcm', credKey(), iv);
  const enc = Buffer.concat([c.update(plain, 'utf8'), c.final()]);
  return [iv, c.getAuthTag(), enc].map(b => b.toString('base64')).join('.');
}
function decryptSecret(packed) {
  try {
    const [iv, tag, enc] = packed.split('.').map(x => Buffer.from(x, 'base64'));
    const d = crypto.createDecipheriv('aes-256-gcm', credKey(), iv);
    d.setAuthTag(tag);
    return Buffer.concat([d.update(enc), d.final()]).toString('utf8');
  } catch {
    throw new Error('The saved dashboard password could not be read. Enter it again in Delivery settings.');
  }
}

// Dashboard access (username/password) removed; only the dashboard link is shared inside the report body.
function finalEmailText(_client, body) {
  return String(body || '').trimEnd();
}

// ---------- Team copy: identical format to the client email ----------
async function sendTeamCopy(d, client) {
  const to = client.emailEnabled !== false ? (client.teamEmails || []) : [];
  if (!to.length) return null;
  if (!Digest.schema.path('teamDelivery.status')) console.error('models.js is missing teamDelivery in digestSchema, so the team result cannot be saved.');
  let status = 'sent';
  let error = '';
  try {
    await sendEmail({
      to,
      subject: d.emailSubject,
      text: finalEmailText(client, d.emailBody),
    });
  } catch (e) {
    status = 'failed';
    error = sendErr(e);
    console.error(`Team email failed for ${client.name}:`, error);
  }
  await Digest.updateOne({ _id: d._id }, { $set: { 'teamDelivery.status': status, 'teamDelivery.error': error, 'teamDelivery.at': new Date() } });
  return status;
}

function parseEmails(input) {
  const raw = Array.isArray(input) ? input : String(input).split(/[,;\s]+/);
  const list = [...new Set(raw.map(x => String(x).trim().toLowerCase()).filter(Boolean))];
  const bad = list.find(e => !EMAIL_RE.test(e));
  if (bad) return { error: `"${bad}" is not a valid email address.` };
  if (list.length > 10) return { error: 'Use 10 email addresses or fewer per list.' };
  return { list };
}

// LinkedIn visits: any session whose source contains "linkedin" or "lnkd" (linkedin.com, lnkd.in, utm_source=linkedin ...)
async function getLinkedInTraffic(propertyId, start, end) {
  const filter = {
    orGroup: {
      expressions: ['linkedin', 'lnkd'].map(value => ({
        filter: { fieldName: 'sessionSource', stringFilter: { matchType: 'CONTAINS', value, caseSensitive: false } },
      })),
    },
  };
  const metrics = ['sessions', 'totalUsers', 'engagedSessions', 'keyEvents', 'userEngagementDuration'].map(name => ({ name }));
  const num = (row, i) => Number(row.metricValues?.[i]?.value || 0);

  const [[byCampaign], [totalResp]] = await Promise.all([
    analyticsClient.runReport({
      property: `properties/${propertyId}`,
      dateRanges: [{ startDate: start, endDate: end }],
      dimensions: [{ name: 'sessionCampaignName' }, { name: 'sessionMedium' }],
      metrics,
      dimensionFilter: filter,
      limit: 100,
    }).then(r => [r[0]]),
    analyticsClient.runReport({
      property: `properties/${propertyId}`,
      dateRanges: [{ startDate: start, endDate: end }],
      metrics,
      dimensionFilter: filter,
    }).then(r => [r[0]]),
  ]);

  const parse = row => ({ sessions: num(row, 0), users: num(row, 1), engagedSessions: num(row, 2), keyEvents: num(row, 3), engagementSeconds: num(row, 4) });
  const rows = (byCampaign.rows || []).map(r => ({
    campaign: r.dimensionValues[0].value,
    medium: r.dimensionValues[1].value,
    ...parse(r),
  }));
  const totalRow = totalResp.rows?.[0];
  const total = totalRow ? parse(totalRow) : { sessions: 0, users: 0, engagedSessions: 0, keyEvents: 0, engagementSeconds: 0 };
  return { rows, total };
}

function groupLinkedIn(rows) {
  const campaigns = new Map();
  let untaggedSessions = 0;
  for (const r of rows) {
    if (r.campaign.startsWith('(')) { untaggedSessions += r.sessions; continue; } // (not set), (direct), (referral) ...
    const c = campaigns.get(r.campaign) || { name: r.campaign, mediums: new Set(), sessions: 0, users: 0, engagedSessions: 0, keyEvents: 0, engagementSeconds: 0 };
    c.mediums.add(r.medium);
    c.sessions += r.sessions; c.users += r.users; c.engagedSessions += r.engagedSessions;
    c.keyEvents += r.keyEvents; c.engagementSeconds += r.engagementSeconds;
    campaigns.set(r.campaign, c);
  }
  return { campaigns, untaggedSessions };
}

function buildLinkedIn(cur, prev) {
  if (!cur) return null;
  if (cur.total.sessions === 0 && (prev?.total?.sessions || 0) === 0) return null; // no LinkedIn traffic at all: skip the section
  const c = groupLinkedIn(cur.rows);
  const p = groupLinkedIn(prev?.rows || []);
  const campaigns = [...c.campaigns.values()]
    .sort((a, b) => b.sessions - a.sessions)
    .slice(0, 8)
    .map(x => {
      const before = p.campaigns.get(x.name)?.sessions || 0;
      return {
        name: x.name,
        mediums: [...x.mediums].filter(m => m !== '(not set)'),
        sessions: x.sessions, users: x.users, keyEvents: x.keyEvents,
        engagementRate: x.sessions ? Math.round((x.engagedSessions / x.sessions) * 100) : 0,
        avgEngagementSeconds: x.sessions ? x.engagementSeconds / x.sessions : 0,
        prevSessions: before,
        sessionsChangePct: pctChange(x.sessions, before),
      };
    });
  return {
    total: cur.total,
    prevTotal: prev?.total || { sessions: 0, users: 0, engagedSessions: 0, keyEvents: 0, engagementSeconds: 0 },
    campaigns,
    untaggedSessions: c.untaggedSessions,
  };
}

function linkedinLines(li) {
  const t = li.total;
  const rate = t.sessions ? Math.round((t.engagedSessions / t.sessions) * 100) : 0;
  const lines = [`Total LinkedIn visits: ${n0(t.sessions)} sessions (${pctTxt(pctChange(t.sessions, li.prevTotal.sessions))}) · ${n0(t.users)} users · ${rate}% engaged · ${n0(t.keyEvents)} key events`];
  for (const c of li.campaigns) {
    const med = c.mediums.length ? ` (${c.mediums.join(', ')})` : '';
    lines.push(`• ${c.name}${med}: ${n0(c.sessions)} sessions (${pctTxt(c.sessionsChangePct)}) · ${n0(c.users)} users · ${c.engagementRate}% engaged · avg ${mmss(c.avgEngagementSeconds)} on site · ${n0(c.keyEvents)} key events`);
  }
  if (li.untaggedSessions > 0) {
    lines.push(li.campaigns.length
      ? `• Other LinkedIn visits (no campaign name): ${n0(li.untaggedSessions)} sessions`
      : 'None of these visits carry a campaign name, so results cannot be split by campaign yet.');
  }
  return lines;
}

function linkedinFacts(li) {
  if (!li) return null;
  const t = li.total;
  return {
    sessions: t.sessions, previousSessions: li.prevTotal.sessions, sessionsChangePct: r1(pctChange(t.sessions, li.prevTotal.sessions)),
    users: t.users, engagedPct: t.sessions ? Math.round((t.engagedSessions / t.sessions) * 100) : 0, keyEvents: t.keyEvents,
    campaigns: li.campaigns.slice(0, 6).map(c => ({
      name: c.name, sessions: c.sessions, previousSessions: c.prevSessions, users: c.users,
      engagedPct: c.engagementRate, keyEvents: c.keyEvents,
    })),
    visitsWithoutCampaignName: li.untaggedSessions,
  };
}

function shortRangeTxt(start, end) {
  const s = new Date(`${start}T00:00:00Z`);
  const e = new Date(`${end}T00:00:00Z`);
  if (s.getUTCFullYear() === e.getUTCFullYear() && s.getUTCMonth() === e.getUTCMonth()) {
    return `${dayTxt(start)}–${e.getUTCDate()}`;
  }
  return `${dayTxt(start)}–${dayTxt(end)}`;
}

function contentUpdatesLines(cmp, reportType) {
  const wd = cmp.workDone;
  const periodWord = reportType === 'monthly' ? 'this month' : 'this week';
  const lines = ['**Content and page updates**'];
  if (!wd || !wd.connected) {
    lines.push('No Webflow/WordPress work log connected yet.');
    return lines;
  }
  const pub = wd.published || [];
  const upd = wd.updated || [];
  if (!pub.length && !upd.length) {
    lines.push(`No new pages published or existing pages optimized ${periodWord}.`);
    return lines;
  }
  if (pub.length) {
    lines.push(`**Published (${pub.length}):**`);
    for (const item of pub.slice(0, 10)) {
      lines.push(`• [${item.title || item.url}](${item.url})`);
    }
    if (upd.length) lines.push('');
  }
  if (upd.length) {
    lines.push(`**Optimized (${upd.length}):**`);
    for (const item of upd.slice(0, 10)) {
      lines.push(`• [${item.title || item.url}](${item.url})`);
    }
  }
  return lines;
}

function searchSectionLines(cmp, reportType) {
  const g = cmp.gscRange || cmp.range;
  const t = cmp.totals;
  const regionLabel = cmp.searchCountry === 'ARE'
    ? 'UAE organic search'
    : cmp.searchCountry
      ? `${cmp.searchCountry} organic search`
      : 'Organic search';

  const curCol = reportType === 'monthly' ? 'This month' : 'This week';
  const prevCol = reportType === 'monthly' ? 'Previous month' : 'Previous week';
  const curDates = shortRangeTxt(g.start, g.end);
  const prevDates = shortRangeTxt(g.prevStart, g.prevEnd);
  const posCur = t.position.cur == null ? 'n/a' : t.position.cur.toFixed(1);
  const posPrev = t.position.prev == null ? 'n/a' : t.position.prev.toFixed(1);

  return [
    `**${regionLabel}**`,
    `${curDates}, compared with ${prevDates}:`,
    '',
    `| Metric | ${curCol} | ${prevCol} |`,
    '| --- | --- | --- |',
    `| Clicks | ${n0(t.clicks.cur)} | ${n0(t.clicks.prev)} |`,
    `| Impressions | ${n0(t.impressions.cur)} | ${n0(t.impressions.prev)} |`,
    `| Average position | ${posCur} | ${posPrev} |`,
  ];
}

function fallbackNarration(cmp, reportType) {
  const t = cmp.totals;
  const noun = reportType === 'monthly' ? 'this month' : 'this week';
  const prevNoun = reportType === 'monthly' ? 'last month' : 'last week';
  const iPct = t.impressions.changePct;
  const imprDesc = iPct != null && Math.abs(iPct) < 8
    ? `Impressions were close to ${prevNoun}.`
    : (t.impressions.cur >= t.impressions.prev
      ? `Impressions were higher than ${prevNoun}.`
      : `Impressions were lower than ${prevNoun}.`);

  const clickDiff = t.clicks.cur - t.clicks.prev;
  const clickDesc = Math.abs(clickDiff) <= 1
    ? `Clicks were steady (${n0(t.clicks.cur)}).`
    : clickDiff > 0
      ? `Clicks were higher (${n0(t.clicks.cur)} compared with ${n0(t.clicks.prev)} ${prevNoun}).`
      : `Clicks were lower (${n0(t.clicks.cur)} compared with ${n0(t.clicks.prev)} ${prevNoun}).`;

  const topPage = cmp.topPageChanges?.[0];
  const pageNote = topPage
    ? ` ${topPage.page === '/' ? 'The homepage' : topPage.page} showed the largest page-level change: ${n0(topPage.clicks)} clicks ${noun}, compared with ${n0(topPage.prevClicks)} ${prevNoun}.`
    : '';

  return `${imprDesc} ${clickDesc}${pageNote} We’ll review the longer-term trend before drawing conclusions about the cause.`;
}

function fallbackQueriesToWatch(cmp, reportType) {
  const noun = reportType === 'monthly' ? 'this month' : 'this week';
  const prevNoun = reportType === 'monthly' ? 'last month' : 'last week';
  const lines = [];
  for (const q of (cmp.highImprZeroClick || []).slice(0, 2)) {
    lines.push(`• “${q.query}” — ${n0(q.impressions)} impressions, 0 clicks. Worth reviewing the relevant page and search listing if this matches the target audience.`);
  }
  for (const q of (cmp.notableQueryMovers || []).slice(0, 2)) {
    if (lines.length >= 3) break;
    lines.push(`• “${q.query}” — ${n0(q.clicks)} clicks ${noun}, compared with ${n0(q.prevClicks)} ${prevNoun}; ${n0(q.impressions)} impressions ${noun}.`);
  }
  if (!lines.length) {
    lines.push(`• No single query had enough search volume to flag a priority change ${noun}.`);
  }
  return lines;
}

function fallbackNextSteps(cmp, reportType) {
  const opp = cmp.highImprZeroClick?.[0];
  if (opp) {
    return `Review the target page and search listing for “${opp.query}”, and monitor core pages over a longer period.`;
  }
  return `Continue tracking core search terms and reviewing content performance over ${reportType === 'monthly' ? 'the coming month' : 'a longer period'}.`;
}

function defaultEmailSubject(client, cmp) {
  return `${client.name} SEO update | ${shortRangeTxt(cmp.range.start, cmp.range.end)}`;
}

// Structured report format: identical clean format for both team and clients.
function assembleEmail(client, cmp, p, reportType = 'weekly') {
  const nextLabel = reportType === 'monthly' ? 'Next month:' : 'Next week:';
  const regionWatch = cmp.searchCountry === 'ARE'
    ? 'UAE queries to watch'
    : cmp.searchCountry
      ? `${cmp.searchCountry} queries to watch`
      : 'Queries to watch';
  const baseUrl = clean(process.env.DASHBOARD_URL).replace(/\/+$/, '');
  const dashboardLink = baseUrl ? `${baseUrl}/dashboard/${client._id}` : '';
  const signature = clean(process.env.EMAIL_SIGNATURE) || 'Digi-tx Team';

  const watchLines = p.queriesToWatch
    ? p.queriesToWatch.split(/\r?\n/).map(l => l.trim()).filter(Boolean)
    : fallbackQueriesToWatch(cmp, reportType);

  const lines = [
    'Hi,',
    ...contentUpdatesLines(cmp, reportType),
    '',
    ...searchSectionLines(cmp, reportType),
    '',
    p.whatChanged || fallbackNarration(cmp, reportType),
    `**${regionWatch}**`,
    ...watchLines,
    '',
    `**${nextLabel}** ${p.nextSteps || fallbackNextSteps(cmp, reportType)}`,
  ];

  if (dashboardLink) {
    lines.push(`[View the SEO dashboard](${dashboardLink})`);
  }
  lines.push(`Best,\n${signature}`);
  return lines.join('\n').trimEnd();
}

// ---------- Draft writing (Claude) ----------
const pathOf = u => { try { const x = new URL(u); return x.pathname + x.search; } catch { return u; } };
const r1 = n => (n == null ? null : Math.round(n * 10) / 10);

function digestFacts(client, cmp, reportType = 'weekly') {
  const totals = Object.fromEntries(Object.entries(cmp.totals).map(([k, v]) => [
    k,
    k === 'position'
      ? { current: r1(v.cur), previous: r1(v.prev) }
      : { current: r1(v.cur), previous: r1(v.prev), changePct: r1(v.changePct) },
  ]));
  return {
    client: client.name,
    reportType,
    searchRegion: cmp.searchCountry || 'Global',
    searchConsolePeriod: `${cmp.gscRange.start} to ${cmp.gscRange.end}`,
    searchConsolePreviousPeriod: `${cmp.gscRange.prevStart} to ${cmp.gscRange.prevEnd}`,
    totals,
    topPageChanges: cmp.topPageChanges || [],
    highImpressionZeroClickQueries: cmp.highImprZeroClick || [],
    notableQueryMovers: cmp.notableQueryMovers || [],
    topQueries: (cmp.topQueries || []).filter(q => q.impressions >= 15 || q.clicks >= 3),
    workDone: cmp.workDone?.connected ? {
      platform: cmp.workDone.platform,
      published: (cmp.workDone.published || []).slice(0, 10).map(x => ({ title: x.title, url: x.url })),
      updated: (cmp.workDone.updated || []).slice(0, 10).map(x => ({ title: x.title, url: x.url })),
    } : null,
  };
}

const DIGEST_TAGS = ['slack', 'what_changed', 'queries_to_watch', 'next_steps'];

function parseDigest(text) {
  const any = DIGEST_TAGS.join('|');
  const grab = tag => {
    const m = text.match(new RegExp(`<${tag}>([\\s\\S]*?)(?:</${tag}>|(?=<(?:${any})>)|$)`));
    return m ? m[1] : '';
  };
  const clean2 = s => s.replace(new RegExp(`</?(?:${any})>`, 'g'), '').trim();
  return {
    slackText: clean2(grab('slack')) || clean2(text).slice(0, 900),
    parts: {
      whatChanged: clean2(grab('what_changed')),
      queriesToWatch: clean2(grab('queries_to_watch')),
      nextSteps: clean2(grab('next_steps')),
    },
  };
}

async function writeDigest(client, cmp, reportType = 'weekly') {
  const facts = digestFacts(client, cmp, reportType);
  const periodWord = reportType === 'monthly' ? 'this month' : 'this week';
  const prevWord = reportType === 'monthly' ? 'last month' : 'last week';
  const nextWord = reportType === 'monthly' ? 'next month' : 'next week';
  const subject = defaultEmailSubject(client, cmp);

  let parsed = { slackText: '', parts: { whatChanged: '', queriesToWatch: '', nextSteps: '' } };
  try {
    const prompt = `You write concise, plain-language sections of a ${reportType} SEO update for "${client.name}" (plus a brief Slack summary). Use ONLY the facts in the JSON.

Critical style & accuracy rules:
- Softened, factual narration: describe what happened in plain terms (e.g., "Impressions were close to ${prevWord}. Clicks were lower...", "average position was 16.5 compared with 15.2"). NEVER use dramatic or alarmist phrasing such as "dropped sharply", "plunged", "worsened", "ranking drop", or "critical".
- Never call a 1-impression query a priority or worth watching. Only highlight queries with meaningful volume (e.g., from highImpressionZeroClickQueries or notableQueryMovers with >= 15 impressions or >= 3 clicks).
- If topPageChanges has a clear leader (e.g., "/" = homepage), cite it calmly (e.g., "with the homepage showing the largest page-level change: 1 click ${periodWord}, compared with 16 ${prevWord}").
- Close the narration calmly when data is small or noisy (e.g., "We’ll review the longer-term trend before drawing conclusions about the cause.").
- Do not mention AI Overviews, competitors, greetings, tables, or sign-offs.

Write in exactly this format:
<slack>
In Slack mrkdwn (single *asterisks* for bold, • for bullets), under 800 characters: headline for "${subject}", 3 brief bullets covering content updates, organic search clicks/impressions, and queries to watch, plus 1 line on ${nextWord}.
</slack>
<what_changed>
2 to 3 plain sentences summarizing clicks, impressions, notable page-level change (if any in topPageChanges), and a calm takeaway. Do not repeat a table.
</what_changed>
<queries_to_watch>
1 to 3 bullet lines, each starting with "• " (e.g. • “Buy email security software” — 248 impressions, 0 clicks. If this matches ${client.name}’s target audience, we’ll review the relevant page and search listing.). Only use queries from highImpressionZeroClickQueries or notableQueryMovers; if both are empty, write one bullet saying no query had enough volume to flag ${periodWord}.
</queries_to_watch>
<next_steps>
1 concise, practical priority sentence for ${nextWord} based only on the data.
</next_steps>

Facts:
${JSON.stringify(facts)}`;

    const msg = await anthropic.messages.create({
      model: 'claude-sonnet-5',
      max_tokens: 1500,
      thinking: { type: 'disabled' },
      messages: [{ role: 'user', content: prompt }],
    });
    const text = msg.content.find(b => b.type === 'text')?.text || '';
    if (text) parsed = parseDigest(text);
  } catch (e) {
    console.error(`Claude digest write failed for ${client.name}, using deterministic fallback:`, e.message);
  }

  const slackFallback = `*${subject}*\n• Clicks: ${n0(cmp.totals.clicks.cur)} (prev ${n0(cmp.totals.clicks.prev)}) · Impressions: ${n0(cmp.totals.impressions.cur)}\n• ${parsed.parts.whatChanged || fallbackNarration(cmp, reportType)}`;
  return {
    slackText: parsed.slackText || slackFallback.slice(0, 900),
    emailSubject: subject.slice(0, 200),
    emailBody: assembleEmail(client, cmp, parsed.parts, reportType),
  };
}

// ---------- Weekly & Monthly drafts (safe to call any number of times) ----------
function istNow() {
  return new Date(Date.now() + 330 * 60000);
}

// Week = Monday to Sunday in IST.
function currentWeekKey() {
  const ist = istNow();
  const sinceMonday = (ist.getUTCDay() + 6) % 7;
  return fmtDate(new Date(ist.getTime() - sinceMonday * DAY_MS));
}

// Previous completed calendar month in IST (e.g., on Dec 1 -> 2026-11-01 to 2026-11-30).
function previousMonthPeriod() {
  const ist = istNow();
  const y = ist.getUTCFullYear();
  const m = ist.getUTCMonth(); // 0..11
  const startD = new Date(Date.UTC(y, m - 1, 1));
  const endD = new Date(Date.UTC(y, m, 0));
  const ym = `${startD.getUTCFullYear()}-${String(startD.getUTCMonth() + 1).padStart(2, '0')}`;
  return { weekKey: `monthly-${ym}`, start: fmtDate(startD), end: fmtDate(endD) };
}

async function deliverToClient(d, client, actorUsername) {
  const claimed = await Digest.findOneAndUpdate(
    { _id: d._id, status: { $in: ['draft', 'failed'] } },
    { $set: { status: 'sending', approvedBy: actorUsername } }
  );
  if (!claimed) return { ok: false, code: 409, message: 'This digest is not waiting for approval (already sent, sending or discarded).' };

  const prevStatus = claimed.status;
  const release = async (code, message) => {
    await Digest.updateOne({ _id: claimed._id }, { $set: { status: prevStatus } });
    return { ok: false, code, message };
  };

  const slackDone = claimed.delivery?.slack?.status === 'sent';
  const emailDone = claimed.delivery?.email?.status === 'sent';
  const wantSlack = client.slackEnabled !== false && !!client.slackWebhookUrl && !slackDone;
  const wantEmail = client.emailEnabled !== false && (client.emailRecipients?.length || 0) > 0 && !emailDone;
  if (!wantSlack && !wantEmail && !slackDone && !emailDone) {
    return release(400, 'Nothing to send to. Turn on Email (with recipients) or Slack (with a webhook) in Delivery settings.');
  }

  const emailText = finalEmailText(client, claimed.emailBody);

  const [slackRes, emailRes] = await Promise.allSettled([
    wantSlack ? sendSlack(client.slackWebhookUrl, claimed.slackText) : Promise.resolve(),
    wantEmail ? sendEmail({ to: client.emailRecipients, subject: claimed.emailSubject, text: emailText }) : Promise.resolve(),
  ]);

  const set = {};
  const record = (name, wanted, r) => {
    if (!wanted) return;
    set[`delivery.${name}.status`] = r.status === 'fulfilled' ? 'sent' : 'failed';
    set[`delivery.${name}.error`] = r.status === 'rejected' ? sendErr(r.reason) : '';
    set[`delivery.${name}.at`] = new Date();
  };
  record('slack', wantSlack, slackRes);
  record('email', wantEmail, emailRes);

  const failed = (wantSlack && slackRes.status === 'rejected') || (wantEmail && emailRes.status === 'rejected');
  set.status = failed ? 'failed' : 'sent';
  if (!failed) set.sentAt = new Date();
  await Digest.updateOne({ _id: claimed._id }, { $set: set });
  return { ok: true, status: set.status };
}

let digestRunning = false;
let digestJobStatus = {
  running: false,
  reportType: null,
  clientId: null,
  clientName: null,
  startedAt: null,
  finishedAt: null,
  durationMs: null,
  createdCount: 0,
  error: null,
  steps: [],
};

function initJobSteps() {
  return [
    { key: 'fetch', label: 'Fetching GA4, Search Console & CMS data', status: 'pending', startedAt: null, finishedAt: null, durationMs: null },
    { key: 'write', label: 'Generating softened SEO report', status: 'pending', startedAt: null, finishedAt: null, durationMs: null },
    { key: 'save', label: 'Saving draft', status: 'pending', startedAt: null, finishedAt: null, durationMs: null },
  ];
}

function setJobStep(key, status) {
  const now = Date.now();
  digestJobStatus.steps = digestJobStatus.steps.map(s => {
    if (s.key !== key) return s;
    if (status === 'active') return { ...s, status: 'active', startedAt: s.startedAt || now, finishedAt: null, durationMs: null };
    const started = s.startedAt || now;
    return { ...s, status, finishedAt: now, durationMs: now - started };
  });
}

async function createDigests({ reportType = 'weekly', clientId = null, force = false } = {}) {
  if (digestRunning) return;
  digestRunning = true;
  const type = reportType === 'monthly' ? 'monthly' : 'weekly';
  const jobStart = Date.now();
  digestJobStatus = {
    running: true,
    reportType: type,
    clientId: clientId ? String(clientId) : null,
    clientName: null,
    startedAt: jobStart,
    finishedAt: null,
    durationMs: null,
    createdCount: 0,
    error: null,
    steps: initJobSteps(),
  };

  try {
    const monthPeriod = type === 'monthly' ? previousMonthPeriod() : null;
    const baseWeekKey = type === 'monthly' ? monthPeriod.weekKey : currentWeekKey();

    const filter = clientId
      ? { _id: clientId }
      : type === 'monthly'
        ? { monthlyReport: true }
        : { weeklyReport: true };
    const clients = await Client.find(filter);

    if (!clients.length) {
      throw new Error('No matching client found to generate a draft.');
    }
    if (clients.length === 1) {
      digestJobStatus.clientName = clients[0].name;
    }

    for (const client of clients) {
      const clientStart = Date.now();
      try {
        const existingBase = await Digest.findOne({ clientId: client._id, weekKey: baseWeekKey });
        if (existingBase && !force) continue;

        let targetWeekKey = baseWeekKey;
        if (existingBase && ['sent', 'sending'].includes(existingBase.status)) {
          // Preserve already-sent report history and reuse any unsent regenerated draft or create a new draft key.
          const openDraft = await Digest.findOne({
            clientId: client._id,
            weekKey: new RegExp(`^${baseWeekKey}#`),
            status: { $in: ['draft', 'failed', 'discarded'] },
          }).sort({ updatedAt: -1 });
          targetWeekKey = openDraft ? openDraft.weekKey : `${baseWeekKey}#${Date.now().toString(36)}`;
        }

        const country = client.searchCountry === 'ALL' ? 'ALL' : (client.searchCountry || 'ARE');
        const cmpQuery = type === 'monthly'
          ? { start: monthPeriod.start, end: monthPeriod.end, country }
          : { days: 7, country };

        setJobStep('fetch', 'active');
        const cmp = await buildComparison(client, cmpQuery);
        setJobStep('fetch', 'done');

        setJobStep('write', 'active');
        const text = await writeDigest(client, cmp, type);
        setJobStep('write', 'done');

        setJobStep('save', 'active');
        const totalMs = Date.now() - clientStart;
        await Digest.findOneAndUpdate(
          { clientId: client._id, weekKey: targetWeekKey },
          {
            $set: {
              ...text,
              reportType: type,
              range: { start: cmp.range.start, end: cmp.range.end },
              status: 'draft',
              delivery: {},
              teamDelivery: {},
              approvedBy: null,
              sentAt: null,
              generationMs: totalMs,
            },
          },
          { upsert: true, new: true }
        );
        setJobStep('save', 'done');
        digestJobStatus.createdCount += 1;
        console.log(`${type} digest draft ready (awaiting manual send): ${client.name} (${targetWeekKey}) in ${totalMs}ms`);
      } catch (e) {
        console.error(`${type} digest failed for ${client.name}:`, e.message);
        digestJobStatus.error = `${client.name}: ${e.message}`;
        const activeStep = digestJobStatus.steps.find(s => s.status === 'active');
        if (activeStep) setJobStep(activeStep.key, 'error');
      }
    }
  } catch (e) {
    digestJobStatus.error = e.message;
  } finally {
    const end = Date.now();
    digestJobStatus.running = false;
    digestJobStatus.finishedAt = end;
    digestJobStatus.durationMs = end - jobStart;
    digestRunning = false;
  }
}

async function createWeeklyDrafts(opts = {}) {
  return createDigests({ ...opts, reportType: opts.reportType || 'weekly' });
}

// ---------- Digest + delivery-settings routes ----------
app.get('/api/delivery', requireAuth, requireAdmin, async (req, res) => {
  const clients = await Client.find().sort({ name: 1 });
  res.json(clients.map(c => ({
    id: c._id,
    name: c.name,
    weeklyReport: c.weeklyReport === true,
    monthlyReport: c.monthlyReport === true,
    autoSendToClient: c.autoSendToClient === true,
    searchCountry: c.searchCountry || 'ARE',
    emailEnabled: c.emailEnabled !== false,
    slackEnabled: c.slackEnabled !== false,
    hasWebhook: !!c.slackWebhookUrl,
    webhookHint: c.slackWebhookUrl ? `…${c.slackWebhookUrl.slice(-6)}` : '',
    emailRecipients: c.emailRecipients || [],
    teamEmails: c.teamEmails || [],
    loginUsername: c.loginUsername || '',
    hasLoginPassword: !!c.loginPasswordEnc,
  })));
});

app.put('/api/clients/:id/delivery', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Client not found.' });
  const client = await Client.findById(req.params.id);
  if (!client) return res.status(404).json({ message: 'Client not found.' });

  const fieldFor = {
    teamEmails: 'teamEmails',
    weeklyReport: 'weeklyReport',
    monthlyReport: 'monthlyReport',
    autoSendToClient: 'autoSendToClient',
    searchCountry: 'searchCountry',
    emailEnabled: 'emailEnabled',
    slackEnabled: 'slackEnabled',
    loginUsername: 'loginUsername',
    loginPassword: 'loginPasswordEnc',
  };
  const missing = Object.entries(fieldFor).filter(([key, path]) => req.body[key] !== undefined && !Client.schema.path(path)).map(([, path]) => path);
  if (missing.length) {
    return res.status(500).json({ message: `models.js is missing these fields in clientSchema: ${missing.join(', ')}. Add them, push, and wait for Render to redeploy.` });
  }

  const {
    slackWebhookUrl, emailRecipients, teamEmails,
    weeklyReport, monthlyReport, autoSendToClient, searchCountry,
    emailEnabled, slackEnabled, loginUsername, loginPassword,
  } = req.body;

  if (typeof weeklyReport === 'boolean') client.weeklyReport = weeklyReport;
  if (typeof monthlyReport === 'boolean') client.monthlyReport = monthlyReport;
  if (typeof autoSendToClient === 'boolean') client.autoSendToClient = autoSendToClient;
  if (typeof searchCountry === 'string') {
    const code = searchCountry.trim().toUpperCase();
    client.searchCountry = code === 'ALL' || /^[A-Z]{3}$/.test(code) ? code : 'ARE';
  }
  if (typeof emailEnabled === 'boolean') client.emailEnabled = emailEnabled;
  if (typeof slackEnabled === 'boolean') client.slackEnabled = slackEnabled;

  if (typeof loginUsername === 'string') client.loginUsername = loginUsername.trim().slice(0, 100);
  if (typeof loginPassword === 'string') {
    const pw = loginPassword.trim();
    if (pw.length > 200) return res.status(400).json({ message: 'That password is too long.' });
    try { client.loginPasswordEnc = pw ? encryptSecret(pw) : ''; } catch (e) { return res.status(400).json({ message: e.message }); }
  }

  if (typeof slackWebhookUrl === 'string') {
    const url = slackWebhookUrl.trim();
    if (url && !SLACK_RE.test(url)) {
      return res.status(400).json({ message: 'That is not a Slack webhook URL. It should start with https://hooks.slack.com/services/' });
    }
    client.slackWebhookUrl = url;
  }

  if (emailRecipients !== undefined) {
    const raw = Array.isArray(emailRecipients) ? emailRecipients : String(emailRecipients).split(/[,;\s]+/);
    const list = [...new Set(raw.map(s => String(s).trim().toLowerCase()).filter(Boolean))];
    const bad = list.find(e => !EMAIL_RE.test(e));
    if (bad) return res.status(400).json({ message: `"${bad}" is not a valid email address.` });
    if (list.length > 10) return res.status(400).json({ message: 'Use 10 email addresses or fewer per client.' });
    client.emailRecipients = list;
  }

  if (teamEmails !== undefined) {
    const r = parseEmails(teamEmails);
    if (r.error) return res.status(400).json({ message: `Team emails: ${r.error}` });
    client.teamEmails = r.list;
  }

  const emailReady = client.emailEnabled !== false && ((client.emailRecipients?.length || 0) + (client.teamEmails?.length || 0)) > 0;
  const slackReady = client.slackEnabled !== false && !!client.slackWebhookUrl;
  if ((client.weeklyReport === true || client.monthlyReport === true) && !emailReady && !slackReady) {
    return res.status(400).json({ message: 'Add at least one email recipient (with Email on), or a Slack webhook (with Slack on), before turning reports on.' });
  }
  if (client.autoSendToClient === true && !(client.emailEnabled !== false && (client.emailRecipients?.length || 0) > 0) && !slackReady) {
    return res.status(400).json({ message: 'Add at least one client email recipient or Slack webhook before turning automatic send to client on.' });
  }

  await client.save();
  res.json({ status: 'ok' });
});

app.get('/api/digests', requireAuth, requireAdmin, async (req, res) => {
  const digests = await Digest.find().sort({ createdAt: -1 }).limit(60).lean();
  const clients = await Client.find({ _id: { $in: digests.map(d => d.clientId) } }).lean();
  const byId = new Map(clients.map(c => [String(c._id), c]));
  res.json(digests.map(d => {
    const c = byId.get(String(d.clientId));
    return {
      id: d._id,
      clientId: d.clientId,
      clientName: c?.name || 'Deleted client',
      reportType: d.reportType || (String(d.weekKey || '').startsWith('monthly-') ? 'monthly' : 'weekly'),
      weekKey: d.weekKey,
      range: d.range,
      status: d.status,
      slackText: d.slackText,
      emailSubject: d.emailSubject,
      emailBody: d.emailBody,
      delivery: d.delivery || {},
      approvedBy: d.approvedBy,
      sentAt: d.sentAt,
      slackConfigured: c?.slackEnabled !== false && !!c?.slackWebhookUrl,
      emailCount: c?.emailEnabled !== false ? (c?.emailRecipients?.length || 0) : 0,
      hasWebhook: !!c?.slackWebhookUrl,
      teamCount: c?.emailEnabled !== false ? (c?.teamEmails?.length || 0) : 0,
      teamDelivery: d.teamDelivery || {},
      weeklyReport: c?.weeklyReport === true,
      monthlyReport: c?.monthlyReport === true,
      autoSendToClient: c?.autoSendToClient === true,
      generationMs: d.generationMs ?? null,
      updatedAt: d.updatedAt,
    };
  }));
});

app.get('/api/digests/status', requireAuth, requireAdmin, (req, res) => {
  res.json({
    ...digestJobStatus,
    elapsedMs: digestJobStatus.running && digestJobStatus.startedAt
      ? Date.now() - digestJobStatus.startedAt
      : digestJobStatus.durationMs,
  });
});

app.patch('/api/digests/:id', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const existing = await Digest.findById(req.params.id);
  if (!existing) return res.status(404).json({ message: 'Digest not found.' });

  const set = {};
  const { slackText, emailSubject, emailBody } = req.body;
  if (typeof slackText === 'string') set.slackText = slackText.slice(0, 4000);
  if (typeof emailSubject === 'string') set.emailSubject = emailSubject.slice(0, 200);
  if (typeof emailBody === 'string') set.emailBody = emailBody.slice(0, 10000);

  const d = await Digest.findOneAndUpdate({ _id: req.params.id, status: { $in: ['draft', 'failed'] } }, { $set: set });
  if (!d) return res.status(409).json({ message: 'Only drafts can be edited.' });
  res.json({ status: 'ok' });
});

app.post('/api/digests/:id/discard', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const existing = await Digest.findById(req.params.id);
  if (!existing) return res.status(404).json({ message: 'Digest not found.' });

  const d = await Digest.findOneAndUpdate({ _id: req.params.id, status: { $in: ['draft', 'failed'] } }, { $set: { status: 'discarded' } });
  if (!d) return res.status(409).json({ message: 'Only drafts can be discarded.' });
  res.json({ status: 'ok' });
});

app.delete('/api/digests/:id', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const d = await Digest.findOneAndDelete({ _id: req.params.id, status: 'discarded' });
  if (!d) return res.status(409).json({ message: 'Only discarded drafts can be deleted.' });
  res.json({ status: 'ok' });
});

// Sends (or resends) the team email for one draft. Uses the exact same format.
app.post('/api/digests/:id/send-team', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const d = await Digest.findById(req.params.id);
  if (!d) return res.status(404).json({ message: 'Digest not found.' });
  const client = await Client.findById(d.clientId);
  if (!client) return res.status(404).json({ message: 'The client for this digest no longer exists.' });
  if (client.emailEnabled === false || !(client.teamEmails || []).length) {
    return res.status(400).json({ message: 'No team emails are set for this client, or email is switched off. Check Delivery settings.' });
  }
  const status = await sendTeamCopy(d, client);
  res.json({ status });
});

// Testing: sends a copy to an address you choose (and optionally to the client's Slack channel).
// Never touches the digest's status, never reaches the client's email recipients.
app.post('/api/digests/:id/test-send', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const d = await Digest.findById(req.params.id);
  if (!d) return res.status(404).json({ message: 'Digest not found.' });
  const client = await Client.findById(d.clientId);

  const email = String(req.body?.email || '').trim().toLowerCase();
  const wantSlack = req.body?.slack === true;
  if (!email && !wantSlack) return res.status(400).json({ message: 'Enter a test email address, or tick the Slack option.' });
  if (email && !EMAIL_RE.test(email)) return res.status(400).json({ message: 'That test email address is not valid.' });
  if (wantSlack && !client?.slackWebhookUrl) return res.status(400).json({ message: 'This client has no Slack webhook saved.' });

  const [emailRes, slackRes] = await Promise.allSettled([
    email ? sendEmail({ to: [email], subject: `[TEST] ${d.emailSubject}`, text: finalEmailText(client || {}, d.emailBody, { masked: true }) }) : Promise.resolve(),
    wantSlack ? sendSlack(client.slackWebhookUrl, `*[TEST, not the real report]*\n${d.slackText}`) : Promise.resolve(),
  ]);

  const result = {};
  if (email) result.email = emailRes.status === 'fulfilled' ? 'sent' : `failed: ${sendErr(emailRes.reason)}`;
  if (wantSlack) result.slack = slackRes.status === 'fulfilled' ? 'sent' : `failed: ${sendErr(slackRes.reason)}`;
  res.json(result);
});

app.post('/api/digests/:id/approve', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Digest not found.' });
  const existing = await Digest.findById(req.params.id);
  if (!existing) return res.status(404).json({ message: 'Digest not found.' });

  const reportType = existing.reportType || (String(existing.weekKey || '').startsWith('monthly-') ? 'monthly' : 'weekly');
  if (reportType !== 'monthly') {
    return res.status(400).json({ message: 'Only Monthly reports can be sent to clients. Weekly reports are for the team only.' });
  }

  const client = await Client.findById(existing.clientId);
  if (!client) return res.status(404).json({ message: 'The client for this digest no longer exists.' });

  const out = await deliverToClient(existing, client, req.user.username);
  if (!out.ok) return res.status(out.code).json({ message: out.message });
  res.json({ status: out.status });
});

app.post('/api/digests/generate', requireAuth, requireAdmin, async (req, res) => {
  if (digestRunning) return res.status(409).json({ message: 'A run is already in progress. Give it a minute, then refresh.' });
  const reportType = req.body?.reportType === 'monthly' ? 'monthly' : 'weekly';
  const rawClientId = req.body?.clientId;
  const singleClient = req.body?.singleClient === true || rawClientId !== undefined;
  const clientId = mongoose.isValidObjectId(rawClientId) ? String(rawClientId) : null;

  if (singleClient && !clientId) {
    return res.status(400).json({ message: 'Please select a valid client before generating a draft.' });
  }

  if (!clientId) {
    const flag = reportType === 'monthly' ? { monthlyReport: true } : { weeklyReport: true };
    if ((await Client.countDocuments(flag)) === 0) {
      return res.status(400).json({ message: `No clients have ${reportType} reports ON. Pick a specific client, or switch one ON in Delivery settings.` });
    }
  }

  createDigests({ reportType, clientId, force: req.body?.force === true }).catch(e => console.error('Digest run failed:', e.message));
  res.status(202).json({ status: 'started', reportType, clientId });
});

// Called by an external scheduler. Secret goes in a header, never the URL.
function checkCronSecret(req) {
  const secret = process.env.CRON_SECRET || '';
  const given = String(req.headers['x-cron-secret'] || '');
  return secret.length >= 16 && given.length === secret.length &&
    crypto.timingSafeEqual(Buffer.from(given), Buffer.from(secret));
}

app.post('/api/cron/weekly-digest', (req, res) => {
  if (!checkCronSecret(req)) return res.status(401).json({ message: 'Unauthorized.' });
  const type = req.query.type === 'monthly' ? 'monthly' : 'weekly';
  res.status(202).json({ status: 'started', reportType: type, weekKey: type === 'monthly' ? previousMonthPeriod().weekKey : currentWeekKey() });
  createDigests({ reportType: type }).catch(e => console.error('Scheduled digest run failed:', e.message));
});

app.post('/api/cron/monthly-digest', (req, res) => {
  if (!checkCronSecret(req)) return res.status(401).json({ message: 'Unauthorized.' });
  res.status(202).json({ status: 'started', reportType: 'monthly', weekKey: previousMonthPeriod().weekKey });
  createDigests({ reportType: 'monthly' }).catch(e => console.error('Monthly digest run failed:', e.message));
});

// Scheduled draft creation only (emails are sent manually via Send to Team / Send to Client).
cron.schedule('0 8 * * 1', () => {
  createDigests({ reportType: 'weekly' }).catch(e => console.error('Weekly digest run failed:', e.message));
}, { timezone: 'Asia/Kolkata' });

cron.schedule('0 8 1 * *', () => {
  createDigests({ reportType: 'monthly' }).catch(e => console.error('Monthly digest run failed:', e.message));
}, { timezone: 'Asia/Kolkata' });



// ---------- ROUTES ----------

// ---------- ROUTES ----------

// The frontend expects `id`, so map Mongo's _id to it
app.get('/api/clients', requireAuth, async (req, res) => {
  const filter = req.user.allClients ? {} : { _id: { $in: req.user.clientIds } };
  const clients = await Client.find(filter).sort({ name: 1 });
  res.json(clients.map(c => ({ id: c._id, name: c.name, status: c.status })));
});

app.post('/api/clients', requireAuth, requireAdmin, async (req, res) => {
  const { name, ga4PropertyId, gscSiteUrl, semrushDomain, cmsApiKey } = req.body;
  if (!name || !ga4PropertyId || !gscSiteUrl) {
    return res.status(400).json({ message: 'Client name, GA4 Property ID, and Search Console Site URL are required.' });
  }

  try {
    await getTrafficData(ga4PropertyId);
  } catch (e) {
    return res.status(400).json({ message: `GA4 connection failed. Confirm the Property ID is correct and the service account has Viewer access. (${e.message})` });
  }

  try {
    await getSearchData(gscSiteUrl);
  } catch (e) {
    return res.status(400).json({ message: `Search Console connection failed. Confirm the site URL matches exactly (use sc-domain:example.com for Domain properties) and the service account has been added as a user. (${e.message})` });
  }

  if (semrushDomain) {
    try {
      await getDomainOverview(semrushDomain);
    } catch (e) {
      console.warn(`Semrush check failed for ${name} (non-blocking): ${e.message}`);
    }
  }

  let cmsPlatform = null;
  let cmsApiKeyEnc = '';
  const cleanCmsKey = typeof cmsApiKey === 'string' ? cmsApiKey.trim() : '';
  if (cleanCmsKey) {
    try {
      const verified = await detectAndVerifyCmsKey(cleanCmsKey, gscSiteUrl);
      cmsPlatform = verified.platform;
      cmsApiKeyEnc = encryptSecret(cleanCmsKey);
    } catch (e) {
      return res.status(400).json({ message: e.message });
    }
  }

  const client = await Client.create({
    name,
    ga4PropertyId,
    gscSiteUrl,
    semrushDomain: semrushDomain || null,
    cmsPlatform,
    cmsApiKeyEnc,
    status: 'verified',
  });

  refreshClient(client).catch(err => console.error('Initial refresh failed:', err.message));
  res.json({ id: client._id });
});

app.put('/api/clients/:id/cms', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ message: 'Client not found.' });
  const client = await Client.findById(req.params.id);
  if (!client) return res.status(404).json({ message: 'Client not found.' });

  const rawKey = typeof req.body?.cmsApiKey === 'string' ? req.body.cmsApiKey.trim() : '';
  if (!rawKey) {
    client.cmsPlatform = null;
    client.cmsApiKeyEnc = '';
    await client.save();
    compareCache.clear();
    return res.json({ connected: false, platform: null });
  }

  try {
    const verified = await detectAndVerifyCmsKey(rawKey, client.gscSiteUrl);
    client.cmsPlatform = verified.platform;
    client.cmsApiKeyEnc = encryptSecret(rawKey);
    await client.save();
    compareCache.clear();
    res.json({ connected: true, platform: verified.platform });
  } catch (e) {
    res.status(400).json({ message: e.message });
  }
});

app.get('/api/dashboard/:clientId', requireAuth, requireClientAccess, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.clientId)) {
    return res.status(404).json({ message: 'Client not found.' });
  }
  const client = await Client.findById(req.params.clientId);
  if (!client) return res.status(404).json({ message: 'Client not found.' });

  const snapshot = await Snapshot.findOne({ clientId: client._id });
  if (!snapshot) return res.status(404).json({ message: 'No data yet — trigger a refresh.' });

  res.json({
    client: client.name,
    cms: { connected: !!client.cmsApiKeyEnc, platform: client.cmsPlatform || null },
    data: snapshot.data,
    insights: snapshot.insights,
    updatedAt: snapshot.updatedAt,
  });
});

app.post('/api/dashboard/:clientId/refresh', requireAuth, requireClientAccess, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.clientId)) {
    return res.status(404).json({ message: 'Client not found.' });
  }
  const client = await Client.findById(req.params.clientId);
  if (!client) return res.status(404).json({ message: 'Client not found.' });

  try {
    await refreshClient(client);
    res.json({ status: 'ok' });
  } catch (e) {
    res.status(500).json({ message: `Refresh failed: ${e.message}` });
  }
});

app.post('/api/dashboard/:clientId/ask', requireAuth, requireClientAccess, async (req, res) => {
  const { question } = req.body;
  if (!question || !question.trim()) {
    return res.status(400).json({ message: 'Question cannot be empty.' });
  }
  if (!mongoose.isValidObjectId(req.params.clientId)) {
    return res.status(404).json({ message: 'Client not found.' });
  }

  const client = await Client.findById(req.params.clientId);
  if (!client) return res.status(404).json({ message: 'Client not found.' });

  const snapshot = await Snapshot.findOne({ clientId: client._id });
  if (!snapshot) return res.status(400).json({ message: 'No data yet for this client — refresh first.' });

  try {
    const msg = await anthropic.messages.create({
      model: 'claude-sonnet-5',
      max_tokens: 1024,
      thinking: { type: 'disabled' },
      messages: [{
        role: 'user',
        content: `You are an SEO analyst assistant for the client "${client.name}". Answer the question using ONLY the data below — cite specific numbers where relevant. If the data doesn't contain what's needed to answer, say so plainly rather than guessing.\n\nData:\n${JSON.stringify(snapshot.data)}\n\nQuestion: ${question}`,
      }],
    });
    const textBlock = msg.content.find(block => block.type === 'text');
    res.json({ answer: textBlock?.text || 'Claude returned no readable text.' });
  } catch (e) {
    console.error('Ask Claude failed:', e.message);
    res.status(500).json({ message: `Claude request failed: ${e.message}` });
  }
});

app.delete('/api/clients/:id', requireAuth, requireAdmin, async (req, res) => {
  if (!mongoose.isValidObjectId(req.params.id)) {
    return res.status(404).json({ message: 'Client not found.' });
  }
  await Snapshot.deleteOne({ clientId: req.params.id });
  await Client.findByIdAndDelete(req.params.id);
  await User.updateMany({}, { $pull: { clientIds: req.params.id } });
  res.json({ status: 'ok' });
});

// ---------- SCHEDULED DAILY REFRESH ----------
cron.schedule('0 6 * * *', async () => {
  console.log('Running daily refresh for all clients…');
  const clients = await Client.find();
  for (const client of clients) {
    try {
      await refreshClient(client);
      console.log(`Refreshed ${client.name}`);
    } catch (e) {
      console.error(`Failed to refresh ${client.name}:`, e.message);
    }
  }
});



app.use((err, req, res, next) => {
  console.error('Unhandled error:', err.stack || err);
  if (res.headersSent) return next(err);
  const detail = req.user?.role === 'admin' ? err.message : 'Please try again.';
  res.status(500).json({ message: `Server error: ${detail}` });
});

// ---------- START ----------
const PORT = process.env.PORT || 4000;
app.listen(PORT, () => console.log(`Backend running on http://localhost:${PORT}`));