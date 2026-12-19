/**
 * ============================================================
 * email-worker/send-email.js  —  v6.0 (Supabase migration from Firebase/Firestore)
 *
 * MIGRATION SUMMARY (Firebase → Supabase):
 *
 *   • firebase-admin / Firestore  → @supabase/supabase-js (service-role key)
 *   • admin.initializeApp()       → createClient(url, serviceRoleKey)
 *   • BASE(uid).collection(x)    → supabase.from(x).select().eq('uid', uid)
 *   • .get() / snap.forEach()    → supabase query → data array
 *   • admin.firestore.FieldValue.serverTimestamp() → new Date().toISOString()
 *   • emailSentToday sub-collection → email_sent_today table
 *   • emailLogs sub-collection       → email_logs table
 *   • emailRunLogs sub-collection    → email_run_logs table
 *   • users collection listing       → admin_profile table (all rows)
 *   • data/emailSubscription doc     → email_subscriptions table
 *   • data/profile doc               → admin_profile table (office_name col)
 *
 * TABLE MAP (Firestore collection → Supabase table):
 *   advance_payments              → advance_payments     (uid, is_archived, …)
 *   business_analysis_archives    → business_analysis_archives (uid, meta jsonb, …)
 *   donations                     → donations            (uid, is_archived, …)
 *   tasks                         → tasks                (uid, status, date, …)
 *   office_issues                 → office_issues        (uid, status, priority, …)
 *   accounts / accountsArchive_*  → premium_accounts     (uid, type, slip_no, deposit, balance, date, …)
 *   emailSentToday/{today}_{key}  → email_sent_today     (uid, page_key, sent_date)
 *   emailLogs                     → email_logs           (uid, …)
 *   emailRunLogs                  → email_run_logs       (uid, …)
 *
 * UNCHANGED:
 *   • All email HTML templates (emailShell, tableHTML, builders, PAGE_MAP)
 *   • Nodemailer transport / GMAIL_* secrets
 *   • getTargetPage() / getBengaliDateLabel() / Dhaka time helpers
 *   • FIX 4 (odd-hour aliases) and FIX 5 (deduplication) logic — now using
 *     Supabase upsert with a UNIQUE constraint on (uid, page_key, sent_date).
 *   • FIX 6 (email log schema parity with push logs).
 * ============================================================
 */

'use strict';

const { createClient } = require('@supabase/supabase-js');
const nodemailer        = require('nodemailer');
// Node.js < 22 has no native WebSocket — the Supabase Realtime client needs
// the 'ws' package passed explicitly as the transport option.
const ws               = require('ws');

// ── 1. Supabase Admin init ────────────────────────────────────
// Uses the SERVICE ROLE key (server-side only — never expose in the browser).
// Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in GitHub Secrets.

if (!process.env.SUPABASE_URL || !process.env.SUPABASE_SERVICE_ROLE_KEY) {
    console.error('❌ Missing Supabase credentials. Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in GitHub Secrets.');
    process.exit(1);
}

if (!process.env.GMAIL_USER || !process.env.GMAIL_APP_PASSWORD) {
    console.error('❌ Missing Gmail credentials. Check GitHub Secrets.');
    process.exit(1);
}

const supabase = createClient(
    process.env.SUPABASE_URL,
    process.env.SUPABASE_SERVICE_ROLE_KEY,
    { auth: { persistSession: false }, realtime: { transport: ws } }
);

// ── 2. Nodemailer transporter ─────────────────────────────────

const transporter = nodemailer.createTransport({
    service: 'gmail',
    auth: {
        user: process.env.GMAIL_USER,
        pass: process.env.GMAIL_APP_PASSWORD
    }
});

// ── 3. Dhaka time helpers ─────────────────────────────────────

const DHAKA_OFFSET_MS = 6 * 60 * 60 * 1000;

function getDhakaDate() {
    return new Date(new Date().getTime() + DHAKA_OFFSET_MS);
}

function getTodayStr() {
    const d = getDhakaDate();
    return d.getUTCFullYear() + '-' +
        String(d.getUTCMonth() + 1).padStart(2, '0') + '-' +
        String(d.getUTCDate()).padStart(2, '0');
}

function getBengaliDateLabel() {
    const d      = getDhakaDate();
    if (CUR_LANG === 'en') {   // EN-1: English recipient
        const daysEn   = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'];
        const monthsEn = ['January','February','March','April','May','June',
                          'July','August','September','October','November','December'];
        return `${daysEn[d.getUTCDay()]}, ${d.getUTCDate()} ${monthsEn[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
    }
    const days   = ['রবিবার','সোমবার','মঙ্গলবার','বুধবার','বৃহস্পতিবার','শুক্রবার','শনিবার'];
    const months = ['জানুয়ারি','ফেব্রুয়ারি','মার্চ','এপ্রিল','মে','জুন',
                    'জুলাই','আগস্ট','সেপ্টেম্বর','অক্টোবর','নভেম্বর','ডিসেম্বর'];
    const toBn   = n => String(n).replace(/\d/g, ch => '০১২৩৪৫৬৭৮৯'[+ch]);
    return `${days[d.getUTCDay()]}, ${toBn(d.getUTCDate())} ${months[d.getUTCMonth()]} ${toBn(d.getUTCFullYear())}`;
}

/**
 * Resolve which page to send.
 *  - Reads TARGET_PAGE env var (set by workflow step).
 *  - Falls back to deriving from Dhaka hour if not set.
 *  - Returns null if current Dhaka time is in the silent window (10 PM – 10 AM).
 */
function getTargetPage() {
    if (process.env.TARGET_PAGE) {
        return process.env.TARGET_PAGE.trim();
    }
    const dhakaHour = getDhakaDate().getUTCHours();
    if (dhakaHour < 10 || dhakaHour >= 22) return null;
    // FIX 4: odd-hour aliases preserved — each slot covers two hours.
    const map = {
         9: 'help',            10: 'help',            11: 'help',
        12: 'office_issue',    13: 'office_issue',
        14: 'business_stats',  15: 'business_stats',
        16: 'premium_submit',  17: 'premium_submit',
        18: 'advance_payment', 19: 'advance_payment',
        20: 'donation',        21: 'donation',
    };
    return map[dhakaHour] || null;
}

// ── 3b. Recipient language (EN-1) ─────────────────────────────
// Each recipient's language is read from settings.language ('en' or 'bn') and held in CUR_LANG
// while that one recipient's e-mail is built and sent (the users are processed one after the
// other, never in parallel). L(bn) returns the English text for a Bangla text in English mode;
// in Bangla mode, or when a text has no entry, it returns the Bangla text unchanged.
// Log lines (email_logs, email_run_logs) and console lines are NOT translated: they stay Bangla.
let CUR_LANG = 'bn';

const EN = {
    // shell: header, tip box, footer, sender name
    'অফিস ম্যানেজমেন্ট সিস্টেম': 'Office Management System',
    'দ্রুত টিপস': 'Quick tip',
    'নিয়মিত রেকর্ড আপডেট রাখুন। কোনো মুলতবি কাজ থাকলে দ্রুত সম্পন্ন করুন।': 'Keep your records updated regularly. Complete any pending work promptly.',
    'এই ইমেইল স্বয়ংক্রিয়ভাবে পাঠানো হয়েছে। ইমেইল বন্ধ করতে অ্যাকাউন্ট সেটিংসে যান।': 'This e-mail was sent automatically. To stop e-mails, go to your account settings.',
    // time slots
    '⏰ সকাল ১০টা': '⏰ 10 AM',
    '⏰ দুপুর ১২টা': '⏰ 12 noon',
    '⏰ বিকাল ২টা': '⏰ 2 PM',
    '⏰ বিকাল ৪টা': '⏰ 4 PM',
    '⏰ সন্ধ্যা ৬টা': '⏰ 6 PM',
    '⏰ রাত ৮টা': '⏰ 8 PM',
    // badges
    'উচ্চ': 'High',
    'সাধারণ': 'Normal',
    'কম': 'Low',
    // defaults of the tasks fetcher (kept Bangla in the data, translated only when shown)
    '(তারিখ নেই)': '(no date)',
    'শিরোনামহীন': 'Untitled',
    // table headings
    'কোড': 'Code',
    'নাম': 'Name',
    'শাখা': 'Branch',
    'ধরণ': 'Type',
    'বিবরণ': 'Description',
    'টাকা': 'Amount',
    'তারিখ': 'Date',
    'ইনচার্জ': 'Incharge',
    'তৈরিকারী': 'Created by',
    'টাস্কের শিরোনাম': 'Task title',
    'নির্ধারিত তারিখ': 'Due date',
    'সমস্যার বিবরণ': 'Issue description',
    'গুরুত্ব': 'Priority',
    'স্লিপ নং': 'Slip No.',
    'জমা': 'Deposit',
    'বকেয়া': 'Due',
    // advance payment
    'সক্রিয় পরিশোধ রেকর্ড': 'Active payment records',
    'কোনো সক্রিয় রেকর্ড নেই।': 'No active records.',
    'সক্রিয় মোট:': 'Active total:',
    'আর্কাইভ রেকর্ড': 'Archived records',
    'কোনো আর্কাইভ রেকর্ড নেই।': 'No archived records.',
    'আর্কাইভ মোট:': 'Archived total:',
    'অগ্রিম পরিশোধ — সম্পূর্ণ তালিকা': 'Advance Payment — Full List',
    'সক্রিয় ও আর্কাইভ সহ সকল রেকর্ড': 'All records, active and archived',
    'সক্রিয় রেকর্ড': 'Active records',
    'সক্রিয় মোট টাকা': 'Active total amount',
    'সর্বমোট টাকা': 'Grand total amount',
    // business statistics
    'সকল ব্যবসা পরিসংখ্যান রিপোর্ট': 'All business statistics reports',
    'কোনো সংরক্ষিত রিপোর্ট পাওয়া যায়নি।': 'No saved reports were found.',
    'ব্যবসা পরিসংখ্যান — সম্পূর্ণ তালিকা': 'Business Statistics — Full List',
    'সকল সংরক্ষিত রিপোর্টের বিবরণ': 'Details of all saved reports',
    'মোট রিপোর্ট': 'Total reports',
    // donation (money collection)
    'সক্রিয় অর্থ সংগ্রহ রেকর্ড': 'Active money collection records',
    'কোনো সক্রিয় অর্থ সংগ্রহ রেকর্ড নেই।': 'No active money collection records.',
    'অর্থ সংগ্রহ — সম্পূর্ণ তালিকা': 'Money Collection — Full List',
    'সক্রিয় মোট': 'Active total',
    // help (tasks)
    'মুলতবি টাস্কসমূহ': 'Pending tasks',
    '⚠️ এই টাস্কগুলো এখনও সম্পন্ন হয়নি। দ্রুত সম্পন্ন করুন।': '⚠️ These tasks are not completed yet. Please complete them soon.',
    'অভিনন্দন! সকল টাস্ক সম্পন্ন হয়েছে।': 'Congratulations! All tasks are completed.',
    'সম্পন্ন টাস্কসমূহ': 'Completed tasks',
    'এখনো কোনো টাস্ক সম্পন্ন হয়নি।': 'No task has been completed yet.',
    'সহায়তা — সম্পূর্ণ টাস্ক তালিকা': 'Help — Full Task List',
    'মুলতবি ও সম্পন্ন সকল টাস্কের বিবরণ': 'Details of all pending and completed tasks',
    'মুলতবি টাস্ক': 'Pending tasks',
    'মেয়াদোত্তীর্ণ': 'Overdue',
    'সম্পন্ন টাস্ক': 'Completed tasks',
    // office issues
    'চলমান সমস্যাসমূহ': 'Ongoing issues',
    'তাৎক্ষণিক পদক্ষেপ নিন।': 'take immediate action.',
    'কোনো চলমান সমস্যা নেই। সবকিছু ঠিকঠাক আছে!': 'No ongoing issues. Everything is in order!',
    'সমাধানকৃত সমস্যাসমূহ': 'Resolved issues',
    'কোনো সমাধানকৃত সমস্যা নেই।': 'No resolved issues.',
    'অফিস সমস্যা ও সমাধান — সম্পূর্ণ তালিকা': 'Office Issues and Solutions — Full List',
    'চলমান ও সমাধানকৃত সকল সমস্যার স্ট্যাটাস': 'Status of all ongoing and resolved issues',
    'উচ্চ গুরুত্ব': 'High priority',
    'মোট চলমান': 'Total ongoing',
    'সমাধানকৃত': 'Resolved',
    // premium
    'সকল প্রিমিয়াম জমার রেকর্ড': 'All premium deposit records',
    'কোনো প্রিমিয়াম জমার রেকর্ড নেই।': 'No premium deposit records.',
    'মোট জমা:': 'Total deposit:',
    'প্রিমিয়াম জমা — সম্পূর্ণ তালিকা': 'Premium Deposit — Full List',
    'সকল প্রিমিয়াম কালেকশনের বিবরণ': 'Details of all premium collections',
    'মোট এন্ট্রি': 'Total entries',
    'মোট জমা': 'Total deposit',
};

function L(bn) {
    if (CUR_LANG !== 'en' || typeof bn !== 'string') return bn;
    return Object.prototype.hasOwnProperty.call(EN, bn) ? EN[bn] : bn;
}

// "N টি" in Bangla mode (exactly as before); the bare number in English mode.
function countTi(n) {
    return CUR_LANG === 'en' ? String(n) : toBnNum(n) + 'টি';
}

// Reads the recipient's language. Any error or missing row gives Bangla (the old behaviour).
async function getUserLang(uid) {
    try {
        const { data, error } = await supabase
            .from('settings')
            .select('language')
            .eq('uid', uid)
            .maybeSingle();
        if (error) throw error;
        return (data && data.language === 'en') ? 'en' : 'bn';
    } catch (e) {
        console.log(`  ⚠️  Could not read language: ${e.message} — using Bangla.`);
        return 'bn';
    }
}

// ── 4. Admin UID (matches common.js) ─────────────────────────────
// B5-23: may be overridden by an ADMIN_UID environment variable; without it the value below is used, as before.
const ADMIN_UID = (process.env.ADMIN_UID || '').trim() || 'd4831f3c-2cd8-4598-9acf-fe509614c3af';

// ── 5. Supabase data fetchers ─────────────────────────────────
// Each fetcher queries the flat Supabase table and reconstructs the
// same shape the email builders / PAGE_MAP already expect.

/**
 * B5: read EVERY row, 1000 at a time. A single query is cut off at the server limit,
 * which made the totals and counts in the e-mails too low once a table grew.
 * makeQuery must return a fresh query each call (with its filters and order).
 */
async function fetchAllRows(makeQuery) {
    const PAGE = 1000;
    let all = [];
    for (let from = 0; ; from += PAGE) {
        const { data, error } = await makeQuery().range(from, from + PAGE - 1);
        if (error) throw error;
        const rows = data || [];
        all = all.concat(rows);
        if (rows.length < PAGE) break;
    }
    return all;
}

/**
 * advance_payments table
 * Columns: uid, code, name, branch, type, description, amount, date, is_archived, timestamp
 */
async function fetchAdvancePayments(uid) {
    const data = await fetchAllRows(() => supabase
        .from('advance_payments')
        .select('code, name, branch, type, description, amount, date, is_archived')
        .eq('uid', uid)
        .order('timestamp', { ascending: false })
    );

    const active = [], archived = [];
    for (const d of (data || [])) {
        const row = {
            code:        d.code        || '—',
            name:        d.name        || '—',
            branch:      d.branch      || '—',
            type:        d.type        || '—',
            description: d.description || '—',
            amount:      d.amount != null ? Number(d.amount) : 0,
            date:        d.date        || '—'
        };
        if (d.is_archived) archived.push(row);
        else               active.push(row);
    }
    const totalActive   = active.reduce((s, r) => s + r.amount, 0);
    const totalArchived = archived.reduce((s, r) => s + r.amount, 0);
    return { active, archived, totalActive, totalArchived,
             grandTotal: totalActive + totalArchived };
}

/**
 * business_analysis_archives table
 * Columns: uid, meta (jsonb with reportDate, inchargeName, createdBy, createdAt), timestamp
 */
async function fetchBusinessStats(uid) {
    const rows = [];
    let total = 0;
    try {
        // SE-C3: ask for the exact count too, because .limit(50) cuts the list
        const { data, error, count } = await supabase
            .from('business_analysis_archives')
            .select('meta', { count: 'exact' })
            .eq('uid', uid)
            .order('timestamp', { ascending: false })
            .limit(50);
        if (error) throw error;
        for (const d of (data || [])) {
            const meta = d.meta || {};
            rows.push({
                date:      meta.reportDate   || '—',
                incharge:  meta.inchargeName || '—',
                createdBy: meta.createdBy    || '—'
            });
        }
        total = (typeof count === 'number' && count >= rows.length) ? count : rows.length;
    } catch (e) {
        // SE-B1: rethrow so the run counts this page as failed and clears the dedup row
        // (like the other fetchers) instead of sending a wrong "no reports" e-mail.
        console.warn('  ⚠️ business_analysis_archives fetch error:', e.message);
        throw e;
    }
    return { rows, total };
}

/**
 * donations table
 * Columns: uid, code, name, branch, type, amount, date, is_archived, timestamp
 */
async function fetchDonations(uid) {
    const data = await fetchAllRows(() => supabase
        .from('donations')
        .select('amount, is_archived, meta, created_at')
        .eq('uid', uid)
        .order('created_at', { ascending: false })
    );

    const active = [], archived = [];
    for (const d of (data || [])) {
        const m = d.meta || {};
        const row = {
            code:   m.code   || '—',
            name:   m.name   || '—',
            branch: m.branch || '—',
            type:   m.type   || '—',
            amount: d.amount != null ? Number(d.amount) : 0,
            date:   m.date   || '—'
        };
        if (d.is_archived) archived.push(row);
        else               active.push(row);
    }
    const totalActive   = active.reduce((s, r) => s + r.amount, 0);
    const totalArchived = archived.reduce((s, r) => s + r.amount, 0);
    return { active, archived, totalActive, totalArchived };
}

/**
 * tasks table
 * Columns: uid, title, date (ISO string), status ('done' | 'pending')
 */
async function fetchAllTasks(uid) {
    const data = await fetchAllRows(() => supabase
        .from('tasks')
        .select('title, date, status')
        .eq('uid', uid)
        .order('date', { ascending: true })
    );

    const pending = [], done = [];
    for (const d of (data || [])) {
        const dateStr = d.date ? String(d.date).split('T')[0] : '(তারিখ নেই)';
        const row = { title: d.title || 'শিরোনামহীন', date: dateStr };
        if (d.status === 'done') done.push(row);
        else                     pending.push(row);
    }
    return { pending, done };
}

/**
 * office_issues table
 * Columns: uid, date, description, priority, status ('pending' | 'resolved'), timestamp
 */
async function fetchIssues(uid) {
    const data = await fetchAllRows(() => supabase
        .from('office_issues')
        .select('date, description, priority, status')
        .eq('uid', uid)
        .order('timestamp', { ascending: false })
    );

    const pending = [], resolved = [];
    for (const d of (data || [])) {
        const row = {
            date:        d.date        || '—',
            description: (d.description || '—').slice(0, 80),
            priority:    d.priority    || 'medium',
            status:      d.status      || 'pending'
        };
        if (d.status === 'resolved') resolved.push(row);
        else                         pending.push(row);
    }
    return { pending, resolved };
}

/**
 * premium_accounts table  (the table premium-submit.html writes; the old `accounts` table is empty)
 * Columns: uid, type, type_display, slip_no, amount, deposit, balance, date (text YYYY-MM-DD), created_at
 * There is no is_archived column: saved reports are in premium_archives and are not listed here.
 */
async function fetchPremiumStatements(uid) {
    const data = await fetchAllRows(() => supabase
        .from('premium_accounts')
        .select('type, type_display, slip_no, amount, deposit, balance, date')
        .eq('uid', uid)
        .order('created_at', { ascending: false })
    );

    const rows = (data || []).map(d => ({
        type:    d.type_display || d.type || '—',
        slipNo:  d.slip_no || '—',
        amount:  d.amount  != null ? Number(d.amount)  : 0,
        deposit: d.deposit != null ? Number(d.deposit) : 0,
        balance: d.balance != null ? Number(d.balance) : 0,
        date:    d.date    || '—'
    }));
    // Sort newest first
    rows.sort((a, b) => (b.date > a.date) - (b.date < a.date)); // dates are YYYY-MM-DD text; equal dates keep the query order
    const totalDeposit = rows.reduce((s, r) => s + r.deposit, 0);
    const totalBalance = rows.reduce((s, r) => s + r.balance, 0);
    return { rows, totalDeposit, totalBalance };
}

// ── 6. Email template helpers ─────────────────────────────────
// UNCHANGED from v5.1 — all templates are backend-independent.

const FONT_IMPORT = `<link href="https://fonts.googleapis.com/css2?family=Noto+Sans+Bengali:wght@400;600;700&display=swap" rel="stylesheet">`;
const FONT_STACK  = `'SolaimanLipi', 'Kalpurush', 'Noto Sans Bengali', 'Arial Unicode MS', sans-serif`;

function toBnNum(n) {
    if (CUR_LANG === 'en') return String(n);   // EN-1: English digits for English recipients
    return String(n).replace(/\d/g, ch => '০১২৩৪৫৬৭৮৯'[+ch]);
}

// B5-12: text from the database must not become HTML in the e-mail body.
function escHtml(v) {
    return String(v === null || v === undefined ? '' : v)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

function formatTaka(val) {
    if (val === '—' || val === null || val === undefined) return '—';
    const num = Number(val);
    if (isNaN(num)) return String(val);
    return '৳\u202f' + num.toLocaleString(CUR_LANG === 'en' ? 'en-IN' : 'bn-BD');
}

function priorityBadge(priority) {
    const map = {
        high:   { bg: '#fee2e2', color: '#dc2626', border: '#fca5a5', label: 'উচ্চ' },
        medium: { bg: '#fef3c7', color: '#d97706', border: '#fcd34d', label: 'সাধারণ' },
        low:    { bg: '#dcfce7', color: '#16a34a', border: '#86efac', label: 'কম' },
    };
    const s = map[priority] || map.medium;
    return `<span style="display:inline-block;padding:2px 9px;border-radius:20px;font-size:16px;font-weight:900;background:${s.bg};color:${s.color};border:1px solid ${s.border}">${L(s.label)}</span>`;
}

function typeBadge(label, accent = '#251577') {
    return `<span style="display:inline-block;padding:2px 9px;border-radius:20px;font-size:16px;font-weight:900;background:#eef0fc;color:${accent};border:1px solid #c7cef5">${label}</span>`;
}

function emailShell({ headerAccent = '#251577', headerAccent2 = '#3730a3', icon, title,
                       subtitle = '', dateLabel, timeSlot, officeName, bodyHTML, statCards = [] }) {

    const statCardsHTML = statCards.length ? `
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:0 0 24px">
        <tr>
            ${statCards.map(c => `
            <td width="${Math.floor(100 / statCards.length)}%" style="padding:0 6px 0 0">
                <div style="background:#f5f5ff;border:1.5px solid #dde0f8;border-radius:10px;padding:14px 12px;text-align:center">
                    <div style="font-size:24px;line-height:1">${c.icon}</div>
                    <div style="font-size:16px;font-weight:900;color:#251577;margin:6px 0 2px;font-family:${FONT_STACK}">${c.value}</div>
                    <div style="font-size:16px;color:#6b7280;font-family:${FONT_STACK}">${L(c.label)}</div>
                </div>
            </td>`).join('')}
        </tr>
    </table>` : '';

    return `<!DOCTYPE html>
<html lang="${CUR_LANG === 'en' ? 'en' : 'bn'}" dir="ltr">
<head>
    <meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
${FONT_IMPORT}
<title>${L(title)}</title>
<style>
  * { box-sizing: border-box; }
  body { margin: 0; padding: 0; background: #eef0f8; }
  @media (max-width: 620px) {
    .email-wrapper { margin: 0 !important; border-radius: 0 !important; }
    .email-pad     { padding: 20px 16px !important; }
    .data-table td, .data-table th { padding: 8px 6px !important; font-size: .78rem !important; }
  }
</style>
</head>
<body style="margin:0;padding:0;background:#eef0f8;font-family:${FONT_STACK}">

<table role="presentation" width="100%" cellpadding="0" cellspacing="0">
<tr><td align="center" style="padding:28px 12px 40px">

<table role="presentation" class="email-wrapper" width="600" cellpadding="0" cellspacing="0"
       style="max-width:600px;width:100%;background:#ffffff;border-radius:16px;overflow:hidden;
              box-shadow:0 8px 32px rgba(37,21,119,.13)">

  <!-- HEADER -->
  <tr>
    <td style="background:linear-gradient(135deg,${headerAccent} 0%,${headerAccent2} 100%);padding:0">
      <div style="height:4px;background:linear-gradient(90deg,#251577,#FFE066,#251577)"></div>
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
        <tr>
          <td style="padding:18px 28px 10px">
            <table role="presentation" cellpadding="0" cellspacing="0">
              <tr>
                <td style="background:rgba(255,255,255,.18);border-radius:10px;padding:6px 14px">
                  <span style="color:#ffffff;font-size:16px;font-weight:900;font-family:${FONT_STACK}">
                    🏢 ${L('অফিস ম্যানেজমেন্ট সিস্টেম')}
                  </span>
                </td>
                <td style="padding-left:10px">
                  ${officeName ? `<span style="color:rgba(255,255,255,.85);font-size:16px;font-family:${FONT_STACK}">📍 ${escHtml(officeName)}</span>` : ''}
                </td>
              </tr>
            </table>
          </td>
        </tr>
      </table>
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
        <tr>
          <td align="center" style="padding:10px 28px 20px">
            <div style="width:64px;height:64px;background:rgba(255,255,255,.2);border-radius:50%;
                        display:inline-flex;align-items:center;justify-content:center;
                        font-size:32px;line-height:64px;margin-bottom:12px">${icon}</div>
            <h1 style="margin:0 0 6px;color:#ffffff;font-size:24px;font-weight:900;font-family:${FONT_STACK}">${L(title)}</h1>
            ${subtitle ? `<p style="margin:0 0 8px;color:rgba(255,255,255,.8);font-size:16px;font-family:${FONT_STACK}">${L(subtitle)}</p>` : ''}
            <div style="display:inline-block;background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.35);
                        border-radius:20px;padding:5px 16px;margin-top:4px">
              <span style="color:#ffffff;font-size:16px;font-family:${FONT_STACK}">${timeSlot} &nbsp;·&nbsp; ${dateLabel}</span>
            </div>
          </td>
        </tr>
      </table>
      <div style="height:28px;background:#ffffff;clip-path:ellipse(55% 100% at 50% 100%)"></div>
    </td>
  </tr>

  <!-- BODY -->
  <tr>
    <td class="email-pad" style="padding:28px 32px 32px">
      ${statCardsHTML}
      ${bodyHTML}
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin-top:28px">
        <tr>
          <td style="background:linear-gradient(135deg,#f5f5ff,#eef0fc);border:1.5px solid #dde0f8;
                     border-radius:12px;padding:16px 20px">
            <p style="margin:0 0 6px;font-size:13px;font-weight:900;color:#251577;font-family:${FONT_STACK}">
              💡 ${L('দ্রুত টিপস')}
            </p>
            <p style="margin:0;font-size:16px;color:#4b5563;line-height:1.6;font-family:${FONT_STACK}">
              ${L('নিয়মিত রেকর্ড আপডেট রাখুন। কোনো মুলতবি কাজ থাকলে দ্রুত সম্পন্ন করুন।')}
            </p>
          </td>
        </tr>
      </table>
    </td>
  </tr>

  <!-- FOOTER -->
  <tr>
    <td style="background:#251577;padding:20px 32px">
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
        <tr>
          <td>
            <p style="margin:0 0 4px;color:rgba(255,255,255,.9);font-size:13px;font-weight:900;font-family:${FONT_STACK}">
              ${L('অফিস ম্যানেজমেন্ট সিস্টেম')}
            </p>
            <p style="margin:0;color:rgba(255,255,255,.5);font-size:16px;font-family:${FONT_STACK}">
              ${L('এই ইমেইল স্বয়ংক্রিয়ভাবে পাঠানো হয়েছে। ইমেইল বন্ধ করতে অ্যাকাউন্ট সেটিংসে যান।')}
            </p>
          </td>
          <td align="right">
            <span style="font-size:1.5rem">📊</span>
          </td>
        </tr>
      </table>
    </td>
  </tr>

</table>
</td></tr>
</table>
</body>
</html>`;
}

function tableHTML(headers, rows, emptyMsg, { amountCols = [], badgeCols = {}, rowLimit = 50, moreCount = 0 } = {}) {
    if (rows.length === 0) {
        return `
        <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
          <tr>
            <td align="center" style="background:#f0fdf4;border:1.5px solid #bbf7d0;border-radius:12px;padding:20px">
              <div style="font-size:24px;margin-bottom:8px">✅</div>
              <p style="margin:0;color:#15803d;font-size:16px;font-weight:900;font-family:${FONT_STACK}">${L(emptyMsg)}</p>
            </td>
          </tr>
        </table>`;
    }

    const displayRows = rows.slice(0, rowLimit);
    const extraRows   = rows.length - displayRows.length + moreCount;   // SE-C3: moreCount = rows not fetched
    const thStyle = `padding:10px 12px;text-align:left;font-size:16px;color:#ffffff;
                     font-weight:900;background:#251577;font-family:${FONT_STACK};white-space:nowrap`;
    const ths = headers.map(h => `<th style="${thStyle}">${L(h)}</th>`).join('');

    const trs = displayRows.map((row, i) => {
        const vals = Object.values(row);
        const keys = Object.keys(row);
        const bg   = i % 2 === 0 ? '#f8f8ff' : '#ffffff';
        const tds  = vals.map((v, ci) => {
            const key = keys[ci];
            let cell  = escHtml(v ?? '—');
            if (amountCols.includes(key) || amountCols.includes(ci)) cell = escHtml(formatTaka(v ?? '—'));
            if (badgeCols[key] === 'priority') cell = priorityBadge(String(v));   // label comes from a fixed map
            else if (badgeCols[key] === 'type') cell = typeBadge(escHtml(String(v)));
            return `<td style="padding:9px 12px;border-bottom:1px solid #ebebfc;color:#1f2937;
                               font-size:16px;font-family:${FONT_STACK};vertical-align:middle">${cell}</td>`;
        }).join('');
        return `<tr style="background:${bg}">${tds}</tr>`;
    }).join('');

    const extraNote = extraRows > 0
        ? `<tr><td colspan="${headers.length}" style="padding:8px 12px;font-size:16px;
               color:#6b7280;text-align:center;font-family:${FONT_STACK}">
               ${CUR_LANG === 'en' ? `${extraRows} more records — view them in the app.` : `আরও ${toBnNum(extraRows)}টি রেকর্ড আছে — অ্যাপে দেখুন।`}
           </td></tr>`
        : '';

    return `
    <div style="overflow-x:auto;border-radius:10px;border:1.5px solid #dde0f8;overflow:hidden">
      <table class="data-table" role="presentation" width="100%" cellpadding="0" cellspacing="0"
             style="border-collapse:collapse;min-width:400px">
        <thead><tr>${ths}</tr></thead>
        <tbody>${trs}${extraNote}</tbody>
      </table>
    </div>`;
}

function sectionTitle(icon, label, count) {
    return `
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:0 0 14px">
      <tr>
        <td style="border-left:4px solid #251577;padding-left:12px">
          <span style="font-size:16px;font-weight:900;color:#251577;font-family:${FONT_STACK}">
            ${icon} ${L(label)}
          </span>
          <span style="margin-left:8px;background:#251577;color:#fff;font-size:16px;
                       padding:2px 8px;border-radius:20px;font-weight:900;font-family:${FONT_STACK}">
            ${countTi(count)}
          </span>
        </td>
      </tr>
    </table>`;
}

// ── 7. Per-page email builders ────────────────────────────────
// UNCHANGED from v5.1.

function buildAdvancePaymentEmail({ dateLabel, timeSlot, data, officeName }) {
    const { active, archived, totalActive, totalArchived, grandTotal } = data;
    const body = `
        ${sectionTitle('✅', 'সক্রিয় পরিশোধ রেকর্ড', active.length)}
        ${tableHTML(['কোড','নাম','শাখা','ধরণ','বিবরণ','টাকা','তারিখ'], active,
            'কোনো সক্রিয় রেকর্ড নেই।', { amountCols: ['amount'], badgeCols: { type: 'type' } })}
        ${active.length > 0 ? `<p style="text-align:right;font-weight:900;color:#0f766e;font-family:${FONT_STACK};margin:8px 0 24px">${L('সক্রিয় মোট:')} ${formatTaka(totalActive)}</p>` : ''}
        ${sectionTitle('📦', 'আর্কাইভ রেকর্ড', archived.length)}
        ${tableHTML(['কোড','নাম','শাখা','ধরণ','বিবরণ','টাকা','তারিখ'], archived,
            'কোনো আর্কাইভ রেকর্ড নেই।', { amountCols: ['amount'], badgeCols: { type: 'type' } })}
        ${archived.length > 0 ? `<p style="text-align:right;font-weight:900;color:#6b7280;font-family:${FONT_STACK};margin:8px 0 0">${L('আর্কাইভ মোট:')} ${formatTaka(totalArchived)}</p>` : ''}`;
    return emailShell({
        headerAccent: '#0f766e', headerAccent2: '#0d9488',
        icon: '💵', title: 'অগ্রিম পরিশোধ — সম্পূর্ণ তালিকা',
        subtitle: 'সক্রিয় ও আর্কাইভ সহ সকল রেকর্ড',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '✅', label: 'সক্রিয় রেকর্ড',   value: toBnNum(active.length) },
            { icon: '📦', label: 'আর্কাইভ রেকর্ড',  value: toBnNum(archived.length) },
            { icon: '💰', label: 'সক্রিয় মোট টাকা', value: formatTaka(totalActive) },
            { icon: '🏦', label: 'সর্বমোট টাকা',     value: formatTaka(grandTotal) },
        ]
    });
}

function buildBusinessStatsEmail({ dateLabel, timeSlot, data, officeName }) {
    const { rows } = data;
    const total = Math.max(rows.length, Number(data.total) || 0);   // SE-C3: real count, not the cut-off count
    const body = `
        ${sectionTitle('📊', 'সকল ব্যবসা পরিসংখ্যান রিপোর্ট', total)}
        ${tableHTML(['তারিখ','ইনচার্জ','তৈরিকারী'], rows,
            'কোনো সংরক্ষিত রিপোর্ট পাওয়া যায়নি।', { moreCount: total - rows.length })}`;
    return emailShell({
        headerAccent: '#251577', headerAccent2: '#1d4ed8',
        icon: '📊', title: 'ব্যবসা পরিসংখ্যান — সম্পূর্ণ তালিকা',
        subtitle: 'সকল সংরক্ষিত রিপোর্টের বিবরণ',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '📋', label: 'মোট রিপোর্ট', value: toBnNum(total) },
        ]
    });
}

function buildDonationEmail({ dateLabel, timeSlot, data, officeName }) {
    const { active, archived, totalActive, totalArchived } = data;
    const body = `
        ${sectionTitle('✅', 'সক্রিয় অর্থ সংগ্রহ রেকর্ড', active.length)}
        ${tableHTML(['কোড','নাম','শাখা','ধরণ','টাকা','তারিখ'], active,
            'কোনো সক্রিয় অর্থ সংগ্রহ রেকর্ড নেই।', { amountCols: ['amount'], badgeCols: { type: 'type' } })}
        ${active.length > 0 ? `<p style="text-align:right;font-weight:900;color:#7c3aed;font-family:${FONT_STACK};margin:8px 0 24px">${L('সক্রিয় মোট:')} ${formatTaka(totalActive)}</p>` : ''}
        ${sectionTitle('📦', 'আর্কাইভ রেকর্ড', archived.length)}
        ${tableHTML(['কোড','নাম','শাখা','ধরণ','টাকা','তারিখ'], archived,
            'কোনো আর্কাইভ রেকর্ড নেই।', { amountCols: ['amount'], badgeCols: { type: 'type' } })}
        ${archived.length > 0 ? `<p style="text-align:right;font-weight:900;color:#6b7280;font-family:${FONT_STACK};margin:8px 0 0">${L('আর্কাইভ মোট:')} ${formatTaka(totalArchived)}</p>` : ''}`;
    return emailShell({
        headerAccent: '#7c3aed', headerAccent2: '#251577',
        icon: '🤝', title: 'অর্থ সংগ্রহ — সম্পূর্ণ তালিকা',
        subtitle: 'সক্রিয় ও আর্কাইভ সহ সকল রেকর্ড',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '✅', label: 'সক্রিয় রেকর্ড',  value: toBnNum(active.length) },
            { icon: '📦', label: 'আর্কাইভ রেকর্ড', value: toBnNum(archived.length) },
            { icon: '💰', label: 'সক্রিয় মোট',      value: formatTaka(totalActive) },
        ]
    });
}

function buildHelpEmail({ dateLabel, timeSlot, data, officeName }) {
    const { pending, done } = data;
    const today = getTodayStr(); // Dhaka date, same as the rest of this file
    const overdue = pending.filter(r => r.date !== '(তারিখ নেই)' && r.date < today).length;
    // EN-1: the stored defaults are Bangla; show them translated (same column order as before)
    const _shown = r => CUR_LANG === 'en'
        ? { title: r.title === 'শিরোনামহীন' ? L(r.title) : r.title, date: r.date === '(তারিখ নেই)' ? L(r.date) : r.date }
        : r;
    const body = `
        ${sectionTitle('⏳', 'মুলতবি টাস্কসমূহ', pending.length)}
        ${pending.length > 0 ? `<p style="font-size:13px;color:#dc2626;font-weight:600;margin:0 0 12px;font-family:${FONT_STACK}">
            ${L('⚠️ এই টাস্কগুলো এখনও সম্পন্ন হয়নি। দ্রুত সম্পন্ন করুন।')}</p>` : ''}
        ${tableHTML(['টাস্কের শিরোনাম','নির্ধারিত তারিখ'], pending.map(_shown),
            'অভিনন্দন! সকল টাস্ক সম্পন্ন হয়েছে।')}
        ${sectionTitle('✅', 'সম্পন্ন টাস্কসমূহ', done.length)}
        ${tableHTML(['টাস্কের শিরোনাম','তারিখ'], done.map(_shown),
            'এখনো কোনো টাস্ক সম্পন্ন হয়নি।')}`;
    return emailShell({
        headerAccent: '#b45309', headerAccent2: '#f59e0b',
        icon: '📋', title: 'সহায়তা — সম্পূর্ণ টাস্ক তালিকা',
        subtitle: 'মুলতবি ও সম্পন্ন সকল টাস্কের বিবরণ',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '⏳', label: 'মুলতবি টাস্ক',   value: toBnNum(pending.length) },
            { icon: '🔴', label: 'মেয়াদোত্তীর্ণ', value: toBnNum(overdue) },
            { icon: '✅', label: 'সম্পন্ন টাস্ক',  value: toBnNum(done.length) },
        ]
    });
}

function buildIssueEmail({ dateLabel, timeSlot, data, officeName }) {
    const { pending, resolved } = data;
    const highCount = pending.filter(r => r.priority === 'high').length;
    const body = `
        ${sectionTitle('⚠️', 'চলমান সমস্যাসমূহ', pending.length)}
        ${highCount > 0 ? `<p style="font-size:13px;color:#dc2626;font-weight:600;margin:0 0 12px;font-family:${FONT_STACK}">
            ${CUR_LANG === 'en' ? `🔴 ${highCount} high-priority issue${highCount === 1 ? '' : 's'} — ${L('তাৎক্ষণিক পদক্ষেপ নিন।')}` : `🔴 ${toBnNum(highCount)}টি উচ্চ-গুরুত্বের সমস্যা রয়েছে — তাৎক্ষণিক পদক্ষেপ নিন।`}</p>` : ''}
        ${tableHTML(['তারিখ','সমস্যার বিবরণ','গুরুত্ব'], pending,
            'কোনো চলমান সমস্যা নেই। সবকিছু ঠিকঠাক আছে!', { badgeCols: { priority: 'priority' } })}
        ${sectionTitle('✅', 'সমাধানকৃত সমস্যাসমূহ', resolved.length)}
        ${tableHTML(['তারিখ','সমস্যার বিবরণ','গুরুত্ব'], resolved,
            'কোনো সমাধানকৃত সমস্যা নেই।', { badgeCols: { priority: 'priority' } })}`;
    return emailShell({
        headerAccent: '#dc2626', headerAccent2: '#9f1239',
        icon: '⚠️', title: 'অফিস সমস্যা ও সমাধান — সম্পূর্ণ তালিকা',
        subtitle: 'চলমান ও সমাধানকৃত সকল সমস্যার স্ট্যাটাস',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '🔴', label: 'উচ্চ গুরুত্ব', value: toBnNum(highCount) },
            { icon: '📌', label: 'মোট চলমান',     value: toBnNum(pending.length) },
            { icon: '✅', label: 'সমাধানকৃত',     value: toBnNum(resolved.length) },
        ]
    });
}

function buildPremiumEmail({ dateLabel, timeSlot, data, officeName }) {
    const { rows, totalDeposit, totalBalance } = data;
    const formattedRows = rows.map(r => ({
        type:    r.type,
        slipNo:  r.slipNo,
        amount:  formatTaka(r.amount),
        deposit: formatTaka(r.deposit),
        balance: formatTaka(r.balance),
        date:    r.date,
    }));
    const body = `
        ${sectionTitle('🏦', 'সকল প্রিমিয়াম জমার রেকর্ড', rows.length)}
        ${tableHTML(['ধরণ','স্লিপ নং','টাকা','জমা','বকেয়া','তারিখ'], formattedRows,
            'কোনো প্রিমিয়াম জমার রেকর্ড নেই।', { badgeCols: { type: 'type' } })}
        ${rows.length > 0 ? `
        <p style="text-align:right;font-weight:900;color:#0369a1;font-family:${FONT_STACK};margin:8px 0 0">
          ${L('মোট জমা:')} ${formatTaka(totalDeposit)}
        </p>` : ''}`;
    return emailShell({
        headerAccent: '#0369a1', headerAccent2: '#251577',
        icon: '🏦', title: 'প্রিমিয়াম জমা — সম্পূর্ণ তালিকা',
        subtitle: 'সকল প্রিমিয়াম কালেকশনের বিবরণ',
        dateLabel, timeSlot, officeName, bodyHTML: body,
        statCards: [
            { icon: '📑', label: 'মোট এন্ট্রি', value: toBnNum(rows.length) },
            { icon: '✅', label: 'মোট জমা',      value: formatTaka(totalDeposit) },
        ]
    });
}

// ── 8. Page definitions ───────────────────────────────────────
// UNCHANGED from v5.1.

const PAGE_MAP = {
    help: {
        name: 'সহায়তা (টাস্ক তালিকা)', icon: '📋', timeSlot: '⏰ সকাল ১০টা',
        fetch:      (uid) => fetchAllTasks(uid),
        isEmpty:    (data) => data.pending.length === 0 && data.done.length === 0,
        totalRows:  (data) => data.pending.length + data.done.length,
        buildEmail: (p)   => buildHelpEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `📋 Help — Pending: ${data.pending.length} · Completed: ${data.done.length} · ${dateLabel}`
            : `📋 সহায়তা — মুলতবি: ${data.pending.length}টি · সম্পন্ন: ${data.done.length}টি · ${dateLabel}`,
    },
    office_issue: {
        name: 'অফিস সমস্যা ও সমাধান', icon: '⚠️', timeSlot: '⏰ দুপুর ১২টা',
        fetch:      (uid) => fetchIssues(uid),
        isEmpty:    (data) => data.pending.length === 0 && data.resolved.length === 0,
        totalRows:  (data) => data.pending.length + data.resolved.length,
        buildEmail: (p)   => buildIssueEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `⚠️ Office Issues and Solutions — Ongoing: ${data.pending.length} · Resolved: ${data.resolved.length} · ${dateLabel}`
            : `⚠️ অফিস সমস্যা ও সমাধান — চলমান: ${data.pending.length}টি · সমাধান: ${data.resolved.length}টি · ${dateLabel}`,
    },
    business_stats: {
        name: 'ব্যবসা পরিসংখ্যান', icon: '📊', timeSlot: '⏰ বিকাল ২টা',
        fetch:      (uid) => fetchBusinessStats(uid),
        // FIX: Never treat 0 rows as "empty" for business_stats.
        // The business_analysis_archives table may genuinely be empty while the
        // system is new — we still want to (a) write a run-log row so the
        // notification-log page shows > 0 email entries, and (b) send the email
        // so the subscriber knows no reports have been archived yet.
        isEmpty:    (_data) => false,
        totalRows:  (data) => data.rows.length,
        buildEmail: (p)   => buildBusinessStatsEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `📊 Business Statistics — ${Math.max(data.rows.length, Number(data.total) || 0)} reports · ${dateLabel}`
            : `📊 ব্যবসা পরিসংখ্যান — ${Math.max(data.rows.length, Number(data.total) || 0)}টি রিপোর্ট · ${dateLabel}`,
    },
    premium_submit: {
        name: 'প্রিমিয়াম জমা', icon: '🏦', timeSlot: '⏰ বিকাল ৪টা',
        fetch:      (uid) => fetchPremiumStatements(uid),
        isEmpty:    (data) => data.rows.length === 0,
        totalRows:  (data) => data.rows.length,
        buildEmail: (p)   => buildPremiumEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `🏦 Premium Deposit — ${data.rows.length} entries · ${dateLabel}`
            : `🏦 প্রিমিয়াম জমা — ${data.rows.length}টি এন্ট্রি · ${dateLabel}`,
    },
    advance_payment: {
        name: 'অগ্রিম পরিশোধ', icon: '💵', timeSlot: '⏰ সন্ধ্যা ৬টা',
        fetch:      (uid) => fetchAdvancePayments(uid),
        isEmpty:    (data) => data.active.length === 0 && data.archived.length === 0,
        totalRows:  (data) => data.active.length + data.archived.length,
        buildEmail: (p)   => buildAdvancePaymentEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `💵 Advance Payment — Active: ${data.active.length} · Archived: ${data.archived.length} · ${dateLabel}`
            : `💵 অগ্রিম পরিশোধ — সক্রিয়: ${data.active.length}টি · আর্কাইভ: ${data.archived.length}টি · ${dateLabel}`,
    },
    donation: {
        name: 'অর্থ সংগ্রহ', icon: '🤝', timeSlot: '⏰ রাত ৮টা',
        fetch:      (uid) => fetchDonations(uid),
        isEmpty:    (data) => data.active.length === 0 && data.archived.length === 0,
        totalRows:  (data) => data.active.length + data.archived.length,
        buildEmail: (p)   => buildDonationEmail(p),
        subject:    (dateLabel, data) => CUR_LANG === 'en'
            ? `🤝 Money Collection — Active: ${data.active.length} · Archived: ${data.archived.length} · ${dateLabel}`
            : `🤝 অর্থ সংগ্রহ — সক্রিয়: ${data.active.length}টি · আর্কাইভ: ${data.archived.length}টি · ${dateLabel}`,
    },
};

// ── 9. Supabase log writers ───────────────────────────────────
//
//   Per-user:  email_logs table   (uid, tag, label, …)
//   Global:    email_run_logs table (uid, tag, label, …)
//
// Schema mirrors push logs so notification-log.html can read
// both tables with identical field names (FIX 6 preserved).
// ─────────────────────────────────────────────────────────────

async function writeEmailLog(uid, page, targetPageKey, status, recordCount, detail) {
    try {
        const now = new Date().toISOString();
        const slotHourMap = {
            help:            10,
            office_issue:    12,
            business_stats:  14,
            premium_submit:  16,
            advance_payment: 18,
            donation:        20,
        };
        const slotHour = slotHourMap[targetPageKey] ?? null;

        const logEntry = {
            uid,
            tag:          targetPageKey,
            label:        page.name,
            icon:         '📧',
            status,
            sent_at:      now,
            detail:       detail || `${page.name} ইমেইল — ${slotHour}:০০ ঢাকা`,
            sent:         status === 'sent'    ? 1 : 0,
            failed:       status === 'failed'  ? 1 : 0,
            skipped:      status === 'skipped' ? 1 : 0,
            slot_hour:    slotHour,
            record_count: recordCount ?? null,
            // FIX 6: forward-compatibility with push log schema
            devices:      [],
            status_key:   null,
        };

        // 1. Per-user email log
        const { error: logErr1 } = await supabase.from('email_logs').insert(logEntry);
        if (logErr1) console.warn(`  ⚠️  email_logs insert failed (non-fatal): ${logErr1.message}`);

        // 2. Global run log — MUST use ADMIN_UID so fetchEmailRunLogs()
        // (which queries .eq('uid', ADMIN_UID)) can find these rows.
        // Previously passed the user's uid here, causing the notification
        // log page to always return 0 email run log rows. Mirrors the
        // identical fix already present in send-push.js writePushLog().
        const { error: logErr2 } = await supabase.from('email_run_logs').insert({ ...logEntry, uid: ADMIN_UID });
        if (logErr2) console.warn(`  ⚠️  email_run_logs insert failed (non-fatal): ${logErr2.message}`);

    } catch (err) {
        console.warn(`  ⚠️  writeEmailLog failed (non-fatal): ${err.message}`);
    }
}

// ── 10. Send email helper ─────────────────────────────────────

// SE-B2: mask the address in console output (public Actions logs), e.g. a***@gmail.com
function maskEmail(email) {
    const s = String(email || '');
    const at = s.indexOf('@');
    if (at < 1) return '***';
    return s.slice(0, 1) + '***' + s.slice(at);
}

// SE-B2: mask any address inside a text (mail-server error messages can repeat the recipient)
function maskEmailsInText(text) {
    return String(text == null ? '' : text).replace(/[^\s<>"'(),;:]+@[^\s<>"'(),;:]+/g, m => maskEmail(m));
}

async function sendEmail({ toEmail, toName, subject, htmlBody }) {
    await transporter.sendMail({
        from:    `"${L('অফিস ম্যানেজমেন্ট সিস্টেম')}" <${process.env.GMAIL_USER}>`,
        to:      { name: String(toName || ''), address: toEmail },
        subject: subject,
        html:    htmlBody
    });
}

// ── FIX 5: Per-user per-page-key per-date deduplication ───────
// Uses Supabase upsert on email_sent_today table.
// Table must have a UNIQUE constraint on (uid, page_key, sent_date).
// Schema: uid text, page_key text, sent_date date, sent_at timestamptz
//
// Replaces:
//   artifacts/.../users/{uid}/emailSentToday/{today}_{pageKey}

async function checkAndMarkSentToday(uid, pageKey, today) {
    // Try to insert — if the unique row already exists, upsert will no-op
    // and onConflict:'ignore' causes it to return data=[] rather than an error.
    const { data, error } = await supabase
        .from('email_sent_today')
        .upsert(
            { uid, page_key: pageKey, sent_date: today, sent_at: new Date().toISOString() },
            { onConflict: 'uid,page_key,sent_date', ignoreDuplicates: true }
        )
        .select('uid');

    if (error) {
        console.warn(`  ⚠️  checkAndMarkSentToday error: ${error.message} — allowing send`);
        return true; // fail open so a log error doesn't block all emails
    }
    // If ignoreDuplicates suppressed the insert, data will be empty → already sent
    return Array.isArray(data) && data.length > 0;
}

// ── 11. Main ──────────────────────────────────────────────────

async function run() {
    const targetPageKey = getTargetPage();

    if (!targetPageKey) {
        console.log('ℹ️  No target page determined. Exiting (silent hours or unknown hour).');
        process.exit(0);
    }

    const page = PAGE_MAP[targetPageKey];
    if (!page) {
        console.error(`❌ Unknown page key: "${targetPageKey}". Valid keys: ${Object.keys(PAGE_MAP).join(', ')}`);
        process.exit(1);
    }

    const dateLabel = getBengaliDateLabel();
    const today     = getTodayStr();

    console.log(`🚀 Email worker v6 (Supabase) — page: ${targetPageKey} (${page.name})`);
    console.log(`📅 Today (Dhaka): ${today} | UTC: ${new Date().toISOString()}\n`);

    let totalSent = 0, totalFailed = 0, totalSkipped = 0;

    try {
        // List all users from admin_profile table (replaces Firestore users collection listing)
        const { data: users, error: usersError } = await supabase
            .from('admin_profile')
            .select('uid');

        if (usersError) throw usersError;

        if (!users || users.length === 0) {
            console.log('ℹ️  No users found.');
            process.exit(0);
        }
        console.log(`👥 Found ${users.length} user(s).\n`);

        for (const userRow of users) {
            const uid = userRow.uid;
            console.log(`── User: ${uid}`);

            // Load email subscription
            // Replaces: users/{uid}/data/emailSubscription doc
            let sub = null;
            try {
                const { data: subData, error: subError } = await supabase
                    .from('email_subscriptions')
                    .select('*')
                    .eq('uid', uid)
                    .maybeSingle();
                if (subError) throw subError;
                sub = subData;
            } catch (e) {
                console.log(`  ⚠️  Could not read subscription: ${e.message} — skip.`);
                totalSkipped++;
                continue;
            }

            if (!sub) {
                console.log(`  ⏭️  No email subscription — skip.`);
                totalSkipped++;
                // FIX: Write a run-log row even for subscription-missing skips so
                // the notification-log page email count is never 0 after a run.
                await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — ইমেইল সাবস্ক্রিপশন নেই`);
                continue;
            }
            if (!sub.active) {
                console.log(`  ⏭️  Subscription inactive — skip.`);
                totalSkipped++;
                await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — সাবস্ক্রিপশন নিষ্ক্রিয়`);
                continue;
            }
            if (!sub.email) {
                console.log(`  ⚠️  No email address — skip.`);
                totalSkipped++;
                await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — ইমেইল ঠিকানা নেই`);
                continue;
            }

            // Check per-page opt-out
            const pagePrefs   = (sub.prefs && sub.prefs.pages) || {};
            const pageEnabled = pagePrefs[targetPageKey] !== false;
            if (!pageEnabled) {
                console.log(`  ⏭️  [${page.name}] opted out — skip.`);
                totalSkipped++;
                await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — এই পেজ থেকে অপ্ট-আউট করা হয়েছে`);
                continue;
            }

            // Load office name from admin_profile
            // Replaces: users/{uid}/data/profile doc → officeName field
            let officeName = null;
            try {
                const { data: profile } = await supabase
                    .from('admin_profile')
                    .select('office_name')
                    .eq('uid', uid)
                    .maybeSingle();
                if (profile) officeName = profile.office_name || null;
            } catch (_) {}

            const toName = officeName || sub.email;

            // EN-1: the e-mail follows this recipient's saved language (Bangla if unknown)
            CUR_LANG = await getUserLang(uid);
            const userDateLabel = getBengaliDateLabel();

            let marked = false, sent = false;   // B5-7: track the dedup mark and the real send
            try {
                const data = await page.fetch(uid);

                if (page.isEmpty(data)) {
                    console.log(`  ⏭️  [${page.name}] no records — skip (no empty email sent).`);
                    totalSkipped++;
                    await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — রেকর্ড নেই, ইমেইল পাঠানো হয়নি`);
                    continue;
                }

                // FIX 5: Deduplication
                const canSend = await checkAndMarkSentToday(uid, targetPageKey, today);
                if (!canSend) {
                    console.log(`  ⏭️  [${page.name}] already sent today for ${uid} — skip (dedup).`);
                    totalSkipped++;
                    await writeEmailLog(uid, page, targetPageKey, 'skipped', 0, `${page.name} — আজ ইতিমধ্যে পাঠানো হয়েছে (dedup)`);
                    continue;
                }

                marked = true;
                const htmlBody = page.buildEmail({ dateLabel: userDateLabel, timeSlot: L(page.timeSlot), data, officeName });
                const subject  = page.subject(userDateLabel, data);
                await sendEmail({ toEmail: sub.email, toName, subject, htmlBody });
                sent = true;
                console.log(`  📧 [${page.name}] → ${maskEmail(sub.email)} — OK (${page.totalRows(data)} records)`);
                totalSent++;
                await writeEmailLog(uid, page, targetPageKey, 'sent', page.totalRows(data), `${page.name} → ${sub.email} (${page.totalRows(data)} রেকর্ড)`);

            } catch (err) {
                console.error(`  ❌ [${page.name}] FAILED for ${uid}: ${maskEmailsInText(err.message)}`);
                totalFailed++;
                // B5-7: the dedup row was written before the send. If the email was
                // not sent, remove it so a rerun can retry instead of skipping as "dedup".
                if (marked && !sent) {
                    try {
                        const { error: delErr } = await supabase
                            .from('email_sent_today')
                            .delete()
                            .eq('uid', uid)
                            .eq('page_key', targetPageKey)
                            .eq('sent_date', today);
                        if (delErr) console.warn(`  ⚠️  Could not clear dedup row: ${delErr.message}`);
                    } catch (e) {
                        console.warn(`  ⚠️  Could not clear dedup row: ${e.message}`);
                    }
                }
                await writeEmailLog(uid, page, targetPageKey, 'failed', null, `${page.name} — ব্যর্থ: ${err.message}`);
            }

            // Small delay between users
            await new Promise(r => setTimeout(r, 300));
        }

    } catch (err) {
        console.error('❌ Fatal error:', err);
        process.exit(1);
    }

    console.log('─────────────────────────────────');
    console.log(`✅ Done. Sent: ${totalSent} | Failed: ${totalFailed} | Skipped: ${totalSkipped}`);
    // B5-7: a run with failed emails must not end green.
    process.exit(totalFailed > 0 ? 1 : 0);
}

run();
