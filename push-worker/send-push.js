/**
 * ============================================================
 * push-worker/send-push.js  —  v6.0  (Supabase migration)
 * Standalone Push Notification Worker for GitHub Actions
 * Project : অফিস ম্যানেজমেন্ট সিস্টেম
 *
 * MIGRATION SUMMARY (Firebase Admin → Supabase):
 *
 *   • firebase-admin             → @supabase/supabase-js (service-role key)
 *   • initializeFirebase()       → initializeSupabase()
 *   • admin.firestore()          → supabase.from(...)
 *   • the old database path structure:
 *       artifacts/default-app-id/users/{uid}/{collection}
 *     replaced by flat Supabase tables with a `uid` column:
 *       push_subscriptions, push_state, push_logs, push_run_logs,
 *       tasks, notifications
 *   • Collection-based data modules (advance_payments, etc.) remain
 *     as Supabase tables with a `uid` column.
 *   • Single-doc modules (manpower, policy-files) stored in JSONB
 *     columns in a `user_data` table keyed by (uid, key).
 *   • admin.firestore.FieldValue.serverTimestamp() → omitted (DB default)
 *   • .count().get() aggregation → supabase .select('*', {count:'exact', head:true})
 *   • onSnapshot / .get()        → await supabase.from(...).select(...)
 *   • batch delete               → .delete().eq('uid', uid)
 *   • doc .set() / .update()     → .upsert() / .update()
 *
 * ENVIRONMENT VARIABLES (GitHub Secrets):
 *   SUPABASE_URL               (required — replaces FIREBASE_PROJECT_ID + CLIENT_EMAIL + PRIVATE_KEY)
 *   SUPABASE_SERVICE_ROLE_KEY  (required — service-role key bypasses RLS)
 *   VAPID_PUBLIC_KEY           (required — unchanged)
 *   VAPID_PRIVATE_KEY          (required — unchanged)
 *   VAPID_SUBJECT              (optional — unchanged)
 *   FORCE_SEND                 (optional, workflow_dispatch only)
 *   DRY_RUN                    (optional, workflow_dispatch only)
 *   RESET_SEEN_TODAY           (optional — auto-set for manual/force runs)
 *
 * SUPABASE TABLES REQUIRED:
 *   push_subscriptions  (uid, endpoint, keys jsonb, device_name, created_at)
 *   push_state          (uid, date, keys text[], snoozed jsonb)  — upsert by uid
 *   push_logs           (uid, tag, label, icon, status, sent_at, detail, sent,
 *                        failed, skipped, slot_hour, status_key, run_id,
 *                        record_count, devices jsonb)
 *   push_run_logs       (same columns as push_logs)
 *   tasks               (uid, title, status, date timestamptz, last_reminder_date)
 *   notifications       (uid, tag, pushed bool, timestamp timestamptz)
 *   user_data           (uid, key text, data jsonb)  — for single-doc modules
 *   + one table per collection module (advance_payments, logs, hbl_recovery_records,
 *     vatPayments, office_issues, notesheetReports, transport-bill-archive,
 *     business_analysis_archives, stationary_reports, archives_medical_bills_reports,
 *     ta_bills, license_archive, accounts, accountsArchive_1st_year,
 *     personal_dues, personal_expenses, donations, proposals, fprEntries)
 *     — each with a `uid` column.
 *
 * ALL CACHING, RETRY, DEDUP, AND SLOT LOGIC ARE PRESERVED UNCHANGED.
 * ============================================================
 */

'use strict';

const { createClient } = require('@supabase/supabase-js');
const webpush          = require('web-push');
const fs               = require('fs');
const crypto           = require('crypto');   // Option D: signs the closed-tab action token
const path             = require('path');
// Node.js < 22 has no native WebSocket — the Supabase Realtime client needs
// the 'ws' package passed explicitly as the transport option.
const ws               = require('ws');

// ══════════════════════════════════════════════════════════════
// CONFIGURATION
// ══════════════════════════════════════════════════════════════

const CONFIG = {
    // ── Supabase (replaces FIREBASE_PROJECT_ID / CLIENT_EMAIL / PRIVATE_KEY) ──
    SUPABASE_URL:              process.env.SUPABASE_URL              || '',
    SUPABASE_SERVICE_ROLE_KEY: process.env.SUPABASE_SERVICE_ROLE_KEY || '',
    SUPABASE_ANON_KEY:         process.env.SUPABASE_ANON_KEY         || '',
    // Option D: shared secret for the closed-tab reminder actions. Must be the SAME value as the
    // Supabase Edge Function secret ACTION_TOKEN_SECRET. If empty, no token is added and the
    // notification behaves exactly as before.
    ACTION_TOKEN_SECRET:       process.env.ACTION_TOKEN_SECRET       || '',

    VAPID_PUBLIC_KEY:  process.env.VAPID_PUBLIC_KEY  || '',
    VAPID_PRIVATE_KEY: process.env.VAPID_PRIVATE_KEY || '',
    VAPID_SUBJECT:     process.env.VAPID_SUBJECT     || 'https://jbcpettycash.web.app',

    RUN_ID:            process.env.RUN_ID              || Math.random().toString(36).slice(2, 8),
    RUN_NUMBER:        process.env.WORKFLOW_RUN_NUMBER || 'unknown',
    GITHUB_ACTOR:      process.env.GITHUB_ACTOR        || 'system',
    IS_MANUAL_TRIGGER: process.env.IS_MANUAL_TRIGGER   === 'true',

    FORCE_SEND:        process.env.FORCE_SEND        === 'true',
    DRY_RUN:           process.env.DRY_RUN           === 'true',
    RESET_SEEN_TODAY:  process.env.RESET_SEEN_TODAY  === 'true',

    TIMEZONE: 'Asia/Dhaka',

    ACTIVE_HOUR_START:   6,
    ACTIVE_HOUR_END:    23,   // N-5 (13 Nov 2026): matches sw.js, which hides pushes 23:00-06:00 Dhaka

    MAX_RETRY_ATTEMPTS: 3,
    RETRY_DELAY_MS:     1000,
    BATCH_SIZE:         10,

    // ── Standalone 30-min task-reminder tick (2026-07-15) ──────────
    // Set true ONLY by the 15-minute cron in task-reminder-push.yml. Every
    // other trigger (the 9 existing 2-hour crons, manual dispatch) leaves
    // this false, so their behavior is completely unchanged — see the
    // early-return branch in runPushWorker() below.
    TASK_REMINDER_ONLY_MODE: process.env.TASK_REMINDER_ONLY_MODE === 'true',

    // ── Task-reminder business hours (2026-07-16) ───────────────────
    // Deliberately separate from ACTIVE_HOUR_START/END above. That pair
    // still governs the 2-hour module bunch (task-manager, fund-archive,
    // vat-tax, etc.) and stays 6-23, unchanged. This pair governs ONLY the
    // standalone 30-min task-reminder tick.
    //
    // START (9) still mirrors BUSINESS.REMINDER_HOUR_START in
    // common.js (the client's in-app checkAndRemind() gate in
    // the same file), so the phone push and the browser tab reminder both
    // start at the same hour.
    //
    // END (2026-07-22 — was 18, matching common.js exactly): widened
    // to 19 as a 1-hour grace buffer, intentionally diverging from
    // common.js's REMINDER_HOUR_END, which stays 18. Reason: GitHub
    // Actions scheduled cron is best-effort, not guaranteed on-time — an
    // observed run scheduled for a slot within UTC hours 3-11 actually
    // executed at 12:58 UTC (18:58 Dhaka) and was silently dropped by the
    // old END=18 gate, even though the reminder was legitimately due. The
    // browser-side in-app reminder (common.js) is unaffected by this
    // change and correctly keeps stopping at 18:00, since that gate only
    // matters while a tab is open; this gate is what matters when the
    // browser is closed, which is exactly when the grace buffer is needed.
    // If the business-hour START ever changes, update both places as before.
    TASK_REMINDER_HOUR_START: 9,
    TASK_REMINDER_HOUR_END:   19,
};

// Reserved key inside push_state.snoozed — tracks last-sent time for the
// standalone 30-min task reminder ONLY. Cannot collide with a real
// statusKey: module keys are always 'module_<tag>_<date>' and task-manager's
// daily-bunch key is always 'tasks_<hash>' — neither ever equals this string.
const TASK_REMINDER_COOLDOWN_KEY = '_taskReminder30LastSent';
const TASK_REMINDER_COOLDOWN_MS  = 30 * 60 * 1000;
// B5-9: the cron ticks are 15 minutes apart and the stamp is written after sending, so a tick that
// starts a few seconds early used to see "29 min 55 s" and skip, giving a 45-minute gap.
// A 2-minute slack keeps the rhythm at 30 minutes without allowing a tick 15 minutes after a send.
const TASK_REMINDER_COOLDOWN_SLACK_MS = 2 * 60 * 1000;

// ══════════════════════════════════════════════════════════════
// SCHEDULE TABLE  (unchanged from v5.9)
// ══════════════════════════════════════════════════════════════

const HOUR_SCHEDULE = {
    6: [
        {
            tag: 'advance-payment', icon: '💰', title: 'অগ্রিম পরিশোধ',
            body: 'অগ্রিম পরিশোধ রেকর্ড পর্যালোচনা করুন।',
            countLabel: 'টি সক্রিয় রেকর্ড', collection: 'advance_payments', countField: null,
            statusFilter: { field: 'is_archived', value: false },
        },
        {
            tag: 'manpower', icon: '👥', title: 'জনবল ব্যবস্থাপনা',
            body: 'আজকের জনবল তালিকা পর্যালোচনা করুন।',
            countLabel: 'টি কর্মী',
            isSingleDoc: true, docKey: 'manpower',
            arrayFields: ['jbc', 'dm', 'do', 'agent'], previewArray: 'agent', previewField: 'name',
        },
        {
            tag: 'policy-files', icon: '📂', title: 'পলিসি ফাইলসমূহ',
            body: 'পলিসি ফাইল তালিকা আপডেট করুন।',
            countLabel: 'টি পলিসি',
            isSingleDoc: true, docKey: 'policy-files',
            arrayFields: ['general', 'monthly'], previewArray: 'general', previewField: 'policyNo',
        },
    ],

    8: [
        {
            tag: 'fund-archive', icon: '🏦', title: 'ফান্ড ব্যবস্থাপনা',
            body: 'ফান্ড আর্কাইভ রেকর্ড পর্যালোচনা করুন।',
            countLabel: 'টি ফান্ড এন্ট্রি', collection: 'fund_logs', orderByField: 'created_at',
        },
        {
            tag: 'vat-tax', icon: '🧾', title: 'ভ্যাট-ট্যাক্স হিসাব',
            body: 'ভ্যাট ও ট্যাক্স হিসাব পর্যালোচনা করুন।',
            countLabel: 'টি পেমেন্ট রেকর্ড', collection: 'vat_payments',
            orderByField: 'created_at', countField: null,
        },

        {
            tag: 'revenue-entry', icon: '💵', title: 'রেভিনিউ এন্ট্রি',
            body: 'আজকের রেভিনিউ এন্ট্রি পর্যালোচনা করুন।',
            countLabel: 'টি এন্ট্রি', collection: 'revenue_entries', countField: null,
        },


    ],

    10: [
        {
            tag: 'task-manager', icon: '📋', title: 'টাস্ক ব্যবস্থাপনা',
            body: null, isTaskReminder: true,
        },
        {
            tag: 'office-issue', icon: '🆕', title: 'অফিস সমস্যা ও সমাধান',
            body: 'অফিসের সমস্যা সমাধান তালিকা দেখুন।',
            countLabel: 'টি অমীমাংসিত সমস্যা', collection: 'office_issues',
            statusFilter: { field: 'status', value: 'pending' },
        },
        {
            tag: 'notesheet', icon: '📋', title: 'নোটশীট',
            body: 'নোটশীট রিপোর্ট পর্যালোচনা করুন।',
            countLabel: 'টি সক্রিয় নোটশীট', collection: 'notesheet_reports', countField: null,
        },
    ],

    12: [
        {
            tag: 'lunch-allowance', icon: '🍱', title: 'লাঞ্চ ভাতা ব্যবস্থাপনা',
            body: 'লাঞ্চ ভাতার রেকর্ড পর্যালোচনা করুন।', staticOnly: true,
        },
        {
            tag: 'transport-bill', icon: '🚌', title: 'যাতায়াত বিল',
            body: 'যাতায়াত বিল আর্কাইভ পর্যালোচনা করুন।',
            countLabel: 'টি বিল রেকর্ড', collection: 'transport_bill_archive', countField: null,
        },
        {
            tag: 'business-stats', icon: '📊', title: 'ব্যবসা পরিসংখ্যান ও পর্যালোচনা',
            body: 'ব্যবসায়িক পরিসংখ্যান রিপোর্ট দেখুন।',
            countLabel: 'টি রিপোর্ট', collection: 'business_analysis_archives',
            orderByField: 'meta->createdAt', countField: null,
        },
    ],

    14: [
        {
            tag: 'various-calculators', icon: '🧮', title: 'বিবিধ হিসাব',
            body: 'আজকের হিসাব-নিকাশের জন্য ক্যালকুলেটর ব্যবহার করুন।', staticOnly: true,
        },
        {
            tag: 'stationary-item', icon: '✏️', title: 'মুদ্রণ সামগ্রী সরবরাহ',
            body: 'স্টেশনারী রিপোর্ট পর্যালোচনা করুন।',
            countLabel: 'টি রিপোর্ট', collection: 'stationary_reports', countField: null,
        },
        {
            tag: 'medical-bill', icon: '🏥', title: 'মেডিকেল বিল পরিশোধ',
            body: 'মেডিকেল বিল পরিশোধ আর্কাইভ পর্যালোচনা করুন।',
            countLabel: 'টি রেকর্ড', collection: 'medical_bill_archives', orderByField: 'archived_at', countField: null,
        },
    ],

    16: [
        {
            tag: 'ta-bill', icon: '🚗', title: 'ভ্রমণ বিল',
            body: 'ভ্রমণ বিলের রেকর্ড পর্যালোচনা করুন।',
            countLabel: 'টি বিল', collection: 'ta_bills', orderByField: 'saved_at', countField: null,
        },
        {
            tag: 'license-forwarding', icon: '📜', title: 'লাইসেন্স ফরোয়ার্ডিং এন্ট্রি',
            body: 'লাইসেন্স ফরোয়ার্ডিং এন্ট্রি পর্যালোচনা করুন।',
            countLabel: 'টি এন্ট্রি', collection: 'license_archive', countField: null,
        },
        {
            tag: 'premium-submit', icon: '✅', title: 'প্রিমিয়াম জমা',
            body: 'প্রিমিয়াম জমার রেকর্ড পর্যালোচনা করুন।',
            countLabel: 'টি প্রিমিয়াম এন্ট্রি',
            collection: 'premium_accounts', orderByField: 'created_at', countField: null,
        },
    ],

    18: [
    ],

    20: [
        {
            tag: 'donation', icon: '🤲', title: 'অর্থ সংগ্রহ',
            body: 'অর্থ সংগ্রহের রেকর্ড পর্যালোচনা করুন।',
            countLabel: 'টি রেকর্ড', collection: 'donations', countField: null,
        },
        { tag: 'help', icon: '❓', title: 'সহায়তা', body: 'সহায়তা তালিকা পর্যালোচনা করুন।', staticOnly: true },
        { tag: 'help-requisition', icon: '📝', title: 'চাহিদা তালিকা ও ফিক্স নোট', body: 'স্টেশনারী চাহিদা ও ফিক্স নোট পর্যালোচনা করুন।', staticOnly: true },
    ],

    22: [
        {
            tag: 'proposal-index', icon: '📑', title: 'প্রস্তাবপত্র রেজিস্টার',
            body: 'প্রস্তাবপত্র রেজিস্টার পর্যালোচনা করুন।',
            countLabel: 'টি প্রস্তাবপত্র', collection: 'proposals', countField: null,
        },
        {
            tag: 'fpr-register', icon: '📒', title: 'এফপিআর রেজিস্টার',
            body: 'FPR রেজিস্টার পর্যালোচনা করুন।',
            countLabel: 'টি FPR এন্ট্রি', collection: 'fpr_entries', countField: null,
        },
        {
            tag: 'license-archive', icon: '🗃️', title: 'লাইসেন্স ফরোয়ার্ডিং আর্কাইভ',
            body: 'এজেন্সি নিবন্ধন আর্কাইভ পর্যালোচনা করুন।',
            countLabel: 'টি আর্কাইভ এন্ট্রি', collection: 'license_archive', countField: null,
        },
    ],
};

// ══════════════════════════════════════════════════════════════
// LOGGING SYSTEM  (unchanged)
// ══════════════════════════════════════════════════════════════

class Logger {
    constructor(name = 'PUSH-WORKER') {
        this.name    = name;
        this.logsDir = path.join(__dirname, 'logs');
        this._ensureLogsDir();
    }

    _ensureLogsDir() {
        try {
            if (!fs.existsSync(this.logsDir)) fs.mkdirSync(this.logsDir, { recursive: true });
        } catch (err) {
            console.warn('⚠️ Failed to create logs directory:', err.message);
        }
    }

    _write(level, message, data = {}) {
        const entry = { timestamp: new Date().toISOString(), level, name: this.name, message, ...data };
        const prefix = `[${entry.timestamp}] [${level}] [${this.name}]`;
        if (level === 'ERROR') {
            console.error(prefix, message, data.errorMessage || '');
            if (data.errorStack) console.error('Stack:', data.errorStack);
        } else if (level === 'WARN') {
            console.warn(prefix, message, data);
        } else {
            console.log(prefix, message, Object.keys(data).length > 0 ? data : '');
        }
        try {
            const date    = new Date().toISOString().split('T')[0];
            const logFile = path.join(this.logsDir, `push-worker-${date}.log`);
            fs.appendFileSync(logFile, JSON.stringify(entry) + '\n', 'utf8');
        } catch (_) {}
    }

    info (message, data)         { this._write('INFO',  message, data); }
    warn (message, data)         { this._write('WARN',  message, data); }
    debug(message, data)         { this._write('DEBUG', message, data); }
    error(message, err, data={}) {
        this._write('ERROR', message, {
            errorMessage: err?.message || String(err),
            errorCode:    err?.code,
            errorStack:   err?.stack,
            ...data,
        });
    }
}

const logger = new Logger('PUSH-WORKER');

// ══════════════════════════════════════════════════════════════
// SUPABASE INITIALIZATION
// Replaces: initializeFirebase() + admin.initializeApp()
// The service-role key bypasses RLS so the worker can read/write
// any row without being authenticated as a specific user.
// ══════════════════════════════════════════════════════════════

let _supabase = null;

function getDB() {
    if (!_supabase) throw new Error('Supabase not initialised. Call initializeSupabase() first.');
    return _supabase;
}

// Must match ADMIN_UID in common.js. B5-23: may be overridden by an ADMIN_UID environment
// variable (workflow env or secret); without it the value below is used, as before.
const ADMIN_UID = (process.env.ADMIN_UID || '').trim() || 'd4831f3c-2cd8-4598-9acf-fe509614c3af';

function initializeSupabase() {
    if (!CONFIG.SUPABASE_URL || !CONFIG.SUPABASE_SERVICE_ROLE_KEY) {
        logger.error('Supabase credentials incomplete', null, {
            hasUrl:            !!CONFIG.SUPABASE_URL,
            hasServiceRoleKey: !!CONFIG.SUPABASE_SERVICE_ROLE_KEY,
        });
        process.exit(1);
    }

    _supabase = createClient(CONFIG.SUPABASE_URL, CONFIG.SUPABASE_SERVICE_ROLE_KEY, {
        auth:     { persistSession: false },
        realtime: { transport: ws },
    });

    logger.info('✅ Supabase initialised', { url: CONFIG.SUPABASE_URL });
}

// ══════════════════════════════════════════════════════════════
// WEB PUSH INITIALIZATION  (unchanged)
// ══════════════════════════════════════════════════════════════

function initializeWebPush() {
    if (!CONFIG.VAPID_PUBLIC_KEY || !CONFIG.VAPID_PRIVATE_KEY) {
        logger.error('VAPID keys missing', null, {
            hasPublicKey:  !!CONFIG.VAPID_PUBLIC_KEY,
            hasPrivateKey: !!CONFIG.VAPID_PRIVATE_KEY,
        });
        process.exit(1);
    }
    webpush.setVapidDetails(CONFIG.VAPID_SUBJECT, CONFIG.VAPID_PUBLIC_KEY, CONFIG.VAPID_PRIVATE_KEY);
    logger.info('✅ Web Push VAPID configured', { subject: CONFIG.VAPID_SUBJECT });
}

// ══════════════════════════════════════════════════════════════
// TIME UTILITIES  (unchanged)
// ══════════════════════════════════════════════════════════════

function getDhakaHour() {
    return (new Date().getUTCHours() + 6) % 24;
}

function resolveSlotHour(dhakaHour) {
    if (HOUR_SCHEDULE[dhakaHour])                    return dhakaHour;
    const next = (dhakaHour + 1) % 24;
    if (HOUR_SCHEDULE[next])                         return next;
    return null;
}

// A scheduled run uses the slot of the cron that fired, even when GitHub starts it late.
// Keys must match the crons in push-notify.yml (single spaces). Manual runs have no cron.
const CRON_SLOTS = {
    '7 0 * * *': 6,    '55 1 * * *': 8,   '55 3 * * *': 10,
    '55 5 * * *': 12,  '55 7 * * *': 14,  '55 9 * * *': 16,
    '55 11 * * *': 18, '55 13 * * *': 20, '55 15 * * *': 22,
};

function slotFromCron(cron) {
    return CRON_SLOTS[String(cron || '').trim().split(/\s+/).join(' ')] ?? null;
}

function getTodayDhaka() {
    const dhaka = new Date(Date.now() + 6 * 3600 * 1000);
    return dhaka.getUTCFullYear() + '-' +
        String(dhaka.getUTCMonth() + 1).padStart(2, '0') + '-' +
        String(dhaka.getUTCDate()).padStart(2, '0');
}

/** Convert an ISO timestamp string or Date to a Dhaka date string. */
function taskDateToDhaka(isoOrDate) {
    if (!isoOrDate) return null;
    try {
        const d     = new Date(isoOrDate);
        const dhaka = new Date(d.getTime() + 6 * 3600 * 1000);
        return dhaka.getUTCFullYear() + '-' +
            String(dhaka.getUTCMonth() + 1).padStart(2, '0') + '-' +
            String(dhaka.getUTCDate()).padStart(2, '0');
    } catch (err) {
        logger.warn('Failed to parse task date', { error: err.message });
        return null;
    }
}

// ══════════════════════════════════════════════════════════════
// DEADLINE / STATUS LABEL HELPERS (2026-07-18)
// Shared by buildTaskReminderPayload() (OS push, summarized) and the
// bell-notification body in sendTaskReminderToUser() (full breakdown).
// ══════════════════════════════════════════════════════════════

/**
 * Bangla deadline phrase for a task's Dhaka-local date vs today.
 * "আজ শেষ" (due today), "N দিন বাকি" (N days left),
 * "N দিন বিলম্বিত" (N days overdue). Tasks with no date return ''.
 */
function formatDeadlineBangla(taskDateDhaka, todayDhaka) {
    if (!taskDateDhaka) return '';
    const t = new Date(taskDateDhaka + 'T00:00:00Z');
    const d = new Date(todayDhaka   + 'T00:00:00Z');
    if (isNaN(t) || isNaN(d)) return '';
    const diffDays = Math.round((t - d) / 86400000);
    if (diffDays === 0) return 'আজ শেষ';
    if (diffDays > 0)   return `${diffDays} দিন বাকি`;
    return `${Math.abs(diffDays)} দিন বিলম্বিত`;
}

/** Status icon + label. 'progress' → চলমান, everything else → বাকি. */
function formatStatusBangla(status) {
    return status === 'progress' ? '⚡ চলমান' : '🔲 বাকি';
}

// ══════════════════════════════════════════════════════════════
// STATUS KEY  (unchanged)
// ══════════════════════════════════════════════════════════════

function buildStatusKey(tag, pendingTasks) {
    if (tag !== 'task-manager') return `module_${tag}_${getTodayDhaka()}`;
    if (!pendingTasks || pendingTasks.length === 0) return 'tasks_empty';
    const sorted = [...pendingTasks].map(t => (t.title || t)).sort();
    const joined = sorted.map(t => String(t).slice(0, 30)).join('|');
    let h = 5381;
    for (let i = 0; i < joined.length; i++) {
        h = ((h << 5) + h) ^ joined.charCodeAt(i);
        h = h >>> 0;
    }
    return `tasks_${h}`;
}

// ══════════════════════════════════════════════════════════════
// SEEN-TODAY / SNOOZE STATE
// Replaces: the old database pushState/seenToday document
// Now:      push_state table  (uid PK, date, keys[], snoozed jsonb)
// ══════════════════════════════════════════════════════════════

/** In-memory check — no DB read (uses pre-fetched row data). */
function _checkSeenOrSnoozedFromData(seenRow, statusKey) {
    try {
        const today = getTodayDhaka();
        if (!seenRow || seenRow.date !== today) return { skip: false };
        if (Array.isArray(seenRow.keys) && seenRow.keys.includes(statusKey))
            return { skip: true, reason: 'Already sent today' };
        if (seenRow.snoozed && seenRow.snoozed[statusKey]) {
            const until = seenRow.snoozed[statusKey];
            if (Date.now() < until)
                return { skip: true, reason: `Snoozed until ${new Date(until).toLocaleTimeString()}` };
        }
        return { skip: false };
    } catch (err) {
        logger.warn('_checkSeenOrSnoozedFromData error — proceeding', { statusKey, error: err.message });
        return { skip: false };
    }
}

async function checkSeenOrSnoozed(uid, statusKey) {
    try {
        const { data, error } = await getDB()
            .from('push_state')
            .select('date, keys, snoozed')
            .eq('uid', uid)
            .maybeSingle();
        if (error) throw error;
        return _checkSeenOrSnoozedFromData(data, statusKey);
    } catch (err) {
        logger.warn('checkSeenOrSnoozed failed — proceeding', { uid, statusKey, error: err.message });
        return { skip: false };
    }
}

// N-1: atomic merge through the SQL function public.push_state_merge, so a module run
// and a reminder tick can no longer overwrite each other's keys[] / cooldown stamp.
// Returns true when the RPC succeeded; false means "use the old read-then-upsert path".
async function _pushStateMerge(uid, action, key, until) {
    try {
        const { error } = await getDB().rpc('push_state_merge', {
            p_uid:    uid,
            p_date:   getTodayDhaka(),
            p_action: action,
            p_key:    key,
            p_until:  until ?? null,
        });
        if (error) throw error;
        return true;
    } catch (err) {
        logger.warn('push_state_merge failed - falling back to read-then-upsert', { uid, action, key, error: err.message });
        return false;
    }
}

async function markSeenToday(uid, statusKey) {
    if (await _pushStateMerge(uid, 'seen', statusKey, null)) return;
    try {
        const today = getTodayDhaka();

        // Fallback (old path): fetch current row first so we can merge keys[] correctly
        const { data: existing } = await getDB()
            .from('push_state')
            .select('date, keys, snoozed')
            .eq('uid', uid)
            .maybeSingle();

        const sameDay = existing && existing.date === today;
        const keys    = sameDay ? (existing.keys || []) : [];
        const snoozed = sameDay ? (existing.snoozed || {}) : {};

        if (!keys.includes(statusKey)) {
            const trimmed = keys.length >= 200 ? keys.slice(-199) : keys;
            trimmed.push(statusKey);

            const { error } = await getDB()
                .from('push_state')
                .upsert({ uid, date: today, keys: trimmed, snoozed }, { onConflict: 'uid' });
            if (error) throw error;
        }
    } catch (err) {
        logger.warn('markSeenToday failed', { uid, statusKey, error: err.message });
    }
}

// ══════════════════════════════════════════════════════════════
// STANDALONE 30-MIN TASK-REMINDER COOLDOWN  (2026-07-15)
// Completely separate from checkSeenOrSnoozed/markSeenToday above, which
// gate the once-per-day module bunch (including task-manager's 10am slot).
// This reads/writes only the reserved TASK_REMINDER_COOLDOWN_KEY inside
// push_state.snoozed, so it can never mark a real module statusKey as
// "seen" and can never be blocked by one either.
// ══════════════════════════════════════════════════════════════

async function checkTaskReminderCooldown(uid, statusKey) {
    try {
        // SEPARATED COOLDOWN (2026-07-18): previously this also read
        // reminder_state.last_alerted_at (the client's in-app poll timestamp)
        // and took whichever of the two clocks was more recent — meaning an
        // in-app alert on ONE open tab (PC) could silently suppress the OS
        // push for the same 30-min window, even on devices with no open tab
        // (e.g. Redmi), which never got anything either way. Per explicit
        // request, the OS-push cooldown is now independent: it only looks
        // at push_state.snoozed, the server's own send record. The in-app
        // poll (common.js checkAndRemind) keeps its own separate
        // cooldown via reminder_state, unaffected by this. Tradeoff accepted:
        // a device with an open tab can now receive both an in-app alert and
        // an OS push for the same pending task within the same window.
        const { data: pushStateRow, error: pushStateErr } =
            await getDB().from('push_state').select('snoozed').eq('uid', uid).maybeSingle();
        if (pushStateErr) throw pushStateErr;

        // A2: honour a Snooze (button = 1 h, swipe-away = 30 min) set for THIS task set.
        // Only snoozed[statusKey] is read, not keys[] (the 10:00 bunch marks that key seen).
        const snoozedUntil = statusKey ? pushStateRow?.snoozed?.[statusKey] : null;
        if (typeof snoozedUntil === 'number' && Date.now() < snoozedUntil) {
            return { skip: true, reason: `Task set snoozed until ${new Date(snoozedUntil).toISOString()} UTC` };
        }

        const lastSent = pushStateRow?.snoozed?.[TASK_REMINDER_COOLDOWN_KEY] || null;
        if (lastSent && (Date.now() - lastSent) < (TASK_REMINDER_COOLDOWN_MS - TASK_REMINDER_COOLDOWN_SLACK_MS)) {
            return { skip: true, reason: `Task reminder cooldown active (last sent ${new Date(lastSent).toISOString()} UTC)` };
        }
        return { skip: false };
    } catch (err) {
        logger.warn('checkTaskReminderCooldown failed — proceeding', { uid, error: err.message });
        return { skip: false };
    }
}

async function markTaskReminderCooldown(uid) {
    const now   = Date.now();
    const today = getTodayDhaka();
    // N-1: atomic stamp of the reserved cooldown key (action 'snooze' stores p_until under p_key).
    if (!(await _pushStateMerge(uid, 'snooze', TASK_REMINDER_COOLDOWN_KEY, now))) {
        try {
            // Fallback (old path)
            const { data: existing } = await getDB()
                .from('push_state')
                .select('date, keys, snoozed')
                .eq('uid', uid)
                .maybeSingle();

            const sameDay = existing && existing.date === today;
            // Preserve today's keys[] (daily module gate) untouched - this write
            // only ever adds/updates the reserved cooldown key inside snoozed.
            const keys    = sameDay ? (existing.keys    || []) : (existing?.keys    || []);
            const snoozed = { ...(existing?.snoozed || {}), [TASK_REMINDER_COOLDOWN_KEY]: now };

            const { error } = await getDB()
                .from('push_state')
                .upsert({ uid, date: existing?.date || today, keys, snoozed }, { onConflict: 'uid' });
            if (error) throw error;
        } catch (err) {
            logger.warn('markTaskReminderCooldown failed', { uid, error: err.message });
        }
    }

    // SEPARATED COOLDOWN (2026-07-18): no longer stamps reminder_state
    // (the client's in-app cooldown table) — see checkTaskReminderCooldown
    // above for why. The OS-push cooldown lives entirely in push_state now;
    // the in-app poll's own cooldown (reminder_state, written by
    // common.js's saveReminderState) is completely
    // independent and untouched by this function.
}

// ══════════════════════════════════════════════════════════════
// MARK TASK NOTIFICATIONS AS PUSHED
// Replaces: the old database notifications sub-collection update
// Now:      UPDATE notifications SET pushed=true WHERE uid=$1
//           AND pushed=false AND icon='⏰'
//           AND timestamp >= (now - 2min)
// FIX (2026-07-19): was querying a non-existent 'tag' column with value
// 'task-manager'. The notifications table has no 'tag' column — per the
// icon-overloading scheme documented in common.js, task-reminder
// rows (client poll and this cron) store the emoji '⏰' in `icon`, while
// 'task-manager' is only used as an icon value by common.js module alerts.
// ══════════════════════════════════════════════════════════════

async function markTaskNotificationsAsPushed(uid) {
    try {
        const twoMinutesAgo = new Date(Date.now() - 2 * 60 * 1000).toISOString();

        const { data, error } = await getDB()
            .from('notifications')
            .select('id, timestamp')
            .eq('uid', uid)
            .eq('pushed', false)
            .eq('icon', '⏰')
            .gte('timestamp', twoMinutesAgo);
        if (error) throw error;

        if (!data || data.length === 0) return 0;

        const ids = data.map(r => r.id);
        const { error: updateErr } = await getDB()
            .from('notifications')
            .update({ pushed: true, pushed_at: new Date().toISOString() })
            .in('id', ids);
        if (updateErr) throw updateErr;

        if (ids.length > 0) logger.debug(`Marked ${ids.length} task notifications as pushed`, { uid });
        return ids.length;
    } catch (err) {
        logger.warn('markTaskNotificationsAsPushed failed', { uid, error: err.message });
        return 0;
    }
}

// ══════════════════════════════════════════════════════════════
// COLLECTION RECORD COUNT + PREVIEW
// Replaces: the old database .count().get() + .orderBy().limit().get()
// Now:      Supabase count:exact head query + select with order+limit
//
// Single-doc modules: reads user_data table (uid, key, data jsonb)
// Multi-collection:   iterates tables with extraCollections list
// Normal collection:  queries the named table with uid filter
// ══════════════════════════════════════════════════════════════

const PREVIEW_LIMIT = 5;

async function getCollectionData(uid, module) {
    const { collection: tableName, statusFilter, extraCollections,
            isSingleDoc, docKey, arrayFields, previewArray, previewField,
            orderByField } = module;

    try {

        // ── 1. Single-document source (manpower, policy-files) ───
        // Stored in user_data table as (uid, key, data jsonb)
        if (isSingleDoc && docKey) {
            const { data: row, error } = await getDB()
                .from('user_data')
                .select('data')
                .eq('uid', uid)
                .eq('key', docKey)
                .maybeSingle();
            if (error) throw error;
            if (!row) return { count: 0, docs: [] };

            const docData = row.data || {};
            const fields  = arrayFields || Object.keys(docData).filter(k => Array.isArray(docData[k]));
            const count   = fields.reduce((sum, f) => sum + (Array.isArray(docData[f]) ? docData[f].length : 0), 0);

            const src   = docData[previewArray] || docData[fields[0]] || [];
            const field = previewField || 'name';
            const docs  = src
                .filter(item => item && item[field])
                .slice(0, PREVIEW_LIMIT)
                .map(item => ({ _id: item.id || '', ...item }));

            return { count, docs };
        }

        // ── 2. Multi-collection (premium-submit spans 2 tables) ──
        if (extraCollections && extraCollections.length > 0) {
            const allTables = [tableName, ...extraCollections];
            let totalCount  = 0;
            let allDocs     = [];

            for (const tbl of allTables) {
                try {
                    // COUNT
                    const { count, error: cErr } = await getDB()
                        .from(tbl)
                        .select('*', { count: 'exact', head: true })
                        .eq('uid', uid);
                    if (!cErr && count != null) totalCount += count;

                    // PREVIEW — try common timestamp columns
                    let snap = null;
                    for (const col of ['timestamp', 'sent_at', 'created_at', 'date']) {
                        const { data, error } = await getDB()
                            .from(tbl)
                            .select('*')
                            .eq('uid', uid)
                            .order(col, { ascending: false })
                            .limit(PREVIEW_LIMIT);
                        if (!error && data) { snap = data; break; }
                    }
                    if (!snap) {
                        const { data } = await getDB().from(tbl).select('*').eq('uid', uid).limit(PREVIEW_LIMIT);
                        snap = data || [];
                    }
                    allDocs.push(...snap.map(r => ({ _col: tbl, ...r })));
                } catch (_) {}
            }

            allDocs.sort((a, b) => {
                const ta = a.timestamp ? new Date(a.timestamp).getTime() : 0;
                const tb = b.timestamp ? new Date(b.timestamp).getTime() : 0;
                return tb - ta;
            });
            return { count: totalCount, docs: allDocs.slice(0, PREVIEW_LIMIT) };
        }

        // ── 3. Normal table ───────────────────────────────────────
        async function fetchQuery(filterFn) {
            // COUNT via head query
            let total = null;
            try {
                const q = filterFn(getDB().from(tableName).select('*', { count: 'exact', head: true }));
                const { count, error } = await q;
                if (!error) total = count;
            } catch (_) {}

            // PREVIEW — try columns in order
            const orderCols = orderByField
                ? [orderByField, 'timestamp', 'sent_at', 'created_at', 'date']
                : ['timestamp', 'sent_at', 'created_at', 'date'];

            let snap = null;
            for (const col of orderCols) {
                try {
                    const { data, error } = await filterFn(
                        getDB().from(tableName).select('*')
                    ).order(col, { ascending: false }).limit(PREVIEW_LIMIT);
                    if (!error && data) { snap = data; break; }
                } catch (_) {}
            }
            if (!snap) {
                try {
                    const { data } = await filterFn(
                        getDB().from(tableName).select('*')
                    ).limit(PREVIEW_LIMIT);
                    snap = data || [];
                } catch (_) { snap = []; }
            }

            const docs = snap || [];
            if (total === null) total = docs.length;
            return { count: total, docs };
        }

        const baseFilter = q => q.eq('uid', uid);

        if (statusFilter) {
            const filteredFilter = q => baseFilter(q).eq(statusFilter.field, statusFilter.value);
            let result;
            try {
                result = await fetchQuery(filteredFilter);
            } catch (e) {
                logger.warn('statusFilter query failed — using total', { uid, tableName, error: e.message });
                return await fetchQuery(baseFilter);
            }
            if (result.count === 0) {
                const fallback = await fetchQuery(baseFilter);
                if (fallback.count > 0) {
                    logger.info(`statusFilter=0 but total=${fallback.count} — using total`, { uid, tableName });
                    return fallback;
                }
            }
            return result;
        }

        return await fetchQuery(baseFilter);

    } catch (err) {
        logger.warn('getCollectionData failed', { uid, module: tableName, error: err.message });
        return { count: null, docs: [] };
    }
}

// ══════════════════════════════════════════════════════════════
// PUSH LANGUAGE (2026-12-12, Fix 531)
// The push text follows the recipient's saved language (settings.language).
// Anything other than 'en' (missing row, error) gives Bangla. Stored data
// (push_logs, push_run_logs, the bell notification row) stays Bangla.
// ══════════════════════════════════════════════════════════════

async function getUserLang(uid) {
    try {
        const { data, error } = await getDB()
            .from('settings').select('language').eq('uid', uid).maybeSingle();
        if (error) throw error;
        return data?.language === 'en' ? 'en' : 'bn';
    } catch (err) {
        logger.warn('getUserLang failed — using Bangla', { uid, error: err.message });
        return 'bn';
    }
}

// tag: [title, body, countLabel singular, countLabel plural]
const MODULE_EN = {
    'advance-payment':    ['Advance Payment', 'Review the advance payment records.', 'active record', 'active records'],
    'manpower':           ['Manpower Management', "Review today's manpower list.", 'staff member', 'staff members'],
    'policy-files':       ['Policy Files', 'Update the policy file list.', 'policy', 'policies'],
    'fund-archive':       ['Fund Management', 'Review the fund archive records.', 'fund entry', 'fund entries'],
    'vat-tax':            ['VAT-Tax Calculation', 'Review the VAT and tax calculation.', 'payment record', 'payment records'],
    'revenue-entry':      ['Revenue Entry', "Review today's revenue entries.", 'entry', 'entries'],
    'office-issue':       ['Office Issue & Solution', 'See the office issue and solution list.', 'unresolved issue', 'unresolved issues'],
    'notesheet':          ['Notesheet', 'Review the notesheet reports.', 'active notesheet', 'active notesheets'],
    'lunch-allowance':    ['Lunch Allowance Management', 'Review the lunch allowance records.'],
    'transport-bill':     ['Transport Bill', 'Review the transport bill archive.', 'bill record', 'bill records'],
    'business-stats':     ['Business Statistics & Review', 'See the business statistics reports.', 'report', 'reports'],
    'various-calculators':['Various Calculators', "Use the calculators for today's calculations."],
    'stationary-item':    ['Stationery Supply', 'Review the stationery report.', 'report', 'reports'],
    'medical-bill':       ['Medical Bill Payment', 'Review the medical bill payment archive.', 'record', 'records'],
    'ta-bill':            ['Travel Bill', 'Review the travel bill records.', 'bill', 'bills'],
    'license-forwarding': ['License Forwarding Entry', 'Review the license forwarding entries.', 'entry', 'entries'],
    'premium-submit':     ['Premium Deposit', 'Review the premium deposit records.', 'premium entry', 'premium entries'],
    'donation':           ['Money Collection', 'Review the money collection records.', 'record', 'records'],
    'help':               ['Help', 'Review the help list.'],
    'help-requisition':   ['Requisition List and Fix Notes', 'Review the stationery requisitions and fix notes.'],
    'proposal-index':     ['Proposal Register', 'Review the proposal register.', 'proposal', 'proposals'],
    'fpr-register':       ['FPR Register', 'Review the FPR register.', 'FPR entry', 'FPR entries'],
    'license-archive':    ['License Forwarding Archive', 'Review the agency registration archive.', 'archive entry', 'archive entries'],
};

// ══════════════════════════════════════════════════════════════
// PUSH PAYLOAD BUILDERS  (unchanged)
// ══════════════════════════════════════════════════════════════

const _PREVIEW_FIELDS = {
    'advance-payment':    ['name', 'code', 'type'],
    'manpower':           ['name'],
    'policy-files':       ['policyNo', 'clientName', 'name'],
    'fund-archive':       ['type', 'amount', 'method'],
    'hbl-recovery':       ['customerName', 'accountNumber'],
    'vat-tax':            ['khat', 'desc', 'amount'],
    'office-issue':       ['description', 'issue', 'title'],
    'notesheet':          ['subject', 'date'],
    'transport-bill':     ['name', 'billDate'],
    'business-stats':     ['meta'],
    'stationary-item':    ['smarok', 'date'],
    'medical-bill':       ['date', 'totalEntries', 'totalAmount'],
    'ta-bill':            ['travelerName', 'memoDate'],
    'license-forwarding': ['dateCreated', 'totalAgents'],
    'premium-submit':     ['typeDisplay', 'deposit', 'amount'],
    'personal-dues':      ['name', 'desc'],
    'personal-expense':   ['description'],
    'donation':           ['name', 'code', 'type'],
    'help':               ['title', 'description'],
    'help-requisition':   ['name', 'itemName'],
    'proposal-index':     ['name', 'proposalNo'],
    'fpr-register':       ['propName', 'prop_name', 'name'],
    'license-archive':    ['dateCreated', 'totalAgents'],
};

function _docPreviewLine(docData, moduleTag, lang = 'bn') {
    if (!docData) return null;

    if (moduleTag === 'business-stats') {
        const meta = docData.meta || {};
        return ([meta.inchargeName, meta.reportDate].filter(Boolean).join(' — ') || null)?.slice(0, 40) ?? null;
    }
    if (moduleTag === 'medical-bill') {
        const parts = [
            docData.date,
            docData.totalEntries != null ? (lang === 'en' ? `${docData.totalEntries} ${Number(docData.totalEntries) === 1 ? 'entry' : 'entries'}` : `${docData.totalEntries}টি এন্ট্রি`) : '',
            docData.totalAmount  != null ? `৳${docData.totalAmount}` : '',
        ].filter(Boolean);
        return (parts.join(' — ') || null)?.slice(0, 40) ?? null;
    }
    if (moduleTag === 'fund-archive') {
        const typeLabels = lang === 'en' ? { opening: 'Opening', fund: 'Fund', expense: 'Expense' } : { opening: 'জের', fund: 'ফান্ড', expense: 'খরচ' };
        const typeLabel = typeLabels[docData.type] || docData.type || '';
        return ([typeLabel, docData.amount != null ? `৳${docData.amount}` : '', docData.method || '']
            .filter(Boolean).join(' ') || null)?.slice(0, 40) ?? null;
    }
    if (moduleTag === 'premium-submit') {
        const type = docData.typeDisplay || docData.type_display || docData.type || '';
        const dep  = docData.deposit != null ? `৳${docData.deposit}` : (docData.amount != null ? `৳${docData.amount}` : '');
        return ([type, dep].filter(Boolean).join(' ') || null)?.slice(0, 40) ?? null;
    }

    const fields = _PREVIEW_FIELDS[moduleTag] || ['name', 'title', 'description'];
    const all    = [...new Set([...fields, 'name', 'title', 'description'])];
    for (const f of all) {
        const v = docData[f];
        if (v && typeof v === 'string' && v.trim()) return v.trim().slice(0, 40);
        if (v && typeof v === 'number')              return String(v);
    }
    return null;
}

function buildRichBody(module, count, docs, lang = 'bn') {
    const en = lang === 'en' ? MODULE_EN[module.tag] : null;
    const baseBody = en ? en[1] : (module.body || `${module.title} পর্যালোচনা করুন।`);
    if (module.staticOnly || !module.collection) return baseBody;
    if (!count || count === 0 || !docs || docs.length === 0)
        return baseBody + (en ? ' Add a new entry?' : ' নতুন এন্ট্রি যোগ করবেন?');

    const previews = [];
    for (const d of docs.slice(0, 3)) {
        const line = _docPreviewLine(d, module.tag, en ? 'en' : 'bn');
        if (line && !previews.includes(line)) previews.push(line);
        if (previews.length >= 3) break;
    }

    if (en) {
        const label = Number(count) === 1 ? (en[2] || 'entry') : (en[3] || 'entries');
        return previews.length > 0
            ? `${count} ${label}: ${previews.join(', ')} — Add a new entry?`
            : `${count} ${label}. Please review.`;
    }

    const countLabel = module.countLabel || 'টি এন্ট্রি';
    return previews.length > 0
        ? `${count} ${countLabel}: ${previews.join(', ')} — নতুন এন্ট্রি যোগ করবেন?`
        : `${count} ${countLabel} আছে। পর্যালোচনা করুন।`;
}

// Convert a 24-hour integer hour to a 12-hour "H:00 AM/PM" string for
// human-readable log details (e.g. 16 -> "4:00 PM"). Returns the raw value
// unconverted if slotHour is null/undefined/non-numeric, since some callers
// (e.g. bootstrap/manual runs) may not always have a resolved hour.
function _formatHour12(slotHour) {
    if (slotHour === null || slotHour === undefined || isNaN(slotHour)) return String(slotHour);
    const h    = Number(slotHour);
    const h12  = h % 12 || 12;
    const ampm = h < 12 ? 'AM' : 'PM';
    return `${h12}:00 ${ampm}`;
}

// Option D: a signed, expiring token that lets sw.js ask the push-action Edge Function to
// snooze / mark seen / undo ONE reminder (uid + statusKey) with no tab and no login.
// Format: base64url(JSON {u,k,e}) + '.' + base64url(HMAC-SHA256(secret, firstPart)).
// The push payload is end-to-end encrypted to the device, so only that device sees the token.
const ACTION_TOKEN_TTL_MS = 24 * 60 * 60 * 1000;
function makeActionToken(uid, statusKey) {
    if (!CONFIG.ACTION_TOKEN_SECRET || !uid || !statusKey) return '';
    const body = Buffer.from(JSON.stringify({ u: uid, k: statusKey, e: Date.now() + ACTION_TOKEN_TTL_MS })).toString('base64url');
    const sig  = crypto.createHmac('sha256', CONFIG.ACTION_TOKEN_SECRET).update(body).digest('base64url');
    return body + '.' + sig;
}

function buildTaskReminderPayload(statusKey, pendingTasks, uid, deviceName, lang = 'bn') {
    const en = lang === 'en';
    const firstTitle = pendingTasks[0]?.title || (en ? 'No title' : 'কোনো শিরোনাম নেই');

    // FIX (2026-07-18): summarized push body — counts by status, no full
    // per-task list (OS notifications truncate on most phones). The full
    // per-task breakdown with deadlines lives in the bell dropdown
    // (see the `notifications` insert in sendTaskReminderToUser above).
    const todoCount     = pendingTasks.filter(t => t.status !== 'progress').length;
    const progressCount = pendingTasks.filter(t => t.status === 'progress').length;
    const breakdownParts = [];
    if (todoCount > 0)     breakdownParts.push(en ? `${todoCount} pending` : `${todoCount}টি বাকি`);
    if (progressCount > 0) breakdownParts.push(en ? `${progressCount} in progress` : `${progressCount}টি চলমান`);
    const breakdownText = breakdownParts.length > 0 ? ` (${breakdownParts.join(', ')})` : '';

    return {
        title:              en
            ? `📋 ${pendingTasks.length} ${pendingTasks.length === 1 ? 'task' : 'tasks'} waiting${breakdownText}`
            : `📋 ${pendingTasks.length} টি টাস্ক অপেক্ষমান${breakdownText}`,
        body:               en
            ? `First: "${firstTitle.slice(0, 50)}" — tap to see details`
            : `প্রথম: "${firstTitle.slice(0, 50)}" — বিস্তারিত দেখতে ট্যাপ করুন`,
        icon:               'https://jbcpettycash.web.app/components/logos/logo.png',
        badge:              'https://jbcpettycash.web.app/components/logos/logo.png',
        tag:                `task-reminder-${statusKey}`,
        requireInteraction: true,
        vibrate:            [200, 100, 200],
        timestamp:          Date.now(),
        data: {
            statusKey, uid,
            supabaseUrl:      CONFIG.SUPABASE_URL,        // replaces projectId + apiKey
            supabaseAnonKey:  CONFIG.SUPABASE_ANON_KEY,   // sw.js sends it as the apikey header to the push-action function (no tab open)
            actionToken:      makeActionToken(uid, statusKey),   // Option D ('' when the secret is not set)
            deviceName:    deviceName || '',
            lang:          en ? 'en' : 'bn',   // H6: sw.js uses it for the undo notification text
            type:          'task-reminder',
            taskCount:     pendingTasks.length,
            firstTask:     firstTitle,
            url:           'https://jbcpettycash.web.app/htmls/dashboard.html',
        },
        actions: [
            { action: 'open',      title: en ? '📋 View' : '📋 দেখুন'        },
            { action: 'snooze',    title: en ? '⏰ In 1 hour' : '⏰ ১ ঘণ্টা পরে'  },
            { action: 'mark_read', title: en ? '✅ Seen' : '✅ দেখা হয়েছে'   },
            { action: 'dismiss',   title: en ? '✕ Close' : '✕ বন্ধ করুন'     },
        ],
    };
}

function buildModulePayload(module, statusKey, uid, count, docs, deviceName, lang = 'bn') {
    const en = lang === 'en';
    return {
        title:              `${module.icon} ${(en && MODULE_EN[module.tag]?.[0]) || module.title}`,
        body:               buildRichBody(module, count, docs, lang),
        icon:               'https://jbcpettycash.web.app/components/logos/logo.png',
        badge:              'https://jbcpettycash.web.app/components/logos/logo.png',
        tag:                `notif-${module.tag}-${statusKey}`,
        requireInteraction: false,
        vibrate:            [100, 50, 100],
        timestamp:          Date.now(),
        data: {
            statusKey, uid, notifId: null,
            supabaseUrl:   CONFIG.SUPABASE_URL,   // replaces projectId + apiKey
            deviceName:    deviceName || '',
            type:          'module-notif',
            tag:           module.tag,
            url:           'https://jbcpettycash.web.app/htmls/dashboard.html',
        },
        actions: [
            { action: 'open',   title: en ? '📂 View' : '📂 দেখুন'       },
            { action: 'snooze', title: en ? '⏰ In 1 hour' : '⏰ ১ ঘণ্টা পরে' },
        ],
    };
}

// ══════════════════════════════════════════════════════════════
// SEND WITH RETRY  (unchanged)
// ══════════════════════════════════════════════════════════════

async function sendWebPushWithRetry(subscription, payload, maxAttempts = CONFIG.MAX_RETRY_ATTEMPTS) {
    const subId      = (subscription.endpoint || '').slice(0, 25) + '…';
    const deviceName = subscription.deviceName || 'Unknown Device';

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
            await webpush.sendNotification(subscription, JSON.stringify(payload));
            logger.info('✅ Push sent', { device: deviceName, subId, attempt });
            return { success: true };
        } catch (err) {
            // DIAGNOSTIC (temporary): the 410/404/401 checks below only ever
            // fire if err.statusCode actually matches — but nothing was
            // logging what statusCode really was, so persistent failures
            // that don't hit those branches were indistinguishable from
            // truly transient ones. This line changes no behavior, it only
            // makes the real cause visible in the next run's log.
            logger.warn('Push error detail (diagnostic)', {
                device: deviceName, subId,
                statusCode: err.statusCode ?? null,
                body: typeof err.body === 'string' ? err.body.slice(0, 300) : (err.body ?? null),
            });
            if (err.statusCode === 410 || err.statusCode === 404) {
                logger.warn('Subscription expired (410/404)', { device: deviceName, subId });
                return { success: false, expired: true, endpoint: subscription.endpoint };
            }
            if (err.statusCode === 401) {
                logger.error('VAPID auth failed (401)', err, { device: deviceName });
                return { success: false, expired: false };
            }
            // FIX (Issue 2, 2026-07-12): web-push reports a VAPID key MISMATCH
            // (subscription was created with a different public key than the one
            // this server is currently signing with) as a 403, not a 401/410/404 —
            // so it previously fell through to the generic retry-then-fail branch
            // below and was retried 3x every single run, forever, without ever
            // being flagged for cleanup. This is not transient: retrying can never
            // succeed, since the mismatch is permanent until the browser creates a
            // brand-new subscription with the current key (see
            // window.__refreshPushSubscription() in common.js). Detect this
            // specific 403 body and treat it the same as an expired subscription —
            // no further retries, and it's queued for deletion via
            // cleanupExpiredSubscriptions() like 410/404 already are.
            if (
                err.statusCode === 403 &&
                typeof err.body === 'string' &&
                /vapid/i.test(err.body) &&
                /credentials/i.test(err.body)
            ) {
                logger.warn('Subscription permanently invalid — VAPID key mismatch (403)', {
                    device: deviceName, subId, body: err.body.slice(0, 300),
                });
                return { success: false, expired: true, endpoint: subscription.endpoint };
            }
            if (attempt < maxAttempts) {
                const delayMs = CONFIG.RETRY_DELAY_MS * Math.pow(2, attempt - 1);
                logger.warn(`Push failed (attempt ${attempt}), retrying in ${delayMs}ms`, { device: deviceName, error: err.message });
                await new Promise(r => setTimeout(r, delayMs));
            } else {
                logger.error(`Push failed after ${maxAttempts} attempts`, err, { device: deviceName, subId });
                return { success: false, expired: false };
            }
        }
    }
    return { success: false, expired: false };
}

// ══════════════════════════════════════════════════════════════
// CLEANUP EXPIRED SUBSCRIPTIONS
// Replaces: the old database pushSubscriptions sub-collection delete
// Now:      DELETE FROM push_subscriptions WHERE uid=$1
//           AND endpoint = ANY($2)
// ══════════════════════════════════════════════════════════════

async function cleanupExpiredSubscriptions(uid, expiredEndpoints) {
    if (!expiredEndpoints.length) return 0;
    try {
        const { data, error } = await getDB()
            .from('push_subscriptions')
            .delete()
            .eq('uid', uid)
            .in('endpoint', expiredEndpoints)
            .select('id');
        if (error) throw error;
        const deleted = data?.length || 0;
        if (deleted > 0) logger.info(`Deleted ${deleted} expired subscription(s)`, { uid });
        return deleted;
    } catch (err) {
        logger.warn('cleanupExpiredSubscriptions failed', { uid, error: err.message });
        return 0;
    }
}

// ══════════════════════════════════════════════════════════════
// RESET SEEN-TODAY STATE FOR ALL USERS
// Replaces: delete the old database pushState/seenToday document per user
// Now:      DELETE FROM push_state WHERE uid = ANY($1)
// ══════════════════════════════════════════════════════════════

// NOTE (SP-C6): this deletes the whole push_state row of each user, so a manual run also clears today's snoozes and the task-reminder cooldown stamp (_taskReminder30LastSent); the next 15-minute tick can then send a task reminder at once.
async function resetSeenTodayForAllUsers(uids) {
    let reset = 0;
    for (const uid of uids) {
        try {
            const { error } = await getDB()
                .from('push_state')
                .delete()
                .eq('uid', uid);
            if (error) throw error;
            reset++;
        } catch (err) {
            logger.warn('resetSeenToday failed for user', { uid, error: err.message });
        }
    }
    logger.info(`🔄 Seen-today state cleared for ${reset} user(s).`);
    return reset;
}

// ══════════════════════════════════════════════════════════════
// WRITE PUSH DELIVERY LOG
// Replaces: the old database pushLogs + pushRunLogs addDoc
// Now:      INSERT INTO push_logs and push_run_logs
// ══════════════════════════════════════════════════════════════

async function writePushLog(uid, module, result, count, statusKey, slotHour, deviceResults) {
    try {
        const tag   = module.tag;
        const icon  = module.icon  || '🔔';
        const label = module.isTaskReminder ? 'টাস্ক ম্যানেজার' : (module.title || tag);

        // Render slotHour as 12-hour AM/PM (e.g. 16 → "4:00 PM") instead of
        // 24-hour, matching the frontend's display convention. (2026-07-19)
        const slotHourLabel = _formatHour12(slotHour);

        let detail = '';
        if (module.isTaskReminder) {
            detail = `টাস্ক রিমাইন্ডার — ঘণ্টা ${slotHourLabel}`;
        } else if (count !== null && count !== undefined && module.countLabel) {
            detail = `${count} ${module.countLabel} — ঘণ্টা ${slotHourLabel} ঢাকা`;
        } else {
            detail = `নির্ধারিত রিমাইন্ডার — ঘণ্টা ${slotHourLabel} ঢাকা`;
        }

        const devices  = Array.isArray(deviceResults)
            ? deviceResults.map(d => ({ name: d.name, status: d.status }))
            : [];

        const logEntry = {
            uid, tag, label, icon,
            status:       result.errors > 0 && result.pushed === 0 ? 'failed' : 'sent',
            sent_at:      new Date().toISOString(),
            detail,
            sent:         result.pushed,
            failed:       result.errors,
            skipped:      result.skipped,
            slot_hour:    slotHour,
            status_key:   statusKey,
            run_id:       CONFIG.RUN_ID,
            record_count: count ?? null,
            devices,
            // Explicit category column (2026-07-19) — previously the only way to
            // tell a task-reminder row from a page-specific module-bunch row was
            // to string-match module.isTaskReminder's effect on `detail`
            // ("টাস্ক রিমাইন্ডার —" prefix), which was never persisted as a real
            // column. That heuristic is now only used for one-time backfill of
            // pre-existing rows; every new row gets an explicit category.
            category:     module.isTaskReminder ? 'task-reminder' : 'page-specific',
        };

        // 1. Per-user log (uid = the actual user who received the push)
        const { error: e1 } = await getDB().from('push_logs').insert(logEntry);
        if (e1) throw e1;

        // 2. Global run log (admin summary view)
        // FIX: must use ADMIN_UID so fetchPushRunLogs() (which queries by ADMIN_UID) can find these rows.
        // Previously used the user's uid here, causing push_run_logs to always return 0 rows on the log page.
        const { error: e2 } = await getDB().from('push_run_logs').insert({
            ...logEntry,
            uid: ADMIN_UID,
        });
        if (e2) logger.warn('push_run_logs insert failed (non-fatal)', { error: e2.message });

    } catch (err) {
        logger.warn('writePushLog failed (non-fatal)', { uid, tag: module.tag, error: err.message });
    }
}

// ══════════════════════════════════════════════════════════════
// FETCH ALL PUSH SUBSCRIPTIONS FOR A USER
// Replaces: the old database pushSubscriptions .get()
// Now:      SELECT * FROM push_subscriptions WHERE uid=$1
// ══════════════════════════════════════════════════════════════

async function getUserSubscriptions(uid) {
    try {
        const { data, error } = await getDB()
            .from('push_subscriptions')
            .select('*')
            .eq('uid', uid);
        if (error) throw error;

        const all = data || [];

        // ── Per-device push toggle (Device Manager) ──────────────────
        // devices.push_enabled defaults to true; only rows explicitly
        // set to false are excluded. This only affects module-reminder
        // pushes (this worker) — send-call-push and send-chat-push are
        // separate functions/tables and are intentionally untouched by
        // this filter, so calls/chat still reach every device.
        let disabledUuids = new Set();
        const deviceUuids = [...new Set(all.map(s => s.device_uuid).filter(Boolean))];
        if (deviceUuids.length > 0) {
            try {
                const { data: devRows, error: devErr } = await getDB()
                    .from('devices')
                    .select('fingerprint, push_enabled')
                    .in('fingerprint', deviceUuids);
                if (devErr) throw devErr;
                disabledUuids = new Set(
                    (devRows || []).filter(d => d.push_enabled === false).map(d => d.fingerprint)
                );
            } catch (devErr) {
                // FAIL-OPEN: if this lookup fails, proceed without the filter
                // rather than skip all of a user's devices by mistake.
                logger.warn('devices.push_enabled lookup failed — proceeding without filter', { uid, error: devErr.message });
            }
        }

        const valid = [];
        const seenEndpoints = new Set();

        for (const s of all) {
            if (s.device_uuid && disabledUuids.has(s.device_uuid)) {
                logger.info('Device push disabled by user — skipping', { uid, device: s.device_name, deviceUuid: s.device_uuid });
                continue;
            }
            if (!s.endpoint) {
                logger.warn('Subscription missing endpoint — skipping', { uid, id: s.id });
                continue;
            }
            // common.js saves keys as flat columns (p256dh, auth_key) rather than
            // a nested JSONB `keys` object. Support both layouts so this worker works
            // with the current schema and any future migration to a JSONB `keys` column.
            const p256dh  = s.keys?.p256dh || s.p256dh   || null;
            const authKey = s.keys?.auth   || s.auth_key  || null;

            if (!p256dh || !authKey) {
                logger.warn('Subscription missing p256dh / auth_key — SKIPPING. ' +
                    'User must re-enable push notifications in browser to fix.', {
                    uid, id: s.id,
                    hasP256dh: !!p256dh,
                    hasAuth:   !!authKey,
                    endpoint:  s.endpoint.slice(0, 40),
                });
                continue;
            }
            // Two rows with the same endpoint are the same browser: send once.
            if (seenEndpoints.has(s.endpoint)) {
                logger.info('Duplicate subscription endpoint — skipping', { uid, id: s.id, device: s.device_name });
                continue;
            }
            seenEndpoints.add(s.endpoint);
            // Reconstruct the shape web-push expects: { endpoint, keys: { p256dh, auth } }
            valid.push({
                endpoint:   s.endpoint,
                keys:       { p256dh, auth: authKey },
                deviceName: s.device_name || 'Unknown Device',
            });
        }

        logger.debug(`getUserSubscriptions: ${all.length} docs, ${valid.length} usable`, { uid });
        return valid;
    } catch (err) {
        logger.warn('getUserSubscriptions failed', { uid, error: err.message });
        return [];
    }
}

// ══════════════════════════════════════════════════════════════
// SEND ONE MODULE NOTIFICATION  (logic unchanged)
// ══════════════════════════════════════════════════════════════

async function sendModuleNotificationToUser(uid, module, subscriptions, slotHour = null, seenRow = null) {
    const result    = { pushed: 0, skipped: 0, errors: 0, expiredEndpoints: [] };
    const statusKey = buildStatusKey(module.tag, null);

    const seenCheck = seenRow !== null
        ? _checkSeenOrSnoozedFromData(seenRow, statusKey)
        : await checkSeenOrSnoozed(uid, statusKey);

    if (seenCheck.skip) {
        logger.debug(`Module ${module.tag} skipped for ${uid}: ${seenCheck.reason}`);
        result.skipped++;
        return result;
    }

    let count = null;
    let docs  = [];
    if (!module.staticOnly && (module.collection || module.isSingleDoc)) {
        const data = await getCollectionData(uid, module);
        count = data.count;
        docs  = data.docs;
    }

    const deviceResults = [];
    const lang = await getUserLang(uid);
    for (const sub of subscriptions) {
        const payload = buildModulePayload(module, statusKey, uid, count, docs, sub.deviceName, lang);
        const dName   = sub.deviceName || 'Unknown Device';

        if (CONFIG.DRY_RUN) {
            logger.info(`🧪 DRY RUN: would send [${module.tag}]`, { uid, device: dName, count });
            result.pushed++;
            deviceResults.push({ name: dName, status: 'sent' });
            continue;
        }

        const res = await sendWebPushWithRetry(sub, payload);
        if (res.success) {
            result.pushed++;
            deviceResults.push({ name: dName, status: 'sent' });
        } else if (res.expired) {
            result.expiredEndpoints.push(res.endpoint);
            result.errors++;
            deviceResults.push({ name: dName, status: 'failed' });
        } else {
            result.errors++;
            deviceResults.push({ name: dName, status: 'failed' });
        }
    }

    // FIX: write a log entry for every module attempt — not just when pushes succeed.
    // Previously if all devices failed (errors > 0, pushed = 0) nothing was logged.
    // Now we log 'sent', 'failed', or 'skipped' for every attempt so the run-log
    // page always shows a complete record of what the worker did.
    if (!CONFIG.DRY_RUN) {
        if (result.pushed > 0 || result.errors > 0) {
            if (result.pushed > 0) await markSeenToday(uid, statusKey);
            await writePushLog(uid, module, result, count, statusKey, slotHour, deviceResults);
        } else if (result.skipped === 0) {
            // No subscriptions reached but also not already counted as skipped above —
            // write a skipped entry so the slot is visible in the log.
            await writePushLog(uid, module, { pushed: 0, skipped: 1, errors: 0 },
                count, statusKey, slotHour, []);
        }
    }

    return result;
}

// ══════════════════════════════════════════════════════════════
// SEND TASK REMINDER  (logic unchanged)
// Replaces: the old database tasks sub-collection .where('status','!=','done')
// Now:      SELECT * FROM tasks WHERE uid=$1 AND status != 'done'
// ══════════════════════════════════════════════════════════════

async function sendTaskReminderToUser(uid, today, subscriptions, { cooldownMode = false } = {}) {
    const result = { pushed: 0, skipped: 0, errors: 0, expiredEndpoints: [] };

    let pendingTasks = [];
    try {
        const { data, error } = await getDB()
            .from('tasks')
            .select('title, status, date')
            .eq('uid', uid)
            .neq('status', 'done');
        if (error) throw error;

        // FIX (2026-07-18): previously only tasks due today or earlier
        // (taskDate <= today) counted as "pending" here — a task due in
        // the future stayed silent until its due date arrived. This
        // mismatched common.js's getPendingTasks(), which was already
        // changed on 2026-07-15 (ALERT-FOR-ANY-DATE) to count ANY non-done
        // task regardless of due date. That mismatch is why the in-app
        // login reminder fired for a future-dated task while this OS-push
        // path stayed silent for the same task. Now matches: ANY row
        // returned by the query above (status != 'done') counts as
        // pending, with no date comparison at all. `date` and `status`
        // are still carried through so the payload/bell body can show
        // per-task status and deadline countdown.
        for (const task of (data || [])) {
            pendingTasks.push({
                title:  task.title || 'Untitled Task',
                date:   task.date ? taskDateToDhaka(task.date) : null,
                status: task.status || 'todo',
            });
        }
    } catch (err) {
        logger.error('Failed to fetch tasks', err, { uid });
        result.errors++;
        return result;
    }

    if (pendingTasks.length === 0) {
        logger.debug('No pending tasks for user', { uid });
        result.skipped++;
        return result;
    }

    const statusKey = buildStatusKey('task-manager', pendingTasks);

    // cooldownMode (standalone 30-min tick): use the independent cooldown
    // gate instead of the daily "seen today" gate, so this can legitimately
    // re-fire every 30 min for the same pending task set. Default mode
    // (the existing 10am bunch call) is completely unchanged.
    const seenCheck = cooldownMode
        ? await checkTaskReminderCooldown(uid, statusKey)
        : await checkSeenOrSnoozed(uid, statusKey);

    if (seenCheck.skip) {
        logger.debug(`Task reminder skipped for ${uid}: ${seenCheck.reason}`);
        result.skipped++;
        return result;
    }

    const deviceResults = [];
    const lang = await getUserLang(uid);
    for (const sub of subscriptions) {
        const payload = buildTaskReminderPayload(statusKey, pendingTasks, uid, sub.deviceName, lang);
        const dName   = sub.deviceName || 'Unknown Device';

        if (CONFIG.DRY_RUN) {
            logger.info('🧪 DRY RUN: would send task reminder', { uid, device: dName, taskCount: pendingTasks.length });
            result.pushed++;
            deviceResults.push({ name: dName, status: 'sent' });
            continue;
        }

        const res = await sendWebPushWithRetry(sub, payload);
        if (res.success) {
            result.pushed++;
            deviceResults.push({ name: dName, status: 'sent' });
        } else if (res.expired) {
            result.expiredEndpoints.push(res.endpoint);
            result.errors++;
            deviceResults.push({ name: dName, status: 'failed' });
        } else {
            result.errors++;
            deviceResults.push({ name: dName, status: 'failed' });
        }
    }

    if ((result.pushed > 0 || result.errors > 0) && !CONFIG.DRY_RUN) {
        if (result.pushed > 0) {
            if (cooldownMode) {
                await markTaskReminderCooldown(uid);   // shared 30-min cooldown (server + client)

                // BELL ENTRY (2026-07-15): the standalone 30-min cron previously
                // only sent the OS push and never wrote to the `notifications`
                // table that the bell dropdown reads from — that table was only
                // ever written by the client's own in-app poll. That meant every
                // cron tick that fired while the app was closed/offline left no
                // trace in the bell, producing visible gaps until the next time
                // the app was opened. Insert the same shape of row the client
                // writes (AppDB.sendReminderNotification / window.Notify in common.js) so each
                // successful cron push is also represented in the bell log.
                try {
                    // FIX (2026-07-18): bell body now lists every pending task
                    // with its status (বাকি/চলমান) and deadline countdown,
                    // instead of just "first task + N more." This is the
                    // detailed view — the OS push body itself stays a short
                    // summary count (see buildTaskReminderPayload below).
                    const todayDhaka = getTodayDhaka();
                    const lines = pendingTasks.map(t => {
                        const statusLabel = formatStatusBangla(t.status);
                        const deadline    = formatDeadlineBangla(t.date, todayDhaka);
                        return deadline
                            ? `${statusLabel} "${t.title}" — ${deadline}`
                            : `${statusLabel} "${t.title}"`;
                    });
                    const body = lines.join('\n');
                    const { error: bellErr } = await getDB().from('notifications').insert({
                        uid,
                        title:     '⏰ পেন্ডিং টাস্ক রিমাইন্ডার',
                        body,
                        icon:      '⏰',
                        is_read:   false,
                        pushed:    true,   // OS push was already sent above by this same call
                        source:    'cron', // 2026-07-16: distinguishes this from client in-app writes
                        timestamp: new Date().toISOString(),
                    });
                    if (bellErr) throw bellErr;
                } catch (bellInsertErr) {
                    logger.warn('sendTaskReminderToUser: bell notification insert failed (non-critical)', { uid, error: bellInsertErr.message });
                }
            } else {
                await markSeenToday(uid, statusKey);   // unchanged: daily bunch gate
            }
            await markTaskNotificationsAsPushed(uid);
        }
        const taskModule = { tag: 'task-manager', icon: '📋', title: 'টাস্ক ম্যানেজার', isTaskReminder: true };
        await writePushLog(uid, taskModule, result, pendingTasks.length, statusKey, cooldownMode ? getDhakaHour() : 10, deviceResults);
    }

    return result;
}

// ══════════════════════════════════════════════════════════════
// PROCESS ALL MODULES FOR ONE USER AT THE CURRENT HOUR SLOT
// ══════════════════════════════════════════════════════════════

async function processUserAtHour(uid, dhakaHour, today) {
    const stats = { pushed: 0, skipped: 0, errors: 0, expiredEndpoints: [] };

    const resolvedHour = resolveSlotHour(dhakaHour);
    const modules      = resolvedHour ? HOUR_SCHEDULE[resolvedHour] : null;
    if (!modules || modules.length === 0) {
        logger.debug(`No schedule for hour ${dhakaHour} (resolved: ${resolvedHour ?? 'none'})`, { uid });
        return stats;
    }

    // Pre-fetch seenToday row ONCE per user (saves N-1 DB reads per slot)
    let _seenRow = null;
    try {
        const { data, error } = await getDB()
            .from('push_state')
            .select('date, keys, snoozed')
            .eq('uid', uid)
            .maybeSingle();
        if (!error) _seenRow = data || {};
    } catch (err) {
        logger.warn('processUserAtHour: failed to pre-fetch push_state — will fall back per-module', { uid, error: err.message });
        _seenRow = null;
    }

    const subscriptions = await getUserSubscriptions(uid);

    if (subscriptions.length === 0) {
        logger.debug('No valid push subscriptions for user', { uid });

        // Write a skipped log for each module (Fix B — preserved)
        // FIX: also write to push_run_logs (uid=ADMIN_UID) so the global
        // run summary on the notification-log page is never 0 after a run.
        for (const module of modules) {
            try {
                const skippedEntry = {
                    uid,
                    tag:          module.tag,
                    label:        module.title || module.tag,
                    icon:         module.icon  || '🔔',
                    status:       'skipped',
                    sent_at:      new Date().toISOString(),
                    detail:       'কোনো বৈধ পুশ সাবস্ক্রিপশন নেই — ব্রাউজারে পুনরায় পুশ চালু করুন',
                    sent:         0,
                    failed:       0,
                    skipped:      1,
                    slot_hour:    resolvedHour,
                    status_key:   buildStatusKey(module.tag, null),
                    run_id:       CONFIG.RUN_ID,
                    record_count: null,
                    devices:      [],
                    category:     module.isTaskReminder ? 'task-reminder' : 'page-specific',
                };
                await getDB().from('push_logs').insert(skippedEntry);
                // Global run log — must use ADMIN_UID (mirrors writePushLog fix)
                await getDB().from('push_run_logs').insert({ ...skippedEntry, uid: ADMIN_UID });
            } catch (logErr) {
                logger.warn('Failed to write skipped log for module', { uid, tag: module.tag, error: logErr.message });
            }
        }

        stats.skipped += modules.length;
        return stats;
    }

    for (const module of modules) {
        try {
            const result = module.isTaskReminder
                ? await sendTaskReminderToUser(uid, today, subscriptions)
                : await sendModuleNotificationToUser(uid, module, subscriptions, resolvedHour, _seenRow);

            stats.pushed   += result.pushed;
            stats.skipped  += result.skipped;
            stats.errors   += result.errors;
            stats.expiredEndpoints.push(...result.expiredEndpoints);
        } catch (err) {
            logger.error(`Error processing module [${module.tag}] for user ${uid}`, err);
            stats.errors++;
        }
    }

    return stats;
}

// SP-B1: a run that sent nothing and had real errors must end red, so the failure mail is sent.
// Errors caused by expired subscriptions (410/404, VAPID mismatch) do not count: they are cleaned up
// and would otherwise alert on every 15-minute tick until the cleanup runs.
function isTotalPushFailure(pushed, errors, expiredCount) {
    return pushed === 0 && errors > 0 && expiredCount === 0;
}

// ══════════════════════════════════════════════════════════════
// MAIN WORKER
// Replaces: the old database users collection .select().get()
// Now:      SELECT DISTINCT uid FROM push_subscriptions
//           (only users who have subscriptions need processing)
// ══════════════════════════════════════════════════════════════

async function runPushWorker() {
    const startTime    = Date.now();
    const dhakaHour    = getDhakaHour();
    const today        = getTodayDhaka();
    const isActive     = dhakaHour >= CONFIG.ACTIVE_HOUR_START && dhakaHour < CONFIG.ACTIVE_HOUR_END;
    const resolvedSlot = slotFromCron(process.env.CRON_SCHEDULE) ?? resolveSlotHour(dhakaHour);
    const hasSlot      = resolvedSlot !== null;

    if ((CONFIG.IS_MANUAL_TRIGGER || CONFIG.FORCE_SEND) && !CONFIG.RESET_SEEN_TODAY) {
        CONFIG.RESET_SEEN_TODAY = true;
        logger.info('ℹ️  Auto-enabled RESET_SEEN_TODAY for manual/force run.');
    }

    logger.info('🚀 Push worker started', {
        runId:          CONFIG.RUN_ID, runNumber: CONFIG.RUN_NUMBER,
        actor:          CONFIG.GITHUB_ACTOR, isManual: CONFIG.IS_MANUAL_TRIGGER,
        isDryRun:       CONFIG.DRY_RUN, forceSend: CONFIG.FORCE_SEND,
        resetSeenToday: CONFIG.RESET_SEEN_TODAY, dhakaHour, today, isActive, hasSlot,
    });

    if (!isActive && !CONFIG.FORCE_SEND && !CONFIG.IS_MANUAL_TRIGGER) {
        logger.warn('🔴 Resting hours — exiting silently', { dhakaHour });
        return { success: true, skipped: true, reason: 'Resting hours' };
    }

    // ── Standalone task-reminder tick (2026-07-15) ────────────────────
    // Only true when task-reminder-push.yml fired (cron '7,22,37,52 3-12', 30-min
    // cooldown between sends; it used to be push-notify.yml's '*/30' cron). Handled
    // and returned here, BEFORE any HOUR_SCHEDULE/hasSlot logic below, so
    // it can never interact with — or be blocked/gated by — the 2-hour
    // module bunch (task-manager's own 10am slot in that bunch is
    // completely untouched by this branch).
    if (CONFIG.TASK_REMINDER_ONLY_MODE) {
        // Business-hours gate (2026-07-16): the tick's own 6-23 ACTIVE_HOUR
        // check above only stops it overnight — it does nothing between 6pm
        // and 11pm. This second, tighter check is what actually confines
        // the 30-min repeat to 9am-6pm, matching the client's in-app gate.
        const taskReminderActive =
            dhakaHour >= CONFIG.TASK_REMINDER_HOUR_START &&
            dhakaHour <  CONFIG.TASK_REMINDER_HOUR_END;

        if (!taskReminderActive) {
            logger.info('🔴 Task-reminder tick outside 9am-6pm window — skipping silently', { dhakaHour });
            return { success: true, skipped: true, reason: 'Task-reminder outside business hours' };
        }

        logger.info('⏰ Standalone task-reminder tick (30-min cooldown mode)', { dhakaHour });

        const subscriptions = await getUserSubscriptions(ADMIN_UID);
        if (subscriptions.length === 0) {
            logger.debug('No valid push subscriptions for task-reminder tick', { uid: ADMIN_UID });
            return { success: true, stats: { pushed: 0, skipped: 1, errors: 0 }, duration: Date.now() - startTime };
        }

        const result = await sendTaskReminderToUser(ADMIN_UID, today, subscriptions, { cooldownMode: true });
        logger.info('⏰ Standalone task-reminder tick finished', result);
        // SP-C9: remove subscriptions that answered 410/404 so the tick does not retry them every time
        await cleanupExpiredSubscriptions(ADMIN_UID, result.expiredEndpoints);
        if (isTotalPushFailure(result.pushed, result.errors, result.expiredEndpoints.length)) {
            return { success: false, error: 'Task-reminder tick sent nothing and had errors', stats: result, duration: Date.now() - startTime };
        }
        return { success: true, stats: result, duration: Date.now() - startTime };
    }

    if (!hasSlot && !CONFIG.FORCE_SEND && !CONFIG.IS_MANUAL_TRIGGER) {
        logger.info(`⏩ No schedule for hour ${dhakaHour} — nothing to send.`);
        return { success: true, skipped: true, reason: `No schedule for hour ${dhakaHour}` };
    }

    if (CONFIG.DRY_RUN) logger.info('🧪 DRY RUN MODE — no actual pushes will be sent');

    // ── Determine slot(s) to run ──────────────────────────────
    let slotsToRun;
    if (CONFIG.IS_MANUAL_TRIGGER && !CONFIG.FORCE_SEND) {
        slotsToRun = Object.keys(HOUR_SCHEDULE).map(Number).sort((a, b) => a - b);
        logger.info(`📋 Manual trigger: running ALL ${slotsToRun.length} slots → [${slotsToRun.join(', ')}]`);
    } else {
        const effectiveHour = resolvedSlot ?? (() => {
            const slots   = Object.keys(HOUR_SCHEDULE).map(Number).sort((a, b) => a - b);
            const earlier = slots.filter(h => h <= dhakaHour);
            return earlier.length ? earlier[earlier.length - 1] : slots[0];
        })();
        if (effectiveHour !== dhakaHour)
            logger.info(`Force/cron: using resolved slot (hour ${effectiveHour}) for Dhaka hour ${dhakaHour}`);
        slotsToRun = [effectiveHour];
    }

    const globalStats = { usersProcessed: 0, usersFailed: 0, pushSent: 0, pushSkipped: 0, errors: 0, subscriptionsCleaned: 0 };

    // ── Target admin only (include-list, not exclude-list) ────
    // Module-reminder pushes (task/payment/etc., the same tags common.js
    // maps to page notifications) are admin-only. Staff still receive
    // call pushes (send-call-push) and chat pushes (send-chat-push) —
    // those are separate functions/tables and are untouched by this.
    //
    // PREVIOUSLY this fetched every uid with a push subscription (admin +
    // staff) and then subtracted staff via a staff_profiles lookup, with
    // that lookup set to fail-open (proceed unfiltered) if it errored —
    // meaning a transient DB error could silently send reminders to staff.
    // There is no other consumer of `uids` below in this file (module
    // reminders are the only thing this worker sends), so it's safe to
    // target ADMIN_UID directly: there is no lookup left that can fail in
    // an unsafe direction. Worst case if ADMIN_UID is ever wrong/unset is
    // that admin gets zero reminders — loud and easy to notice — never a
    // silent leak to staff.
    let uids = [ADMIN_UID];

    if (uids.length === 0) {
        logger.warn('⚠️ ADMIN_UID not set — nothing to send');
        return { success: true, stats: globalStats, duration: Date.now() - startTime };
    }

    if (CONFIG.RESET_SEEN_TODAY && !CONFIG.DRY_RUN) {
        await resetSeenTodayForAllUsers(uids);
    }

    const allExpiredEndpoints = new Set();

    for (const slotHour of slotsToRun) {
        logger.info(`📊 Processing ${uids.length} user(s) for hour ${slotHour}`, {
            modules: (HOUR_SCHEDULE[slotHour] || []).map(m => m.tag),
        });

        for (let i = 0; i < uids.length; i += CONFIG.BATCH_SIZE) {
            const batch = uids.slice(i, i + CONFIG.BATCH_SIZE);
            await Promise.all(batch.map(async uid => {
                try {
                    const result = await processUserAtHour(uid, slotHour, today);
                    globalStats.usersProcessed++;
                    globalStats.pushSent    += result.pushed;
                    globalStats.pushSkipped += result.skipped;
                    globalStats.errors      += result.errors;
                    result.expiredEndpoints.forEach(ep => allExpiredEndpoints.add(ep));
                } catch (err) {
                    logger.error('Failed to process user', err, { uid });
                    globalStats.usersFailed++;
                    globalStats.errors++;
                }
            }));
        }
    }

    // Cleanup expired subscriptions (once, after all users)
    const expiredList = Array.from(allExpiredEndpoints);
    if (expiredList.length > 0) {
        for (const uid of uids) {
            const cleaned = await cleanupExpiredSubscriptions(uid, expiredList);
            globalStats.subscriptionsCleaned += cleaned;
        }
    }

    const duration = Date.now() - startTime;
    logger.info('✅ Push worker completed', {
        ...globalStats, durationMs: duration,
        durationSec: Math.round(duration / 1000), slots: slotsToRun,
    });

    if (isTotalPushFailure(globalStats.pushSent, globalStats.errors, allExpiredEndpoints.size)) {
        return { success: false, error: 'No push was sent and the run had errors', stats: globalStats, duration };
    }
    return { success: true, stats: globalStats, duration };
}

// ══════════════════════════════════════════════════════════════
// ENTRY POINT
// ══════════════════════════════════════════════════════════════

(async () => {
    try {
        logger.info('═══════════════════════════════════════════════════════════');
        logger.info('   অফিস ম্যানেজমেন্ট সিস্টেম — Push Notification Worker v6.0');
        logger.info('═══════════════════════════════════════════════════════════');

        initializeSupabase();
        initializeWebPush();

        const result = await runPushWorker();

        if (result.success) {
            logger.info('Worker exited successfully.', { skipped: result.skipped || false });
            process.exit(0);
        } else {
            logger.error('Worker exited with failure', new Error(result.error));
            process.exit(1);
        }
    } catch (err) {
        logger.error('💥 Uncaught error in main entry point', err);
        process.exit(1);
    }
})();

module.exports = { runPushWorker, buildStatusKey, buildTaskReminderPayload, buildModulePayload };
