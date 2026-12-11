import { useCallback, useEffect, useMemo, useState } from "react";
import { Pagination } from "antd";
import { onAuthStateChanged, type User } from "firebase/auth";
import { auth } from "../firebaseConfig";

// Same env var your other dashboard page already uses for direct Firebase REST reads.
const FIREBASE_DB_URL = import.meta.env.VITE_FIREBASE_DATABASE_URL as string;

// FastAPI backend base URL, e.g. http://localhost:8000/api/v1 or your deployed API.
const API_BASE_URL = import.meta.env.VITE_AKTU_API_BASE_URL as string;

// Matches firebase_registry.py's FIREBASE_COLLECTION_PATH default.
const AKTU_NODE_PATH = "version12/AKTU/circulars/documents";

// Docs are always sorted most-recent-first (see sortByMostRecent), so page 1
// is always the newest batch.
const PAGE_SIZE = 10;

type AiSummaryStatus = "processing" | "ready" | "failed";
type SummaryProvider = "gemini" | "openai";

// derived/ai_summary — exactly what the model wrote back, nothing added.
type AiSummary = {
  heading?: string;
  subheading?: string;
  summary?: string;
  category?: string;
  audience?: string;
  action_required?: string;
  important_dates?: string[];
  key_points?: string[];
  truncated?: boolean;
  source_text_chars?: number;
  status?: AiSummaryStatus;
  error?: string | null;
  model?: string;
  provider?: SummaryProvider;
  generated_at?: string;
};

type RawOcr = {
  text?: string;
  page_count?: number;
  char_count?: number;
  // True when extraction stopped early (AKTU_OCR_MAX_EXTRACT_CHARS) on a very
  // long document -- OCR'd pages/text are only the first part of the PDF.
  truncated?: boolean;
};

type RawDerived = {
  ai_summary?: AiSummary;
};

// Raw shape of version12/AKTU/circulars/documents/{id} as written by
// /download-pdfs + /extract-paddle. attempts/claimed_by/claim_token/
// lease_until_ts etc. exist on the node but are pipeline bookkeeping, not
// rendered here — they don't help a user decide anything about the notice.
type RawDocument = {
  filename?: string;
  title?: string;
  pdf_url?: string;
  posted_on?: string;
  downloaded_at?: string;
  extracted_at?: string;
  status?: string;
  ocr?: RawOcr;
  derived?: RawDerived;
};

type AktuDocument = RawDocument & { id: string };

type SyncLatestResponse = {
  message: string;
  download: Record<string, unknown>;
  extraction: Record<string, unknown> | null;
  notices: unknown[];
};

function buildFirebaseRestUrl(baseUrl: string, nodePath: string) {
  const cleanBase = baseUrl.replace(/\/+$/, "");
  const cleanPath = nodePath.replace(/^\/+/, "");
  return `${cleanBase}/${cleanPath}.json`;
}

async function buildAuthedUrl(nodePath: string): Promise<string> {
  if (!FIREBASE_DB_URL) {
    throw new Error("Missing VITE_FIREBASE_DATABASE_URL in .env");
  }
  const url = buildFirebaseRestUrl(FIREBASE_DB_URL, nodePath);
  const user = auth.currentUser;
  if (!user) return url;
  const token = await user.getIdToken();
  return `${url}?auth=${encodeURIComponent(token)}`;
}

async function fetchAllDocuments(): Promise<AktuDocument[]> {
  const url = await buildAuthedUrl(AKTU_NODE_PATH);
  const res = await fetch(url, { headers: { Accept: "application/json" } });
  if (!res.ok) {
    const message = await res.text();
    throw new Error(`Firebase read failed: HTTP ${res.status} ${res.statusText} - ${message}`);
  }
  const payload: unknown = await res.json();
  if (!payload || typeof payload !== "object") return [];
  return Object.entries(payload as Record<string, RawDocument>).map(([id, doc]) => ({
    id,
    ...doc,
  }));
}

async function fetchOneDocument(id: string): Promise<AktuDocument | null> {
  const url = await buildAuthedUrl(`${AKTU_NODE_PATH}/${id}`);
  const res = await fetch(url, { headers: { Accept: "application/json" } });
  if (!res.ok) {
    const message = await res.text();
    throw new Error(`Firebase read failed: HTTP ${res.status} ${res.statusText} - ${message}`);
  }
  const payload: unknown = await res.json();
  if (!payload || typeof payload !== "object") return null;
  return { id, ...(payload as RawDocument) };
}

// Backend calls (download/extract/summarize) are admin-gated FastAPI routes,
// separate from the direct Firebase REST reads above.
async function callBackend<T>(path: string, method: "GET" | "POST" | "DELETE" = "POST"): Promise<T> {
  if (!API_BASE_URL) {
    throw new Error("Missing VITE_AKTU_API_BASE_URL in .env");
  }
  const headers: Record<string, string> = { Accept: "application/json" };
  const user = auth.currentUser;
  if (user) {
    headers.Authorization = `Bearer ${await user.getIdToken()}`;
  }
  const res = await fetch(`${API_BASE_URL.replace(/\/+$/, "")}${path}`, { method, headers });
  if (!res.ok) {
    const message = await res.text();
    throw new Error(`Backend ${method} ${path} failed: HTTP ${res.status} - ${message}`);
  }
  return res.json() as Promise<T>;
}

function recencyTimestamp(doc: AktuDocument): number {
  return (
    Date.parse(doc.posted_on ?? "") ||
    Date.parse(doc.downloaded_at ?? "") ||
    Date.parse(doc.extracted_at ?? "") ||
    0
  );
}

function sortByMostRecent(docs: AktuDocument[]): AktuDocument[] {
  return [...docs].sort((a, b) => recencyTimestamp(b) - recencyTimestamp(a));
}

function formatDate(value?: string | null) {
  if (!value) return "-";
  const dt = new Date(value);
  if (Number.isNaN(dt.getTime())) return value;
  return dt.toLocaleString("en-IN", { dateStyle: "medium", timeStyle: "short" });
}

function Pill({ label, className }: { label: string; className: string }) {
  return (
    <span className={`inline-flex items-center rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${className}`}>
      {label}
    </span>
  );
}

const SUMMARY_STYLES: Record<AiSummaryStatus | "pending", string> = {
  ready: "border-emerald-200 bg-emerald-50 text-emerald-700",
  processing: "border-amber-200 bg-amber-50 text-amber-700",
  failed: "border-rose-200 bg-rose-50 text-rose-700",
  pending: "border-slate-200 bg-slate-100 text-slate-600",
};

function SummaryStatusPill({ summary }: { summary?: AiSummary }) {
  const status = summary?.status ?? "pending";
  const label = status === "pending" ? "No summary yet" : `Summary: ${status}`;
  return <Pill label={label} className={SUMMARY_STYLES[status]} />;
}

function NoticeCard({
  doc,
  onUpdated,
  onDeleted,
}: {
  doc: AktuDocument;
  onUpdated: (doc: AktuDocument) => void;
  onDeleted: (id: string) => void;
}) {
  const summary = doc.derived?.ai_summary;
  const heading = summary?.heading || doc.title || doc.filename || "Untitled notice";
  const ocrIncomplete = doc.status !== "completed";
  const [regenerating, setRegenerating] = useState<SummaryProvider | null>(null);
  const [regenError, setRegenError] = useState<string | null>(null);
  const [retrying, setRetrying] = useState(false);
  const [retryMessage, setRetryMessage] = useState<string | null>(null);
  const [retryError, setRetryError] = useState<string | null>(null);
  const [deleting, setDeleting] = useState(false);
  const [deleteError, setDeleteError] = useState<string | null>(null);

  const deleteNotice = useCallback(async () => {
    if (!window.confirm(`Permanently delete "${heading}"? This cannot be undone.`)) return;
    setDeleting(true);
    setDeleteError(null);
    try {
      await callBackend(`/aktu/dashboard/notices/${doc.id}`, "DELETE");
      onDeleted(doc.id);
    } catch (err) {
      setDeleteError(err instanceof Error ? err.message : "Failed to delete notice");
      setDeleting(false);
    }
  }, [doc.id, heading, onDeleted]);

  const regenerate = useCallback(
    async (provider: SummaryProvider) => {
      setRegenerating(provider);
      setRegenError(null);
      try {
        await callBackend(`/aktu/dashboard/summarize/${doc.id}/${provider}`, "POST");
        const fresh = await fetchOneDocument(doc.id);
        if (fresh) onUpdated(fresh);
      } catch (err) {
        setRegenError(err instanceof Error ? err.message : "Failed to generate summary");
      } finally {
        setRegenerating(null);
      }
    },
    [doc.id, onUpdated],
  );

  // Recovers a notice whose OCR never completed (crashed/killed mid-extraction,
  // or it has already fallen below the scrape's date boundary so the normal
  // sync cycle will never revisit it): re-downloads + re-extracts + summarizes
  // this one document server-side, independent of that boundary.
  const retryOcr = useCallback(async () => {
    setRetrying(true);
    setRetryError(null);
    setRetryMessage(null);
    try {
      const result = await callBackend<{ message: string }>(`/aktu/dashboard/notices/${doc.id}/retry`, "POST");
      setRetryMessage(result.message);
      const fresh = await fetchOneDocument(doc.id);
      if (fresh) onUpdated(fresh);
    } catch (err) {
      setRetryError(err instanceof Error ? err.message : "Failed to retry OCR extraction");
    } finally {
      setRetrying(false);
    }
  }, [doc.id, onUpdated]);

  return (
    <details className="rounded-[20px] border border-slate-200 bg-white shadow-sm">
      <summary className="cursor-pointer list-none px-5 py-4">
        <div className="flex flex-wrap items-center gap-2">
          {ocrIncomplete && (
            <Pill label={`OCR: ${doc.status ?? "unknown"}`} className="border-rose-200 bg-rose-50 text-rose-700" />
          )}
          <SummaryStatusPill summary={summary} />
          {summary?.category && (
            <Pill label={summary.category} className="border-indigo-200 bg-indigo-50 text-indigo-700" />
          )}
          {summary?.truncated && (
            <Pill label="Partial excerpt" className="border-amber-200 bg-amber-50 text-amber-700" />
          )}
        </div>

        <h3 className="mt-1.5 text-base font-bold text-slate-900">{heading}</h3>
        <p className="mt-1 text-sm text-slate-600">
          {summary?.summary || "Summary not generated yet for this notice."}
        </p>

        <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-slate-500">
          <span className="font-semibold text-slate-700">📅 Posted {formatDate(doc.posted_on)}</span>
          <span>
            {doc.ocr?.page_count ?? 0} page(s) · {(doc.ocr?.char_count ?? 0).toLocaleString()} chars
            {doc.ocr?.truncated && " (partial — large PDF)"}
          </span>
          {doc.pdf_url && (
            <a
              href={doc.pdf_url}
              target="_blank"
              rel="noreferrer"
              onClick={(e) => e.stopPropagation()}
              className="font-semibold text-blue-700 hover:underline"
            >
              View PDF ↗
            </a>
          )}
        </div>
      </summary>

      <div className="border-t border-slate-200 px-5 py-4">
        {ocrIncomplete && (
          <div className="mb-4 rounded-2xl border border-rose-200 bg-rose-50 p-3 text-sm text-rose-800">
            <div className="font-semibold">OCR text was never completed for this notice (status: {doc.status ?? "unknown"}).</div>
            <div className="mt-1 text-rose-700">
              This can happen if extraction crashed mid-run, or if the notice is now older than the
              scraper's sync boundary so the normal cycle won't pick it up again. Click retry to
              re-download and re-run OCR for just this document.
            </div>
            <button
              onClick={() => void retryOcr()}
              disabled={retrying}
              className="mt-2 rounded-lg border border-rose-300 bg-rose-100 px-3 py-1.5 text-xs font-semibold text-rose-800 transition hover:bg-rose-200 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {retrying ? "Retrying OCR extraction…" : "Retry OCR extraction"}
            </button>
            {retryMessage && <div className="mt-2 text-emerald-700">{retryMessage}</div>}
            {retryError && <div className="mt-2 text-rose-700">{retryError}</div>}
          </div>
        )}
        {summary && (
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="rounded-2xl bg-slate-50 p-3">
              <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Audience</div>
              <div className="mt-1 text-sm text-slate-900">{summary.audience || "-"}</div>
            </div>
            <div className="rounded-2xl bg-slate-50 p-3">
              <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Action required</div>
              <div className="mt-1 text-sm text-slate-900">{summary.action_required || "-"}</div>
            </div>
            {!!summary.important_dates?.length && (
              <div className="rounded-2xl bg-slate-50 p-3 sm:col-span-2">
                <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Important dates</div>
                <ul className="mt-1 list-inside list-disc text-sm text-slate-900">
                  {summary.important_dates.map((d, i) => <li key={i}>{d}</li>)}
                </ul>
              </div>
            )}
            {!!summary.key_points?.length && (
              <div className="rounded-2xl bg-slate-50 p-3 sm:col-span-2">
                <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Key points</div>
                <ul className="mt-1 list-inside list-disc text-sm text-slate-900">
                  {summary.key_points.map((k, i) => <li key={i}>{k}</li>)}
                </ul>
              </div>
            )}
            {summary.truncated && (
              <div className="rounded-2xl border border-amber-200 bg-amber-50 p-3 text-sm text-amber-800 sm:col-span-2">
                Only {summary.source_text_chars?.toLocaleString() ?? "part"} of the document was summarized
                (too long for a single pass) — open the original PDF for full details.
              </div>
            )}
            {summary.status === "failed" && summary.error && (
              <div className="rounded-2xl border border-rose-200 bg-rose-50 p-3 text-sm text-rose-700 sm:col-span-2">
                Summary failed: {summary.error}
              </div>
            )}
          </div>
        )}

        <div className="mt-4 flex flex-wrap items-center gap-2">
          <span className="text-xs font-semibold text-slate-500">
            {ocrIncomplete
              ? "Retry OCR above before summarizing:"
              : summary?.status === "ready" ? "Replace summary with:" : "Generate summary with:"}
          </span>
          <button
            onClick={() => void regenerate("gemini")}
            disabled={regenerating !== null || ocrIncomplete}
            className="rounded-lg border border-indigo-200 bg-indigo-50 px-3 py-1.5 text-xs font-semibold text-indigo-700 transition hover:bg-indigo-100 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {regenerating === "gemini" ? "Summarizing…" : "Gemini"}
          </button>
          <button
            onClick={() => void regenerate("openai")}
            disabled={regenerating !== null || ocrIncomplete}
            className="rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-1.5 text-xs font-semibold text-emerald-700 transition hover:bg-emerald-100 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {regenerating === "openai" ? "Summarizing…" : "OpenAI"}
          </button>
          {summary?.provider && (
            <span className="text-[11px] text-slate-400">
              current: {summary.provider}{summary.model ? ` (${summary.model})` : ""}
            </span>
          )}
        </div>
        {regenError && (
          <div className="mt-2 rounded-xl border border-rose-200 bg-rose-50 p-2 text-xs text-rose-700">
            {regenError}
          </div>
        )}

        <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="rounded-2xl bg-slate-50 p-3">
            <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Downloaded</div>
            <div className="mt-1 text-sm text-slate-900">{formatDate(doc.downloaded_at)}</div>
          </div>
          <div className="rounded-2xl bg-slate-50 p-3">
            <div className="text-[11px] font-semibold uppercase tracking-[0.14em] text-slate-500">Extracted</div>
            <div className="mt-1 text-sm text-slate-900">{formatDate(doc.extracted_at)}</div>
          </div>
        </div>

        {doc.ocr?.text && (
          <details className="mt-4 rounded-2xl border border-slate-200 bg-slate-50">
            <summary className="cursor-pointer list-none px-4 py-3 text-sm font-semibold text-slate-800">
              Raw OCR text
            </summary>
            <pre className="max-h-[320px] overflow-auto border-t border-slate-200 bg-slate-950 p-4 text-xs leading-6 text-slate-200">
              {doc.ocr.text}
            </pre>
          </details>
        )}

        <div className="mt-4 flex items-center justify-between border-t border-slate-100 pt-3">
          <button
            onClick={() => void deleteNotice()}
            disabled={deleting}
            className="rounded-lg border border-rose-200 bg-white px-3 py-1.5 text-xs font-semibold text-rose-700 transition hover:bg-rose-50 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {deleting ? "Deleting…" : "Delete notice"}
          </button>
          {deleteError && <div className="text-xs text-rose-700">{deleteError}</div>}
        </div>
      </div>
    </details>
  );
}

type StatusFilter = "all" | "failed" | "ready" | "processing";

const STATUS_FILTER_LABELS: Record<StatusFilter, string> = {
  all: "All",
  failed: "Failed",
  ready: "Completed",
  processing: "Processing",
};

export default function AktuNoticesDashboard() {
  const [authUser, setAuthUser] = useState<User | null>(auth.currentUser);
  const [docs, setDocs] = useState<AktuDocument[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [lastFetchedAt, setLastFetchedAt] = useState<number | null>(null);
  const [page, setPage] = useState(1);
  const [statusFilter, setStatusFilter] = useState<StatusFilter>("all");

  const [syncing, setSyncing] = useState(false);
  const [syncMessage, setSyncMessage] = useState<string | null>(null);
  const [syncError, setSyncError] = useState<string | null>(null);

  // Summarize-all-failed runs as a single backend call that retries every
  // failed notice strictly one at a time (see summarize_all_failed in
  // aktu_notice_service.py) -- the frontend never fires these concurrently
  // itself, since Pocket AI Server can't reliably handle parallel load.
  const [bulkRunning, setBulkRunning] = useState<SummaryProvider | null>(null);
  const [bulkResult, setBulkResult] = useState<string | null>(null);
  const [bulkError, setBulkError] = useState<string | null>(null);

  useEffect(() => onAuthStateChanged(auth, setAuthUser), []);

  const loadAll = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const all = await fetchAllDocuments();
      setDocs(sortByMostRecent(all));
      setLastFetchedAt(Date.now());
      setPage(1);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load documents");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  // One click: download new circulars -> OCR extract -> auto-summarize,
  // all run synchronously server-side. If there's nothing new, the backend
  // says so instead of touching anything.
  const checkLatest = useCallback(async () => {
    setSyncing(true);
    setSyncError(null);
    setSyncMessage(null);
    try {
      const result = await callBackend<SyncLatestResponse>("/aktu/dashboard/sync-latest", "POST");
      setSyncMessage(result.message);
      await loadAll();
    } catch (err) {
      setSyncError(err instanceof Error ? err.message : "Failed to check for latest notices");
    } finally {
      setSyncing(false);
    }
  }, [loadAll]);

  const handleDocUpdated = useCallback((updated: AktuDocument) => {
    setDocs((prev) => sortByMostRecent(prev.map((d) => (d.id === updated.id ? updated : d))));
  }, []);

  const handleDocDeleted = useCallback((id: string) => {
    setDocs((prev) => prev.filter((d) => d.id !== id));
  }, []);

  const statusCounts = useMemo(() => {
    const counts: Record<StatusFilter, number> = { all: docs.length, failed: 0, ready: 0, processing: 0 };
    for (const doc of docs) {
      const status = doc.derived?.ai_summary?.status;
      if (status === "failed" || status === "ready" || status === "processing") counts[status]++;
    }
    return counts;
  }, [docs]);

  const filteredDocs = useMemo(
    () => (statusFilter === "all" ? docs : docs.filter((doc) => doc.derived?.ai_summary?.status === statusFilter)),
    [docs, statusFilter],
  );

  // Changing the filter changes what "page 1" means, so land back on it.
  useEffect(() => {
    setPage(1);
  }, [statusFilter]);

  const totalPages = Math.max(1, Math.ceil(filteredDocs.length / PAGE_SIZE));
  useEffect(() => {
    if (page > totalPages) setPage(totalPages);
  }, [page, totalPages]);
  const pageDocs = useMemo(
    () => filteredDocs.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE),
    [filteredDocs, page],
  );

  const summarizeAllFailed = useCallback(
    async (provider: SummaryProvider) => {
      setBulkRunning(provider);
      setBulkError(null);
      setBulkResult(null);
      try {
        const result = await callBackend<{ attempted: number; succeeded: number; failed: number }>(
          `/aktu/dashboard/summarize-failed/${provider}`,
          "POST",
        );
        setBulkResult(
          result.attempted === 0
            ? "No failed notices to retry."
            : `Retried ${result.attempted} failed notice(s) one by one: ${result.succeeded} succeeded, ${result.failed} still failed.`,
        );
        await loadAll();
      } catch (err) {
        setBulkError(err instanceof Error ? err.message : "Failed to summarize all failed notices");
      } finally {
        setBulkRunning(null);
      }
    },
    [loadAll],
  );

  return (
    <div className="min-h-screen bg-[radial-gradient(circle_at_top_left,_rgba(59,130,246,0.08),_transparent_28%),linear-gradient(to_bottom,_#f8fafc,_#eef2ff)] px-4 py-8 sm:px-6 lg:px-8">
      <div className="mx-auto max-w-5xl">
        <div className="mb-6 flex flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="text-2xl font-bold text-slate-900">AKTU Notices</h1>
            <p className="mt-1 text-sm text-slate-500">
              {statusFilter === "all"
                ? `${docs.length} notice${docs.length === 1 ? "" : "s"}`
                : `${filteredDocs.length} of ${docs.length} notice${docs.length === 1 ? "" : "s"}`}
              {" "}· most recent first
              {filteredDocs.length > 0 && ` · page ${page} of ${totalPages}`}
              {lastFetchedAt && ` · refreshed ${formatDate(new Date(lastFetchedAt).toISOString())}`}
              {!authUser && " · signed out (ok only if Firebase rules allow public read on this path)"}
            </p>
          </div>
          <div className="flex items-center gap-2">
            <button
              onClick={() => void checkLatest()}
              disabled={syncing || loading}
              className="rounded-xl bg-indigo-600 px-4 py-2 text-sm font-semibold text-white transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {syncing ? "Checking latest…" : "Check latest notices"}
            </button>
            <button
              onClick={() => void loadAll()}
              disabled={loading}
              className="rounded-xl bg-slate-900 px-4 py-2 text-sm font-semibold text-white transition hover:bg-slate-800 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {loading ? "Refreshing..." : "Refresh"}
            </button>
          </div>
        </div>

        {syncMessage && (
          <div className="mb-4 rounded-2xl border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
            {syncMessage}
          </div>
        )}
        {syncError && (
          <div className="mb-4 rounded-2xl border border-rose-200 bg-rose-50 p-3 text-sm text-rose-700">
            {syncError}
          </div>
        )}
        {error && (
          <div className="mb-4 rounded-2xl border border-rose-200 bg-rose-50 p-3 text-sm text-rose-700">
            {error}
          </div>
        )}

        <div className="mb-4 flex flex-wrap items-center gap-2">
          {(Object.keys(STATUS_FILTER_LABELS) as StatusFilter[]).map((key) => (
            <button
              key={key}
              onClick={() => setStatusFilter(key)}
              className={`rounded-full border px-3.5 py-1.5 text-xs font-semibold transition ${
                statusFilter === key
                  ? "border-indigo-600 bg-indigo-600 text-white"
                  : "border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
              }`}
            >
              {STATUS_FILTER_LABELS[key]} ({statusCounts[key]})
            </button>
          ))}
        </div>

        {statusFilter === "failed" && statusCounts.failed > 0 && (
          <div className="mb-4 rounded-2xl border border-rose-200 bg-rose-50 p-3">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-xs font-semibold text-rose-800">
                Summarize all {statusCounts.failed} failed notice{statusCounts.failed === 1 ? "" : "s"} one by one:
              </span>
              <button
                onClick={() => void summarizeAllFailed("gemini")}
                disabled={bulkRunning !== null}
                className="rounded-lg border border-indigo-200 bg-indigo-50 px-3 py-1.5 text-xs font-semibold text-indigo-700 transition hover:bg-indigo-100 disabled:cursor-not-allowed disabled:opacity-60"
              >
                {bulkRunning === "gemini" ? "Summarizing all…" : "Gemini"}
              </button>
              <button
                onClick={() => void summarizeAllFailed("openai")}
                disabled={bulkRunning !== null}
                className="rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-1.5 text-xs font-semibold text-emerald-700 transition hover:bg-emerald-100 disabled:cursor-not-allowed disabled:opacity-60"
              >
                {bulkRunning === "openai" ? "Summarizing all…" : "OpenAI"}
              </button>
            </div>
            {bulkRunning && (
              <div className="mt-2 text-xs text-rose-700">
                Running sequentially on the backend, one notice at a time — this can take a while for many failures.
              </div>
            )}
            {bulkResult && <div className="mt-2 text-xs text-emerald-700">{bulkResult}</div>}
            {bulkError && <div className="mt-2 text-xs text-rose-700">{bulkError}</div>}
          </div>
        )}

        <div className="flex flex-col gap-3">
          {pageDocs.map((doc) => (
            <NoticeCard key={doc.id} doc={doc} onUpdated={handleDocUpdated} onDeleted={handleDocDeleted} />
          ))}
        </div>

        {!filteredDocs.length && !loading && !error && (
          <div className="rounded-2xl border border-slate-200 bg-white p-6 text-center text-sm text-slate-500">
            {docs.length === 0
              ? "No notices found in Firebase yet."
              : `No ${STATUS_FILTER_LABELS[statusFilter].toLowerCase()} notices.`}
          </div>
        )}

        {filteredDocs.length > PAGE_SIZE && (
          <div className="mt-6 flex justify-center">
            <Pagination
              current={page}
              pageSize={PAGE_SIZE}
              total={filteredDocs.length}
              onChange={(nextPage) => setPage(nextPage)}
              showSizeChanger={false}
            />
          </div>
        )}
      </div>
    </div>
  );
}
