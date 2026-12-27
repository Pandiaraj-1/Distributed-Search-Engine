import { FormEvent, useEffect, useRef, useState } from "react";
import axios from "axios";
import "./searchModes.css";

interface Source {
  source_id: number;
  title: string;
  url: string;
  quote: string;
}

interface Answer {
  status: "answered" | "insufficient_evidence";
  answer: string;
  citations: Source[];
}

export function SearchModes({ ai, select }: { ai: boolean; select: (value: boolean) => void }) {
  return (
    <div className="search-modes" role="group" aria-label="Search mode">
      <button type="button" aria-pressed={!ai} onClick={() => select(false)}>Web Search</button>
      <button type="button" aria-pressed={ai} onClick={() => select(true)}>
        <span aria-hidden="true">✦ </span>AI Search
      </button>
    </div>
  );
}

// Accept only the public answer contract. Never render raw model or transport data.
function readAnswer(value: unknown): Answer {
  const invalid = new Error("Invalid answer");
  if (!value || typeof value !== "object") throw invalid;
  const data = value as Answer;
  if (!Array.isArray(data.citations)) throw invalid;
  if (data.status === "insufficient_evidence" && !data.citations.length) {
    return { status: data.status, citations: [], answer: "I couldn’t verify an answer from the indexed pages. Try a more specific question." };
  }
  if (data.status !== "answered" || typeof data.answer !== "string" ||
      !data.citations.length || data.citations.length > 6 || data.answer.length > 4096) throw invalid;
  const markers = data.answer.match(/\[\d+\]/g) || [];
  if (markers.length !== data.citations.length) throw invalid;
  const citations = data.citations.map((item, i) => {
    if (!item || item.source_id !== i + 1 || markers[i] !== `[${i + 1}]` ||
        typeof item.title !== "string" || !item.title.trim() ||
        typeof item.quote !== "string" || !item.quote.trim() || typeof item.url !== "string") throw invalid;
    const url = new URL(item.url);
    if (!["https:", "http:"].includes(url.protocol) || url.username || url.password) throw invalid;
    return { source_id: item.source_id, title: item.title, quote: item.quote, url: url.href };
  });
  return { status: data.status, answer: data.answer, citations };
}

function AnswerCard({ result, elapsed }: { result: Answer; elapsed: number }) {
  const answered = result.status === "answered";
  return (
    <article className="ai-answer" aria-label="AI response">
      <div className="ai-meta">
        <strong>{answered ? "Answered" : "Insufficient evidence"}</strong>
        <span>Semantic search</span><span>{elapsed.toFixed(1)} s</span>
      </div>
      <p>{result.answer.split(/(\[\d+\])/g).map((piece, i) => {
        const citation = result.citations.find(item => piece === `[${item.source_id}]`);
        return citation ? (
          <a key={i} className="ai-reference" aria-label={`Citation ${citation.source_id}: ${citation.title}`}
             href={citation.url} target="_blank" rel="noopener noreferrer">{piece}</a>
        ) : piece;
      })}</p>
      {answered && <>
        <h2>Sources</h2>
        <ol>{result.citations.map(item => (
          <li key={item.source_id}>
            <a href={item.url} target="_blank" rel="noopener noreferrer">
              {item.title} <span aria-hidden="true">↗</span>
            </a>
            <small>{new URL(item.url).hostname}</small>
            <blockquote>{item.quote}</blockquote>
          </li>
        ))}</ol>
      </>}
    </article>
  );
}

function messageFor(error: unknown): string {
  if (!axios.isAxiosError(error)) return "The answer or its sources could not be verified. Try again.";
  const status = error.response?.status;
  if (status === 401 || status === 403) return "Check your AI access token and try again.";
  if (status === 429) return "Too many questions. Wait a minute and try again.";
  if (status === 504 || error.code === "ECONNABORTED") return "The answer took too long. Try again.";
  if (status === 422) return "Check your question and try again.";
  return "AI Search is unavailable. Try again or switch to Web Search.";
}

export default function AiSearch({ token, setToken }: { token: string; setToken: (token: string) => void }) {
  const [question, setQuestion] = useState("");
  const [result, setResult] = useState<Answer | null>(null);
  const [error, setError] = useState("");
  const [elapsed, setElapsed] = useState(0);
  const [busy, setBusy] = useState(false);
  const [showToken, setShowToken] = useState(!token);
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (busy || !question.trim() || !token.trim()) return;
    const controller = new AbortController();
    request.current = controller;
    setBusy(true);
    setError("");
    setResult(null);
    setShowToken(false);
    const start = performance.now();
    try {
      const response = await axios.post<unknown>("http://127.0.0.1:8001/api/ai/ask",
        { question: question.trim(), top_k: 2 },
        { signal: controller.signal, timeout: 130000, headers: { Authorization: "Bearer " + token.trim() } });
      if (!controller.signal.aborted) {
        setResult(readAnswer(response.data));
        setElapsed((performance.now() - start) / 1000);
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(messageFor(err));
        if (axios.isAxiosError(err) && [401, 403].includes(err.response?.status || 0)) setShowToken(true);
      }
    } finally {
      if (request.current === controller) setBusy(false);
    }
  }

  return (
    <section className="ai-panel" aria-label="AI Search">
      <form onSubmit={submit}>
        <div className="ai-bar">
          <span aria-hidden="true">✦</span>
          <input aria-label="Question" placeholder="Ask a question" autoFocus
            maxLength={512} required value={question} disabled={busy}
            onChange={e => { setQuestion(e.target.value); setResult(null); setError(""); }} />
          {busy ? <button key="cancel" type="button" onClick={event => {
            event.preventDefault();
            request.current?.abort(); request.current = null; setBusy(false);
          }}>Cancel</button> : (
            <button key="submit" disabled={!question.trim() || !token.trim()} type="submit">{error ? "Retry" : "Ask AI"}</button>
          )}
        </div>
        {showToken ? (
          <div className="ai-access">
            <label>AI access token
              <input type="password" value={token} autoComplete="off" spellCheck={false}
                onChange={e => setToken(e.target.value)} placeholder="Paste your SearchX token" />
            </label>
            <small>Use SEARCHX_AI_TOKEN from your local .env. Cleared on refresh.</small>
          </div>
        ) : !busy && <button type="button" className="ai-clear" onClick={() => {
          setToken(""); setShowToken(true); setResult(null); setError("");
        }}>Clear access token</button>}
      </form>
      {busy && <div className="ai-loading" role="status">Searching indexed pages for an answer…</div>}
      {error && <p className="search-error" role="alert">{error}</p>}
      <div aria-live="polite">{result && <AnswerCard result={result} elapsed={elapsed} />}</div>
    </section>
  );
}
