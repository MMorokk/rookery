import { useEffect, useState, type FormEvent } from "react";
import { ApiClientError, type OperatorApiClient } from "../api/client";

const FORBIDDEN_URL_PARAMS = ["code", "token", "auth", "bearer", "secret", "key"];

function detectAndScrubUrlSecrets(): boolean {
  if (typeof window === "undefined") return false;
  const url = new URL(window.location.href);
  let found = false;

  for (const param of FORBIDDEN_URL_PARAMS) {
    if (url.searchParams.has(param)) {
      url.searchParams.delete(param);
      found = true;
    }
  }

  if (url.hash) {
    const hashParams = new URLSearchParams(url.hash.replace(/^#/, ""));
    for (const param of FORBIDDEN_URL_PARAMS) {
      if (hashParams.has(param)) {
        url.hash = "";
        found = true;
        break;
      }
    }
  }

  if (found && typeof window.history?.replaceState === "function") {
    const clean = `${url.pathname}${url.search}${url.hash}`;
    window.history.replaceState(null, "", clean);
  }
  return found;
}

export interface AuthBootstrapProps {
  client: OperatorApiClient;
  notice?: string | null;
  onAuthenticated: () => void;
}

/**
 * One-time operator authentication bootstrap screen (spec 6.4).
 *
 * Exchanges a short-lived single-use bootstrap code from `rookery dashboard --web`
 * via POST /v1/auth/bootstrap (JSON body) for an HttpOnly SameSite=Strict cookie.
 * Never reads or transmits secrets via URL query strings or fragments.
 */
export function AuthBootstrap({ client, notice, onAuthenticated }: AuthBootstrapProps) {
  const [code, setCode] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [urlSecretWarning, setUrlSecretWarning] = useState(false);

  useEffect(() => {
    if (detectAndScrubUrlSecrets()) {
      setUrlSecretWarning(true);
    }
  }, []);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmed = code.trim();
    if (!trimmed) {
      setError("Enter the single-use bootstrap code shown by `rookery dashboard --web`.");
      return;
    }
    setSubmitting(true);
    setError(null);
    // Clear the code from component state before awaiting network completion.
    setCode("");
    try {
      await client.bootstrap(trimmed);
      onAuthenticated();
    } catch (err) {
      if (err instanceof ApiClientError) {
        setError(err.message);
      } else {
        setError("Bootstrap exchange failed. Generate a fresh code and try again.");
      }
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="auth-shell">
      <section className="auth-card" aria-labelledby="auth-heading">
        <div className="auth-brand">
          <span className="brand-dot" aria-hidden="true" />
          <span className="brand-name">rookery</span>
          <span className="muted">operator dashboard</span>
        </div>
        <h1 id="auth-heading">One-time operator sign-in</h1>
        <p className="muted">
          Run <code>rookery dashboard --web</code> on this machine and paste the single-use
          bootstrap code below. Codes expire within 60 seconds and are exchanged via POST body for
          an <code>HttpOnly; SameSite=Strict</code> loopback session cookie.
        </p>

        {urlSecretWarning && (
          <div className="alert alert-danger" role="alert">
            Removed a credential parameter from the URL. Bootstrap codes and tokens are never
            accepted in query strings or URL fragments; paste the code into the form below.
          </div>
        )}

        {notice && (
          <div className="alert alert-warn" role="status">
            {notice}
          </div>
        )}

        {error && (
          <div className="alert alert-danger" role="alert">
            {error}
          </div>
        )}

        <form onSubmit={handleSubmit} className="stack" autoComplete="off">
          <label className="field">
            <span>Bootstrap code</span>
            <input
              type="password"
              name="bootstrap_code"
              value={code}
              onChange={(e) => setCode(e.target.value)}
              placeholder="Paste single-use code"
              autoComplete="one-time-code"
              spellCheck={false}
              disabled={submitting}
              aria-label="Bootstrap code"
            />
          </label>
          <button type="submit" className="btn btn-primary" disabled={submitting}>
            {submitting ? "Exchanging code..." : "Start operator session"}
          </button>
        </form>

        <div className="auth-footnote muted">
          Loopback-only API · No browser access to provider credentials or shell commands ·
          Untrusted agent output is always rendered as plain text.
        </div>
      </section>
    </main>
  );
}
