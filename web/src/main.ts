import "./style.css";

type Account = {
  id: string;
  provider: string;
  username: string;
  trust_tier: number;
  accepted_count: number;
  rejected_count: number;
};

type ApiClient = {
  id: string;
  label: string | null;
  is_anonymous: boolean;
  revoked_at: string | null;
  created_at: string;
};

type Submission = {
  id: string;
  kind: string;
  target_track_id: string | null;
  payload: Record<string, unknown>;
  status: string;
  endorsement_count: number;
  approve_votes: number;
  reject_votes: number;
};

type CatalogStats = {
  artists: number;
  albums: number;
  tracks: number;
  external_refs: number;
};

const TIER_NAMES = ["Tier 0 (New)", "Tier 1 (Standard)", "Tier 2 (Trusted)", "Tier 3 (Maintainer)"];

let currentAccount: Account | null = null;
let authConfig = { github_enabled: false, dev_auth_enabled: false };
let stats: CatalogStats | null = null;
let activeTab: "search" | "submit" | "moderation" | "account" = "search";

const app = document.querySelector<HTMLDivElement>("#app")!;

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    credentials: "include",
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
    ...init,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
    throw new Error(err.error || `HTTP ${res.status}`);
  }
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

async function loadAuth() {
  authConfig = await fetchJson<{ github_enabled: boolean; dev_auth_enabled: boolean }>("/v1/auth/config").catch(() => ({
    github_enabled: false,
    dev_auth_enabled: false,
  }));
  currentAccount = await fetchJson<{ account: Account }>("/v1/auth/me")
    .then((r) => r.account)
    .catch(() => null);
}

async function loadStats() {
  stats = await fetchJson<CatalogStats>("/v1/stats").catch(() => null);
}

function renderStatsBar() {
  if (!stats) return "";
  const total = stats.artists + stats.albums + stats.tracks;
  return `
    <section class="stats-bar">
      <div class="stat"><strong>${total.toLocaleString()}</strong><span>Total items</span></div>
      <div class="stat"><strong>${stats.tracks.toLocaleString()}</strong><span>Tracks</span></div>
      <div class="stat"><strong>${stats.albums.toLocaleString()}</strong><span>Albums</span></div>
      <div class="stat"><strong>${stats.artists.toLocaleString()}</strong><span>Artists</span></div>
      <div class="stat"><strong>${stats.external_refs.toLocaleString()}</strong><span>External links</span></div>
    </section>
  `;
}

function renderShell() {
  app.innerHTML = `
    <main class="container">
      <header class="header">
        <div>
          <h1>Soundex</h1>
          <p class="subtitle">Open music metadata graph, external references &amp; audio fingerprints</p>
        </div>
        <nav class="nav">
          <button class="tab ${activeTab === "search" ? "active" : ""}" data-tab="search">Search</button>
          <button class="tab ${activeTab === "submit" ? "active" : ""}" data-tab="submit">Submit</button>
          <button class="tab ${activeTab === "moderation" ? "active" : ""}" data-tab="moderation">Moderation</button>
          <button class="tab ${activeTab === "account" ? "active" : ""}" data-tab="account">
            ${currentAccount ? `@${currentAccount.username}` : "Account"}
          </button>
          <a href="/docs" class="btn-outline">API Docs</a>
        </nav>
      </header>
      ${renderStatsBar()}
      <div id="view"></div>
    </main>
  `;

  app.querySelectorAll<HTMLButtonElement>("[data-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      activeTab = btn.dataset.tab as typeof activeTab;
      renderShell();
      void renderView();
    });
  });
}

async function renderView() {
  const view = document.querySelector<HTMLDivElement>("#view")!;
  if (activeTab === "search") return renderSearch(view);
  if (activeTab === "submit") return renderSubmit(view);
  if (activeTab === "moderation") return renderModeration(view);
  return renderAccount(view);
}

function renderSearch(view: HTMLDivElement) {
  view.innerHTML = `
    <section class="card">
      <h2>Catalog Search</h2>
      <form id="search-form" class="search-row">
        <input id="search-input" type="search" placeholder="Search tracks, artists, albums, ISRCs..." required />
        <select id="search-type">
          <option value="all">All</option>
          <option value="track">Tracks</option>
          <option value="album">Albums</option>
          <option value="artist">Artists</option>
        </select>
        <button type="submit">Search</button>
      </form>
      <div id="search-results" class="results"></div>
    </section>
  `;

  const form = document.querySelector<HTMLFormElement>("#search-form")!;
  const input = document.querySelector<HTMLInputElement>("#search-input")!;
  const typeSel = document.querySelector<HTMLSelectElement>("#search-type")!;
  const results = document.querySelector<HTMLDivElement>("#search-results")!;

  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    results.innerHTML = `<p class="muted">Searching…</p>`;
    try {
      const data = await fetchJson<{ hits: Array<{ id: string; title: string; artist?: string; entity_type: string }> }>(
        `/v1/search?q=${encodeURIComponent(input.value.trim())}&type=${encodeURIComponent(typeSel.value)}&limit=15`,
      );
      if (!data.hits.length) {
        results.innerHTML = `<p class="muted">No results found.</p>`;
        return;
      }
      results.innerHTML = data.hits
        .map(
          (hit) =>
            `<div class="hit">
              <div><strong>${hit.title}</strong> <span class="badge">${hit.entity_type}</span></div>
              <div class="muted small">${hit.artist ?? ""} · <code>${hit.id}</code></div>
            </div>`,
        )
        .join("");
    } catch (err) {
      results.innerHTML = `<p class="error">${String(err)}</p>`;
    }
  });
}

function renderSubmit(view: HTMLDivElement) {
  view.innerHTML = `
    <section class="grid">
      <article class="card">
        <h3>Submit New Track (e.g. SoundCloud)</h3>
        <form id="track-form" class="stack">
          <input name="title" placeholder="Track title" required />
          <input name="artist_name" placeholder="Artist name" required />
          <input name="url" placeholder="https://soundcloud.com/artist/track" required />
          <input name="duration_ms" type="number" placeholder="Duration (ms, optional)" />
          <button type="submit">Submit Track</button>
          <div id="track-msg" class="small"></div>
        </form>
      </article>
      <article class="card">
        <h3>Attach External Link</h3>
        <form id="ref-form" class="stack">
          <input name="track_id" placeholder="Soundex Track UUID" required />
          <input name="url" placeholder="https://open.spotify.com/track/... or YouTube URL" required />
          <button type="submit">Submit Link</button>
          <div id="ref-msg" class="small"></div>
        </form>
      </article>
    </section>
  `;

  document.querySelector<HTMLFormElement>("#track-form")!.addEventListener("submit", async (e) => {
    e.preventDefault();
    const fd = new FormData(e.currentTarget as HTMLFormElement);
    const msg = document.querySelector<HTMLDivElement>("#track-msg")!;
    try {
      const dur = fd.get("duration_ms")?.toString().trim();
      const res = await fetchJson<{ submission_id: string; status: string }>("/v1/submissions", {
        method: "POST",
        body: JSON.stringify({
          kind: "track_create",
          title: fd.get("title"),
          artist_name: fd.get("artist_name"),
          url: fd.get("url"),
          duration_ms: dur ? Number(dur) : null,
        }),
      });
      msg.innerHTML = `<span class="ok">Submitted (${res.status}) · ${res.submission_id}</span>`;
    } catch (err) {
      msg.innerHTML = `<span class="error">${String(err)}</span>`;
    }
  });

  document.querySelector<HTMLFormElement>("#ref-form")!.addEventListener("submit", async (e) => {
    e.preventDefault();
    const fd = new FormData(e.currentTarget as HTMLFormElement);
    const msg = document.querySelector<HTMLDivElement>("#ref-msg")!;
    try {
      const res = await fetchJson<{ submission_id: string; status: string }>("/v1/submissions", {
        method: "POST",
        body: JSON.stringify({
          kind: "external_ref",
          track_id: fd.get("track_id"),
          url: fd.get("url"),
        }),
      });
      msg.innerHTML = `<span class="ok">Submitted (${res.status}) · ${res.submission_id}</span>`;
    } catch (err) {
      msg.innerHTML = `<span class="error">${String(err)}</span>`;
    }
  });
}

async function renderModeration(view: HTMLDivElement) {
  view.innerHTML = `<section class="card"><h2>Submissions Queue</h2><div id="mod-list" class="results"><p class="muted">Loading…</p></div></section>`;
  const list = document.querySelector<HTMLDivElement>("#mod-list")!;
  try {
    const data = await fetchJson<{ submissions: Submission[] }>("/v1/submissions?limit=30");
    if (!data.submissions.length) {
      list.innerHTML = `<p class="muted">No submissions yet.</p>`;
      return;
    }
    list.innerHTML = data.submissions
      .map(
        (s) => `
        <div class="hit">
          <div class="row-between">
            <div><strong>${s.kind}</strong> <span class="badge">${s.status}</span></div>
            <div class="muted small">${s.endorsement_count} endorsements · +${s.approve_votes} / -${s.reject_votes}</div>
          </div>
          <pre class="payload">${JSON.stringify(s.payload, null, 2)}</pre>
          ${
            currentAccount && (s.status === "pending" || s.status === "disputed")
              ? `<div class="actions">
                   <button class="btn-sm" data-vote="approve" data-id="${s.id}">Approve</button>
                   <button class="btn-sm btn-danger" data-vote="reject" data-id="${s.id}">Reject</button>
                 </div>`
              : ""
          }
        </div>`,
      )
      .join("");

    list.querySelectorAll<HTMLButtonElement>("[data-vote]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        await fetchJson(`/v1/submissions/${btn.dataset.id}/vote`, {
          method: "POST",
          body: JSON.stringify({ choice: btn.dataset.vote }),
        });
        await renderModeration(view);
      });
    });
  } catch (err) {
    list.innerHTML = `<p class="error">${String(err)}</p>`;
  }
}

async function renderAccount(view: HTMLDivElement) {
  if (!currentAccount) {
    view.innerHTML = `
      <section class="card stack">
        <h2>Sign in</h2>
        <p class="muted">Sign in to manage API tokens, claim anonymous instances, and vote on submissions.</p>
        ${
          authConfig.github_enabled
            ? `<a href="/v1/auth/github" class="btn">Sign in with GitHub</a>`
            : `<p class="muted small">GitHub OAuth is not configured (set GITHUB_CLIENT_ID &amp; GITHUB_CLIENT_SECRET).</p>`
        }
        ${
          authConfig.dev_auth_enabled
            ? `<form id="dev-login" class="search-row">
                 <input name="username" placeholder="Dev username" required />
                 <button type="submit">Dev Login</button>
               </form>`
            : ""
        }
      </section>
    `;
    document.querySelector<HTMLFormElement>("#dev-login")?.addEventListener("submit", async (e) => {
      e.preventDefault();
      const fd = new FormData(e.currentTarget as HTMLFormElement);
      await fetchJson("/v1/auth/dev-login", {
        method: "POST",
        body: JSON.stringify({ username: fd.get("username") }),
      });
      await loadAuth();
      renderShell();
      await renderView();
    });
    return;
  }

  const tokens = await fetchJson<{ tokens: ApiClient[] }>("/v1/tokens")
    .then((r) => r.tokens)
    .catch(() => []);

  view.innerHTML = `
    <section class="stack">
      <article class="card row-between">
        <div>
          <h2>@${currentAccount.username}</h2>
          <p class="muted">${TIER_NAMES[currentAccount.trust_tier] ?? "Tier 0"} · ${currentAccount.accepted_count} accepted · ${currentAccount.rejected_count} rejected</p>
        </div>
        <button id="logout-btn" class="btn-outline">Sign out</button>
      </article>

      <article class="card stack">
        <h3>API Tokens</h3>
        <form id="new-token-form" class="search-row">
          <input name="label" placeholder="Token label (e.g. Soundome Home)" />
          <button type="submit">Create Token</button>
        </form>
        <div id="created-token"></div>
        <div class="results">
          ${tokens
            .map(
              (t) => `<div class="hit row-between">
                <div><strong>${t.label ?? "Unnamed"}</strong> <span class="muted small">${t.revoked_at ? "revoked" : "active"}</span></div>
                ${!t.revoked_at ? `<button class="btn-sm btn-danger" data-revoke="${t.id}">Revoke</button>` : ""}
              </div>`,
            )
            .join("")}
        </div>
      </article>

      <article class="card stack">
        <h3>Claim Anonymous Instance</h3>
        <form id="claim-form" class="search-row">
          <input name="claim_code" placeholder="SDX-XXXXXXXX" required />
          <button type="submit">Claim</button>
        </form>
        <div id="claim-msg" class="small"></div>
      </article>
    </section>
  `;

  document.querySelector("#logout-btn")!.addEventListener("click", async () => {
    await fetchJson("/v1/auth/logout", { method: "POST" });
    currentAccount = null;
    renderShell();
    await renderView();
  });

  document.querySelector("#new-token-form")!.addEventListener("submit", async (e) => {
    e.preventDefault();
    const fd = new FormData(e.currentTarget as HTMLFormElement);
    const res = await fetchJson<{ token: string }>("/v1/tokens", {
      method: "POST",
      body: JSON.stringify({ label: fd.get("label") || null }),
    });
    document.querySelector("#created-token")!.innerHTML =
      `<p class="ok small">Copy now (shown once): <code>${res.token}</code></p>`;
  });

  view.querySelectorAll<HTMLButtonElement>("[data-revoke]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      await fetchJson(`/v1/tokens/${btn.dataset.revoke}`, { method: "DELETE" });
      await renderAccount(view);
    });
  });

  document.querySelector("#claim-form")!.addEventListener("submit", async (e) => {
    e.preventDefault();
    const fd = new FormData(e.currentTarget as HTMLFormElement);
    const msg = document.querySelector("#claim-msg")!;
    try {
      await fetchJson("/v1/clients/claim", {
        method: "POST",
        body: JSON.stringify({ claim_code: fd.get("claim_code") }),
      });
      msg.innerHTML = `<span class="ok">Anonymous client claimed!</span>`;
    } catch (err) {
      msg.innerHTML = `<span class="error">${String(err)}</span>`;
    }
  });
}

void (async () => {
  await Promise.all([loadAuth(), loadStats()]);
  renderShell();
  await renderView();
})();
