import "./style.css";

const app = document.querySelector<HTMLDivElement>("#app");

if (app) {
  app.innerHTML = `
    <main class="container">
      <header class="header">
        <div>
          <h1>Soundex</h1>
          <p class="subtitle">Open music metadata graph, external references &amp; audio fingerprints</p>
        </div>
        <nav class="nav">
          <a href="/docs" class="btn">API Docs (OpenAPI)</a>
        </nav>
      </header>

      <section class="card">
        <h2>Catalog Search</h2>
        <form id="search-form" class="search-row">
          <input id="search-input" type="search" placeholder="Search tracks, artists, albums, ISRCs..." required />
          <button type="submit">Search</button>
        </form>
        <div id="search-results" class="results"></div>
      </section>

      <section class="grid">
        <article class="card">
          <h3>Account &amp; API Tokens</h3>
          <p class="muted">OAuth login, API token management, and anonymous client claiming arrive in Milestone 2.</p>
        </article>
        <article class="card">
          <h3>Community Moderation</h3>
          <p class="muted">Pending &amp; disputed submissions queue for human arbitration arrives in Milestone 2.</p>
        </article>
      </section>
    </main>
  `;

  const form = document.querySelector<HTMLFormElement>("#search-form");
  const input = document.querySelector<HTMLInputElement>("#search-input");
  const results = document.querySelector<HTMLDivElement>("#search-results");

  form?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const q = input?.value.trim();
    if (!q || !results) return;
    results.innerHTML = `<p class="muted">Searching…</p>`;
    try {
      const res = await fetch(`/v1/search?q=${encodeURIComponent(q)}&limit=10`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = (await res.json()) as { hits: Array<{ title: string; artist?: string; entity_type: string }> };
      if (!data.hits.length) {
        results.innerHTML = `<p class="muted">No results indexed yet.</p>`;
        return;
      }
      results.innerHTML = data.hits
        .map(
          (hit) =>
            `<div class="hit"><strong>${hit.title}</strong> <span class="muted">${hit.artist ?? ""} · ${hit.entity_type}</span></div>`,
        )
        .join("");
    } catch (err) {
      results.innerHTML = `<p class="error">Search error: ${String(err)}</p>`;
    }
  });
}
