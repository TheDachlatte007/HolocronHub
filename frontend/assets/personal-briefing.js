(() => {
  let token = "";
  let generation = 0;
  let settingsChecked = false;
  let pendingSave = false;
  const zone = "Europe/Berlin";
  const dayFormat = new Intl.DateTimeFormat("en-CA", {
    timeZone: zone, year: "numeric", month: "2-digit", day: "2-digit",
  });
  const timeFormat = new Intl.DateTimeFormat("en-GB", {
    timeZone: zone, hour: "2-digit", minute: "2-digit",
  });
  const dateFormat = new Intl.DateTimeFormat("en-GB", {
    timeZone: zone, day: "numeric", month: "short",
  });

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function instant(value) {
    if (!value || !value.includes("T")) return null;
    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }

  function day(value) {
    const parsed = value instanceof Date ? value : instant(value);
    if (!parsed) return value;
    const parts = Object.fromEntries(dayFormat.formatToParts(parsed).map(part => [part.type, part.value]));
    return `${parts.year}-${parts.month}-${parts.day}`;
  }

  function stamp(value) {
    const parsed = instant(value);
    return parsed ? `${dateFormat.format(parsed)} · ${timeFormat.format(parsed)}` : value || "Unavailable";
  }

  function eventTime(event) {
    if (event.all_day) return "All day";
    const start = instant(event.start);
    return start ? timeFormat.format(start) : "Time unavailable";
  }

  function detail(label, nodes) {
    const wrapper = element("details");
    wrapper.append(element("summary", label), ...nodes);
    return wrapper;
  }

  function list(items, label, description) {
    const wrapper = element("ul", null, "briefing-list");
    for (const item of items) {
      const row = element("li");
      row.append(element("strong", label(item)));
      const context = description(item);
      if (context) row.append(element("small", context, "muted"));
      wrapper.append(row);
    }
    return wrapper;
  }

  function storyList(items) {
    return items.map(item => {
      const article = element("article", null, "briefing-story");
      article.append(element("small", item.topic, "muted"), element("h4", item.title));
      if (item.summary) article.append(element("p", item.summary));
      if (item.url && /^https?:\/\//i.test(item.url)) {
        const link = element("a", item.source || "Original source");
        link.href = item.url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        article.append(link);
      }
      return article;
    });
  }

  function render(root, edition) {
    const now = new Date();
    const today = day(now);
    const editionIsToday = day(edition.generated_at) === today;
    root.append(element("p", `Edition updated ${stamp(edition.generated_at)}${editionIsToday ? "" : " · previous edition"}`, "muted"));
    const glance = element("div", null, "briefing-glance");
    const upcoming = edition.events.find(event => !event.all_day && instant(event.end || event.start) >= now);
    const due = edition.reminders.filter(task => task.due && day(task.due) <= today);
    const next = editionIsToday
      ? upcoming ? `${eventTime(upcoming)} · ${upcoming.title}` : "No timed events left in this edition"
      : "See saved agenda";
    const tasks = edition.sources["Nextcloud Tasks"];
    const reminderCount = tasks.checked
      ? `${due.length} today or overdue${tasks.status === "ok" ? "" : " · last available"}`
      : "Source unavailable";
    for (const [title, value] of [
      ["Next appointment", next],
      ["Reminders due", reminderCount],
      ["Schedule changes", String(edition.changes.length)],
    ]) {
      const card = element("div");
      card.append(element("small", title, "muted"), element("strong", value));
      glance.append(card);
    }
    root.append(glance);
    if (edition.changes.length) {
      root.append(detail("Schedule changes", [
        list(edition.changes, item => `${item.kind} · ${item.event.title}`, item => eventTime(item.event)),
      ]));
    }
    root.append(detail(`Agenda (${edition.events.length})`, edition.events.length ? [
      list(edition.events, item => `${eventTime(item)} · ${item.title}`,
        item => [item.location, item.calendar].filter(Boolean).join(" · ")),
    ] : [element("p", "No events in the saved edition.")]));
    const reminders = [...edition.reminders].sort((a, b) =>
      (a.due || "9999").localeCompare(b.due || "9999") || a.title.localeCompare(b.title));
    root.append(detail(`Open reminders (${reminders.length})`, reminders.length ? [
      list(reminders, item => item.title, item => item.due ? `Due ${stamp(item.due)}` : "No due date"),
    ] : [element("p", "No open reminders in the saved edition.")]));
    const pending = edition.study.pending;
    root.append(detail(pending == null ? "Study" : `Study · ${pending} awaiting selection`, [
      edition.study.materials.length
        ? list(edition.study.materials, item => item.title, item => item.module)
        : element("p", pending == null ? "Study status is unavailable." : "No material titles in the saved edition."),
    ]));
    root.append(element("h4", "Worth a look", "briefing-stories-title"));
    if (edition.editorial.generated_at) {
      root.append(element("p", `Editorial edition ${stamp(edition.editorial.generated_at)}`, "muted"));
    }
    if (edition.editorial.failed_source_count) {
      root.append(element("p", `${edition.editorial.failed_source_count} editorial sources were unavailable.`, "muted"));
    }
    root.append(...storyList(edition.editorial.morning));
    if (edition.editorial.later.length) root.append(detail("Read later", storyList(edition.editorial.later)));
    const sourceRows = Object.entries(edition.sources);
    root.append(detail("Source status", [
      list(sourceRows, ([name]) => name, ([name, source]) => {
        const checked = instant(source.checked);
        if (!checked) return "Unavailable";
        const limit = name === "ILIAS" ? 90 : 45;
        const label = source.status !== "ok" ? "Unavailable · last success"
          : now - checked > limit * 60000 ? "Stale · last success" : "Checked";
        return `${label} ${stamp(source.checked)}`;
      }),
    ]));
  }

  function unlock(root, api, invalid) {
    const form = element("form", null, "row");
    const input = element("input");
    input.type = "password";
    input.placeholder = "Briefing access token";
    input.setAttribute("aria-label", "Briefing access token");
    input.required = true;
    const rememberLabel = element("label");
    rememberLabel.style.display = "flex";
    rememberLabel.style.alignItems = "center";
    rememberLabel.style.gap = "6px";
    rememberLabel.style.cursor = "pointer";
    const remember = element("input");
    remember.type = "checkbox";
    remember.checked = true;
    rememberLabel.append(remember, "Save in Settings");
    const button = element("button", "Unlock", "primary");
    form.append(input, rememberLabel, button);
    form.addEventListener("submit", event => {
      event.preventDefault();
      token = input.value.trim();
      pendingSave = remember.checked;
      if (token) void load(api);
    });
    root.append(element("p", invalid ? "That access token was rejected." : "Unlock to see your personal edition.", "muted"), form);
  }

  async function load(api) {
    const id = ++generation;
    const section = document.getElementById("personal-briefing");
    if (!section) return;
    const root = document.getElementById("personal-briefing-content");
    try {
      if (!token) {
        token = String(window.getSavedPersonalBriefingToken?.() || "").trim();
        if (!token && !settingsChecked) {
          settingsChecked = true;
          try {
            const settingsResp = await fetch(`${api}/settings`, { cache: "no-store" });
            if (id !== generation) return;
            if (settingsResp.ok) {
              const settingsData = await settingsResp.json();
              if (id !== generation) return;
              token = String(settingsData?.feed?.briefing_access_token || "").trim();
            }
          } catch {
            if (id !== generation) return;
          }
        }
      }
      const headers = token ? { Authorization: `Bearer ${token}` } : {};
      const response = await fetch(`${api}/briefing/latest`, { headers, cache: "no-store" });
      if (id !== generation) return;
      section.hidden = response.status === 404;
      root.replaceChildren();
      if (response.status === 404) return;
      if (response.status === 401) {
        const invalid = Boolean(token);
        pendingSave = false;
        token = "";
        unlock(root, api, invalid);
        return;
      }
      if (!response.ok) throw new Error("Briefing unavailable");
      const edition = await response.json();
      if (id !== generation) return;
      if (pendingSave && token) {
        pendingSave = false;
        const persist = window.savePersonalBriefingToken
          ? window.savePersonalBriefingToken(token)
          : fetch(`${api}/settings`, {
              method: "PATCH",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ feed: { briefing_access_token: token } }),
            });
        void Promise.resolve(persist).catch(() => {});
      }
      render(root, edition);
    } catch {
      if (id !== generation) return;
      section.hidden = false;
      root.replaceChildren(element("p", "The saved personal edition is unavailable. Refresh to try again.", "muted"));
    }
  }

  window.setPersonalBriefingToken = value => {
    token = String(value || "").trim();
    settingsChecked = true;
  };
  window.loadPersonalBriefing = load;
})();
