const hoursUntilStale = 36;
const labels = {
  pass: "Passed", fail: "Failed", blocked: "Blocked by credits",
  skipped: "Skipped", incomplete: "Incomplete",
};
const diagnostics = {
  "airflow-startup": "Airflow did not start or load the Dag",
  "airflow-runtime": "Airflow did not complete the run",
  configuration: "Runner configuration is invalid",
  "credit-check": "The credit check failed",
  "credit-thresholds": "Credit thresholds are invalid",
  "dag-failed": "The smoke Dag failed",
  "dag-timeout": "The smoke Dag timed out",
  "deferral-or-task-check": "A required check did not pass",
  "workflow-failure": "The workflow did not return a result",
};
const checkNames = {
  convert: "Convert and save", extract: "Extract", segment: "Segment", pipeline: "Run saved pipeline",
  verify: "Validate results", defer_resume: "Defer and resume",
};
const byId = (id) => document.getElementById(id);
const utc = (timestamp) => new Date(timestamp).toISOString().replace("T", " ").replace(".000Z", "Z");
const duration = (seconds) => seconds == null ? "—" : `${seconds} s`;

function versions(run) {
  return [
    ["Airflow", "apache-airflow"],
    ["provider", "apache-airflow-providers-datalab"],
    ["SDK", "datalab-python-sdk"],
  ].map(([label, name]) => `${label} ${run.versions[name] ?? "unavailable"}`).join(" · ");
}

function runLink(run) {
  const url = document.createElement("a");
  url.href = run.url;
  url.textContent = utc(run.timestamp);
  return url;
}

function row(table, cells) {
  const row = byId(table).insertRow();
  for (const item of cells) {
    const cell = row.insertCell();
    if (typeof item === "string") cell.textContent = item;
    else cell.append(item);
  }
}

function renderCurrent(current) {
  const stale = Date.now() - Date.parse(current.timestamp) >= hoursUntilStale * 60 * 60 * 1000;
  byId("current").dataset.state = stale ? "stale" : current.status;
  byId("current").replaceChildren(
    stale ? `Stale · Last attempt ${labels[current.status].toLowerCase()} · ` : `${labels[current.status]} · `,
    runLink(current),
  );
  if (diagnostics[current.diagnostic]) byId("current").append(` · ${diagnostics[current.diagnostic]}`);
  return stale;
}

async function render() {
  const response = await fetch("history.json", { cache: "no-store" });
  if (!response.ok) throw new Error("History unavailable");
  const history = await response.json();
  const current = history.recent[0];
  if (history.last_pass) byId("last-pass").append("Last successful run: ", runLink(history.last_pass));
  else byId("last-pass").textContent = "No successful run recorded.";
  if (!current) {
    byId("current").textContent = "No attempt recorded.";
    return;
  }
  if (!renderCurrent(current)) {
    const staleAt = Date.parse(current.timestamp) + hoursUntilStale * 60 * 60 * 1000;
    setTimeout(() => renderCurrent(current), Math.max(0, staleAt - Date.now()));
  }
  byId("latest").hidden = false;
  byId("versions").textContent = versions(current);
  for (const [name, label] of Object.entries(checkNames)) {
    const check = current.checks[name];
    row("checks", [label, check ? labels[check.status] : "Not run", duration(check?.seconds)]);
  }
  const cutoff = Date.now() - 7 * 24 * 60 * 60 * 1000;
  for (const run of history.recent.filter((run) => Date.parse(run.timestamp) > cutoff)) {
    row("recent", [runLink(run), labels[run.status], versions(run), duration(run.seconds)]);
  }
}

render().catch(() => {
  byId("current").dataset.state = "fail";
  byId("current").textContent = "Status is unavailable.";
});
