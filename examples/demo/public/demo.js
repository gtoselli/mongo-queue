const USE_CASES = {
  confirm: {
    service: "Email provider",
    code: `await session.withTransaction(async () => {
  await orders.insertOne(order, { session });
  await queue.enqueue(
    "emails",
    { name: "sendOrderConfirmation", payload: order },
    { session },
  );
});

// in the worker
queue.work("emails", async (job) => {
  await sendEmail(job.payload, { idempotencyKey: job.id });
}).start();`,
  },
  rollback: {
    service: "Email provider",
    code: `await session.withTransaction(async () => {
  await orders.insertOne(order, { session });
  await queue.enqueue(
    "emails",
    { name: "sendOrderConfirmation", payload: order },
    { session },
  );
  throw new Error("The payment was refused");
});

// The order and its job were never saved:
// nobody gets an email for an order that does not exist.`,
  },
  outage: {
    service: "Email provider",
    code: `await session.withTransaction(async () => {
  await orders.insertOne(order, { session });
  await queue.enqueue(
    "emails",
    { name: "sendOrderConfirmation", payload: order },
    { session },
  );
});

// in the worker: when sendEmail throws, the job is tried
// again, later and later. The order is already safe.
queue.work("emails", async (job) => {
  await sendEmail(job.payload, { idempotencyKey: job.id });
}).start();`,
  },
  webhook: {
    service: "Payment provider",
    incoming: true,
    code: `await queue.enqueue(
  "credits",
  {
    name: "addCredits",
    payload: { customer: 42, credits: 10 },
    idempotencyKey: event.id,
  },
  { session },
);
// first time:  { enqueued: 1, duplicates: 0 }
// second time: { enqueued: 0, duplicates: 1 }

// in the worker, inside a transaction:
// a second job would add 10 more credits
await customers.updateOne(
  { customer },
  { $inc: { credits: 10 } },
  { session },
);
await markAsCompleted(session);`,
  },
  reminder: {
    service: "Email provider",
    action: "pay",
    code: `await invoices.insertOne(invoice, { session });
await queue.enqueue(
  "reminders",
  {
    name: "sendInvoiceReminder",
    payload: { invoice: 42 },
    startAfter: inAWeek,
  },
  { session },
);

// in the worker
const invoice = await invoices.findOne(job.payload);
if (invoice.paid) return;
await sendEmail(invoice);`,
  },
  bulk: {
    action: "retry",
    code: `await queue.enqueue("products", jobs, { session, groupId });

// the UI asks how it is going
await queue.countGroupJobs(groupId);

// and what went wrong
queue.getGroupJobs(groupId, { status: "failed" });

// in the worker
queue.work("products", async (job) => {
  const { product, price } = job.payload;
  await products.updateOne({ product }, { $set: { price } });
}, { batchSize: 8, concurrency: 8 }).start();`,
  },
};

const $ = (selector) => document.querySelector(selector);
const buttons = [...document.querySelectorAll("button[data-action]")];
const mongo = $(".mongo");
const calm = matchMedia("(prefers-reduced-motion: reduce)");

let visitId;
let useCase;
let clockSkew = 0;
let snapshot = { jobs: [], records: [] };
let uncommitted;
let selected;
let picked = false;
let steps = Promise.resolve();
let run = 0;

for (const button of buttons) button.addEventListener("click", () => act(button.dataset.action));
setInterval(render, 250);
connect();

function connect() {
  enable(false);
  const events = new EventSource("/events");
  events.addEventListener("message", ({ data }) => receive(JSON.parse(data)));
  events.addEventListener("error", () => {
    enable(false);
    $("#message").textContent =
      events.readyState === EventSource.CLOSED
        ? "The demo is full or not available: try again in a few minutes."
        : "Connection lost: connecting again…";
  });
}

function receive(event) {
  if (event.now) clockSkew = event.now - Date.now();
  if (event.visitId) {
    ({ visitId } = event);
    reset();
    $("#message").textContent = "Pick a use case above.";
    enable(true);
  }
  if (event.start) {
    reset(event.start.useCase);
    $("#collection").textContent = event.start.collection;
  }
  if (event.transaction) showTransaction(event.transaction);
  if (event.snapshot) {
    ({ snapshot } = event);
    // Until the visitor picks one, a job that met an error has more to tell.
    if (!picked) selected = (snapshot.jobs.find(({ failures }) => failures) ?? snapshot.jobs[0])?._id;
  }
  if (event.step) {
    const startedIn = run;
    steps = steps.then(() => (startedIn === run ? play(event.step) : undefined));
  }
  render();
}

function reset(name) {
  run++;
  useCase = USE_CASES[name];
  snapshot = { jobs: [], records: [] };
  uncommitted = undefined;
  selected = undefined;
  picked = false;
  mongo.className = "mongo";
  $("#transaction").hidden = true;
  $("#steps").replaceChildren();
  $("#message").textContent = "";
  $("#code").textContent = useCase?.code ?? "Pick a use case first.";
  $("#service").textContent = useCase?.service ?? "Email provider";
  const service = $('[data-part="service"]');
  service.hidden = Boolean(useCase && !useCase.service);
  // The service that calls the app comes before it, the one that the worker calls comes last.
  const stage = $(".stage");
  stage.classList.toggle("incoming", Boolean(useCase?.incoming));
  if (useCase?.incoming) stage.prepend(service);
  else stage.append(service);
  for (const button of buttons) button.setAttribute("aria-pressed", String(button.dataset.action === name));
}

async function act(name) {
  enable(false);
  try {
    const response = await fetch(`/visits/${visitId}/${name}`, { method: "POST" });
    if (!response.ok) throw new Error((await response.json()).error);
  } catch (error) {
    $("#message").textContent = error.message;
  }
  enable(true);
}

async function play({ from, to, text, tone = "" }) {
  const item = document.createElement("li");
  item.textContent = text;
  item.className = tone;
  $("#steps").append(item);
  const [start, end] = [from, to].map((name) => $(`[data-part="${name}"]`));
  start.classList.add("active");
  if (from !== to && !calm.matches) await sail(start, end);
  start.classList.remove("active");
  end.classList.add(tone || "active");
  setTimeout(() => end.classList.remove(tone || "active"), 900);
}

async function sail(start, end) {
  const boat = new Image();
  boat.src = "/boat.svg";
  boat.alt = "";
  boat.className = "boat";
  document.body.append(boat);
  const frames = [start, end].map((part) => {
    const { left, top, width, height } = part.getBoundingClientRect();
    return { left: `${left + width / 2}px`, top: `${top + height / 2}px` };
  });
  await boat.animate(frames, { duration: 550, easing: "ease-in-out", fill: "forwards" }).finished;
  boat.remove();
}

function showTransaction({ state, record, job }) {
  mongo.className = `mongo ${state}`;
  $("#transaction").hidden = false;
  $("#transaction").textContent = { open: "transaction open", committed: "COMMIT", aborted: "ABORT" }[state];
  uncommitted = state === "open" ? { record, job } : undefined;
  if (state === "open") return;
  const endedIn = run;
  setTimeout(() => {
    if (endedIn !== run) return;
    mongo.className = "mongo";
    $("#transaction").hidden = true;
  }, 2000);
}

function render() {
  const { jobs, records, counts } = snapshot;
  const failed = jobs.some(({ status }) => status === "failed");
  $('[data-action="pay"]').hidden =
    useCase?.action !== "pay" || !records.some(({ paid }) => paid === false) || jobs[0]?.status !== "pending";
  $('[data-action="retry"]').hidden = useCase?.action !== "retry" || !failed || jobs.some(isActive);

  fill(
    $("#records"),
    records.map((record) => ({ text: describe(record), status: record.paid || record.credits || record.price === 22 ? "completed" : "" })),
  );
  fill(
    $("#jobs"),
    jobs.map((job) => ({ text: job.name, detail: stateOf(job), status: job.status, id: job._id })),
  );
  const running = jobs.filter(({ status }) => status === "running");
  fill(
    $("#running"),
    running.map((job) => ({ text: jobs.length > 6 ? describe(job.payload) : job.name, status: "running" })),
    8,
  );
  if (uncommitted) {
    $("#records").append(row({ text: describe(uncommitted.record), detail: "not committed yet", status: "uncommitted" }));
    $("#jobs").append(row({ text: uncommitted.job.name, detail: "not committed yet", status: "uncommitted" }));
  }

  showGroup(jobs, counts);
  showJob(jobs.find(({ _id }) => _id === selected));
}

function showGroup(jobs, counts) {
  $("#group").hidden = !counts;
  $("#job-hint").hidden = !counts;
  if (!counts) return;
  const isFinished = counts.pending + counts.running === 0;
  $("#group-id").textContent = jobs[0]?.groupId ?? "";
  $("#group-status").textContent = isFinished ? "finished" : "running";
  $("#group-status").className = `badge ${isFinished ? "" : "running"}`;
  const statuses = ["completed", "failed", "running", "pending"];
  $("#counts").textContent = statuses.map((status) => `${counts[status]} ${status}`).join(", ");
  $("#meter").replaceChildren(
    ...statuses.map((status) => {
      const part = create("span", status);
      part.style.flexGrow = counts[status];
      return part;
    }),
  );
  const failed = jobs.filter(({ status }) => status === "failed");
  fill(
    $("#failed"),
    failed.map((job) => ({ text: describe(job.payload), detail: job.latestFailureReason, status: "failed", id: job._id })),
  );
}

function showJob(job) {
  const card = $("#job");
  const life = job ? lifeOf(job) : [];
  const key = JSON.stringify([job, life, Boolean(useCase)]);
  if (card.dataset.key === key) return;
  card.dataset.key = key;
  if (!job) {
    card.replaceChildren(useCase ? "There are no jobs in the collection." : "Pick a use case first.");
    return;
  }
  const facts = [describe(job.payload), job.idempotencyKey && `key: ${job.idempotencyKey}`, job.groupId && `group: ${job.groupId}`];
  card.replaceChildren(
    create("p", "title", create("strong", "", job.name), create("span", `badge ${job.status}`, job.status)),
    create("p", "facts", ...facts.filter(Boolean).map((fact) => create("span", "", fact))),
    create("ol", "life", ...life.map(moment)),
  );
}

// What happened to the job, from the dates that mongo-queue keeps in its document.
function lifeOf({ status, attempts, enqueuedAt, startAfter, finishedAt, failures = [], manualRetries = [] }) {
  const past = [
    { at: enqueuedAt, text: "Enqueued" },
    ...failures.map(({ attempt, failedAt, reason }) => ({
      at: failedAt,
      text: `Attempt ${attempt} failed`,
      detail: reason,
      status: "failed",
    })),
    ...manualRetries.map((at) => ({ at, text: "Retried by hand" })),
  ].toSorted((a, b) => Date.parse(a.at) - Date.parse(b.at));
  const since = (at) => (Date.parse(at) - Date.parse(enqueuedAt)) / 1000;
  const life = past.map(({ at, ...rest }) => ({ ...rest, time: `${since(at).toFixed(1)}s` }));

  if (status === "completed") life.push({ text: `Attempt ${attempts} completed`, time: `${since(finishedAt).toFixed(1)}s`, status });
  if (status === "failed") life.push({ text: "No attempts left", detail: "It stays here until someone retries it", status });
  if (status === "running") life.push({ text: `Attempt ${attempts} is running`, time: "now", status });
  if (status === "pending") {
    const from = Date.parse(past.at(-1).at);
    const wait = Date.parse(startAfter) - from;
    const left = Date.parse(startAfter) - Date.now() - clockSkew;
    const isWaiting = wait > 0 && left > 0;
    const text = isWaiting ? `Attempt ${attempts + 1} in ${Math.ceil(left / 1000)}s` : "Waiting for the worker";
    life.push({ text, time: "next", status, ...(isWaiting && { progress: Math.round((1 - left / wait) * 100) }) });
  }
  return life;
}

function moment({ text, detail, time = "", status = "", progress }) {
  const item = create("li", status, create("span", "", text), create("time", "", time));
  if (detail) item.append(create("small", "", detail));
  if (progress !== undefined) {
    const bar = create("progress", "");
    Object.assign(bar, { max: 100, value: progress });
    bar.setAttribute("aria-label", "Time until the next attempt");
    item.append(bar);
  }
  return item;
}

function create(tag, className, ...children) {
  const element = document.createElement(tag);
  element.className = className;
  element.append(...children);
  return element;
}

// Rebuilt only when something changed, so that a click or the focus is not lost.
function fill(container, items, most = 6) {
  const key = JSON.stringify([items, selected, Boolean(uncommitted)]);
  if (container.dataset.key === key && !uncommitted) return;
  const focused = container.contains(document.activeElement) ? document.activeElement.dataset.id : undefined;
  container.dataset.key = key;
  container.classList.toggle("many", items.length > most);
  container.replaceChildren(...items.map(items.length > most ? cell : row));
  if (focused) container.querySelector(`[data-id="${focused}"]`)?.focus();
}

function row({ text, detail, status, id }) {
  const element = selectable(id);
  element.className = `row ${status} ${id && id === selected ? "selected" : ""}`;
  element.append(text);
  if (detail) {
    const small = document.createElement("small");
    small.textContent = detail;
    element.append(small);
  }
  return element;
}

function cell({ text, detail = "", status, id }) {
  const element = selectable(id);
  element.className = `cell ${status} ${id && id === selected ? "selected" : ""}`;
  element.title = `${text} ${detail}`;
  if (id) element.setAttribute("aria-label", element.title);
  return element;
}

function selectable(id) {
  if (!id) return document.createElement("div");
  const button = document.createElement("button");
  button.dataset.id = id;
  button.addEventListener("click", () => {
    selected = id;
    picked = true;
    render();
  });
  return button;
}

function stateOf({ status, attempts, startAfter }) {
  if (status !== "pending") return `${status}, attempt ${attempts}`;
  const seconds = Math.ceil((Date.parse(startAfter) - Date.now() - clockSkew) / 1000);
  const wait = seconds > 0 ? `, starts in ${seconds}s` : "";
  return attempts > 0 ? `pending, ${attempts} failed${wait}` : `pending${wait}`;
}

function describe(value) {
  return Object.entries(value)
    .map(([name, content]) => `${name}: ${content}`)
    .join(", ");
}

function isActive({ status }) {
  return status === "pending" || status === "running";
}

function enable(enabled) {
  for (const button of buttons) button.disabled = !enabled;
}
