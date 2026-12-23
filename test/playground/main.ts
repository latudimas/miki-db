import { Cause, Effect, Exit } from "effect";
import type { QueryResult } from "../../src/query/executor";
import type { RowRecord, SqlValue } from "../../src/schema/types";
import {
  makeWorkerClient,
  type WorkerDatabaseClient,
} from "../../src/storage/worker-client";

const PRESETS: Record<string, string> = {
  create:
    "CREATE TABLE products (id TEXT PRIMARY KEY, sku TEXT NOT NULL INDEX, category TEXT NOT NULL INDEX, price_cents INTEGER NOT NULL, active BOOLEAN NOT NULL);",
  insert: [
    "INSERT INTO products (id, sku, category, price_cents, active) VALUES ('p1', 'LATTE', 'coffee', 45000, 1);",
    "INSERT INTO products (id, sku, category, price_cents, active) VALUES ('p2', 'MOCHA', 'coffee', 52000, 1);",
    "INSERT INTO products (id, sku, category, price_cents, active) VALUES ('p3', 'MATCHA', 'tea', 48000, 1);",
  ].join("\n"),
  select:
    "SELECT id, sku, price_cents, active FROM products WHERE category = 'coffee' AND price_cents >= 40000 ORDER BY price_cents DESC LIMIT 10;",
  update: "UPDATE products SET price_cents = 49000 WHERE sku = 'LATTE';",
  delete: "DELETE FROM products WHERE id = 'p3';",
};

const getElement = <T extends HTMLElement>(id: string): T => {
  const el = document.getElementById(id);
  if (el === null) {
    throw new Error(`Missing DOM element #${id}`);
  }
  return el as T;
};

const walFileInput = getElement<HTMLInputElement>("wal-file");
const openButton = getElement<HTMLButtonElement>("btn-open");
const closeButton = getElement<HTMLButtonElement>("btn-close");
const runButton = getElement<HTMLButtonElement>("btn-run");
const clearButton = getElement<HTMLButtonElement>("btn-clear");
const sqlInput = getElement<HTMLTextAreaElement>("sql-input");
const connBadge = getElement<HTMLSpanElement>("conn-badge");
const statSize = getElement<HTMLDivElement>("stat-size");
const statTxs = getElement<HTMLDivElement>("stat-txs");
const statTrunc = getElement<HTMLDivElement>("stat-trunc");
const statTables = getElement<HTMLDivElement>("stat-tables");
const metaBadge = getElement<HTMLSpanElement>("meta-badge");
const outputStatus = getElement<HTMLDivElement>("output-status");
const outputTable = getElement<HTMLDivElement>("output-table");
const historyList = getElement<HTMLDivElement>("history-list");

let client: WorkerDatabaseClient | null = null;
const queryHistory: Array<string> = [];

const splitSqlStatements = (input: string): ReadonlyArray<string> => {
  const statements: Array<string> = [];
  let current = "";
  let inString = false;

  for (let index = 0; index < input.length; index += 1) {
    const char = input[index]!;
    if (char === "'") {
      current += char;
      if (inString && input[index + 1] === "'") {
        current += "'";
        index += 1;
      } else {
        inString = !inString;
      }
      continue;
    }
    if (char === ";" && !inString) {
      const trimmed = current.trim();
      if (trimmed.length > 0) {
        statements.push(trimmed);
      }
      current = "";
      continue;
    }
    current += char;
  }

  const tail = current.trim();
  if (tail.length > 0) {
    statements.push(tail);
  }
  return statements;
};

const formatSqlValue = (value: SqlValue): string => {
  if (value === null) {
    return "NULL";
  }
  if (typeof value === "bigint") {
    return `${value.toString()}n`;
  }
  if (value instanceof Uint8Array) {
    return `X'${Array.from(value)
      .map((byte) => byte.toString(16).padStart(2, "0"))
      .join("")}'`;
  }
  return String(value);
};

const renderRowsTable = (rows: ReadonlyArray<RowRecord>): void => {
  outputTable.innerHTML = "";
  if (rows.length === 0) {
    return;
  }

  const columns = Object.keys(rows[0]!);
  const table = document.createElement("table");
  const thead = document.createElement("thead");
  const headerRow = document.createElement("tr");

  for (const col of columns) {
    const th = document.createElement("th");
    th.textContent = col;
    headerRow.appendChild(th);
  }
  thead.appendChild(headerRow);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  for (const row of rows) {
    const tr = document.createElement("tr");
    for (const col of columns) {
      const td = document.createElement("td");
      td.textContent = formatSqlValue(row[col] ?? null);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
  outputTable.appendChild(table);
};

const showSuccess = (message: string, meta?: string): void => {
  outputStatus.className = "status-ok";
  outputStatus.textContent = message;
  if (meta !== undefined) {
    metaBadge.style.display = "inline-block";
    metaBadge.textContent = meta;
  } else {
    metaBadge.style.display = "none";
  }
};

const showError = (cause: Cause.Cause<unknown>): void => {
  outputTable.innerHTML = "";
  metaBadge.style.display = "none";
  outputStatus.className = "status-err";

  const first = cause.reasons[0];
  if (first !== undefined && first._tag === "Fail") {
    const err = first.error as {
      readonly errorTag?: string;
      readonly message?: string;
    };
    outputStatus.textContent = `${err.errorTag ?? "Error"}: ${err.message ?? String(err)}`;
    return;
  }
  outputStatus.textContent = Cause.pretty(cause);
};

const pushHistory = (sql: string): void => {
  const normalized = sql.trim();
  if (normalized.length === 0) {
    return;
  }
  if (queryHistory[0] !== normalized) {
    queryHistory.unshift(normalized);
    if (queryHistory.length > 10) {
      queryHistory.pop();
    }
  }
  historyList.innerHTML = "";
  for (const item of queryHistory) {
    const btn = document.createElement("button");
    btn.className = "history-item";
    btn.textContent = item.replace(/\s+/g, " ");
    btn.addEventListener("click", () => {
      sqlInput.value = item;
    });
    historyList.appendChild(btn);
  }
};

const refreshStats = async (): Promise<void> => {
  if (client === null) {
    connBadge.textContent = "disconnected";
    statSize.textContent = "0 B";
    statTables.textContent = "-";
    return;
  }

  const exit = await Effect.runPromiseExit(
    Effect.all({
      size: client.storageSize(),
      tables: client.listTables(),
    }),
  );

  if (Exit.isSuccess(exit)) {
    statSize.textContent = `${exit.value.size} B`;
    const userTables = exit.value.tables
      .map((table) => table.name)
      .filter((name) => !name.startsWith("_"));
    statTables.textContent =
      userTables.length > 0 ? userTables.join(", ") : "(none)";
  }
};

const renderQueryResult = (result: QueryResult, elapsedMs: number): void => {
  const timing = `${elapsedMs.toFixed(1)} ms`;
  switch (result.kind) {
    case "CREATE_TABLE":
      outputTable.innerHTML = "";
      showSuccess(`Created table '${result.schema.name}'`, timing);
      break;
    case "DROP_TABLE":
      outputTable.innerHTML = "";
      showSuccess(
        result.dropped
          ? `Dropped table '${result.table}'`
          : `Table '${result.table}' did not exist`,
        timing,
      );
      break;
    case "CREATE_INDEX":
      outputTable.innerHTML = "";
      showSuccess(
        `Created ${result.index.unique ? "unique " : ""}index '${result.index.name}' on '${result.table}' (${result.index.columns.join(", ")})`,
        timing,
      );
      break;
    case "DROP_INDEX":
      outputTable.innerHTML = "";
      showSuccess(`Dropped index '${result.indexName}'`, timing);
      break;
    case "INSERT":
      renderRowsTable([result.row]);
      showSuccess("Inserted 1 row", timing);
      break;
    case "UPDATE":
      renderRowsTable(result.rows);
      showSuccess(`Updated ${result.affectedCount} row(s)`, timing);
      break;
    case "DELETE":
      renderRowsTable(result.rows);
      showSuccess(`Deleted ${result.affectedCount} row(s)`, timing);
      break;
    case "SELECT": {
      renderRowsTable(result.rows);
      const indexInfo =
        result.usedIndex !== null ? `index: ${result.usedIndex}` : "full scan";
      showSuccess(
        `Returned ${result.rows.length} row(s)`,
        `${indexInfo} · ${timing}`,
      );
      break;
    }
    case "EXPLAIN": {
      const p = result.plan;
      renderRowsTable([
        {
          table: p.table,
          scan_type: p.scanType,
          used_index: p.usedIndex ?? null,
          order_satisfied: p.orderSatisfiedByIndex ? 1 : 0,
          reverse: p.reverse ? 1 : 0,
          limit_pushdown: p.limitPushdown !== null ? BigInt(p.limitPushdown) : null,
        },
      ]);
      showSuccess(`Planned query on '${p.table}'`, `${p.scanType} · ${timing}`);
      break;
    }
  }
};

const openDatabase = async (): Promise<void> => {
  const fileName = walFileInput.value.trim() || "playground.wal";
  if (client !== null) {
    await Effect.runPromiseExit(client.close());
    client.terminate();
    client = null;
  }

  connBadge.textContent = "opening...";
  const worker = new Worker(
    new URL("../../src/storage/worker-entry.ts", import.meta.url),
    { type: "module" },
  );
  const nextClient = makeWorkerClient(worker);
  const exit = await Effect.runPromiseExit(nextClient.open({ fileName }));

  if (Exit.isFailure(exit)) {
    nextClient.terminate();
    connBadge.textContent = "error";
    showError(exit.cause);
    return;
  }

  client = nextClient;
  connBadge.textContent = `open (${fileName})`;
  statTxs.textContent = String(exit.value.recoveryReport.committedTransactions);
  statTrunc.textContent = `${exit.value.recoveryReport.truncatedBytes} B`;
  await refreshStats();
  showSuccess(
    `Opened '${fileName}' via OPFS SyncAccessHandle`,
    `replayed ${exit.value.recoveryReport.committedTransactions} tx(s)`,
  );
};

const closeDatabase = async (): Promise<void> => {
  if (client === null) {
    return;
  }
  await Effect.runPromiseExit(client.close());
  client.terminate();
  client = null;
  connBadge.textContent = "disconnected";
  statTables.textContent = "-";
  outputTable.innerHTML = "";
  showSuccess("Closed OPFS handle and released Web Lock");
};

const runCurrentSql = async (): Promise<void> => {
  if (client === null) {
    await openDatabase();
    if (client === null) {
      return;
    }
  }

  const rawSql = sqlInput.value;
  const statements = splitSqlStatements(rawSql);
  if (statements.length === 0) {
    return;
  }

  pushHistory(rawSql);
  const startedAt = performance.now();
  let lastResult: QueryResult | null = null;

  for (const statement of statements) {
    const exit = await Effect.runPromiseExit(client.executeSql(statement));
    if (Exit.isFailure(exit)) {
      showError(exit.cause);
      await refreshStats();
      return;
    }
    lastResult = exit.value;
  }

  const elapsedMs = performance.now() - startedAt;
  if (lastResult !== null) {
    renderQueryResult(lastResult, elapsedMs);
  }
  await refreshStats();
};

openButton.addEventListener("click", () => {
  void openDatabase();
});

closeButton.addEventListener("click", () => {
  void closeDatabase();
});

runButton.addEventListener("click", () => {
  void runCurrentSql();
});

clearButton.addEventListener("click", () => {
  sqlInput.value = "";
  outputTable.innerHTML = "";
  outputStatus.textContent = "";
  metaBadge.style.display = "none";
});

sqlInput.addEventListener("keydown", (event) => {
  if ((event.metaKey || event.ctrlKey) && event.key === "Enter") {
    event.preventDefault();
    void runCurrentSql();
  }
});

for (const button of document.querySelectorAll<HTMLButtonElement>(
  "button.preset",
)) {
  button.addEventListener("click", () => {
    const key = button.dataset.preset;
    if (key !== undefined && PRESETS[key] !== undefined) {
      sqlInput.value = PRESETS[key];
    }
  });
}

sqlInput.value = PRESETS.create!;
void openDatabase();
