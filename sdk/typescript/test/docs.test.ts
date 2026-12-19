import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { fake, openaiReply } from "./agent-helpers.ts";

const run = promisify(execFile);
const PACKAGE_ROOT = fileURLToPath(new URL("..", import.meta.url));
const REPO_ROOT = join(PACKAGE_ROOT, "..", "..");
const DOCS = join(REPO_ROOT, "docs");
const COMPOSITION = join(DOCS, "composition.md");
const TSC = join(PACKAGE_ROOT, "node_modules", ".bin", "tsc");
const TYPE_CHECK_TIMEOUT_MS = 120_000;
const FENCE = /^```(\w*)\n(.*?)^```$/gms;
const EXAMPLE_MAX_LINES = 20;
const EXAMPLE_RUN_TIMEOUT_MS = 60_000;
const QUESTION = "Who wrote the first program?";
const FACT = "Ada Lovelace, in 1843.";
const ANSWER = "Ada Lovelace wrote it.";

function docFiles(): string[] {
  const pages = readdirSync(DOCS)
    .filter((name) => name.endsWith(".md"))
    .sort()
    .map((name) => join(DOCS, name));
  return [join(REPO_ROOT, "README.md"), join(REPO_ROOT, "sdk/python/README.md"), join(PACKAGE_ROOT, "README.md"), ...pages];
}

function tsSamples(text: string): string[] {
  return [...text.matchAll(FENCE)].filter(([, language]) => language === "ts").map(([, , body]) => body);
}

function firstTsBlock(path: string): string {
  const [first] = tsSamples(readFileSync(path, "utf8"));
  assert.ok(first !== undefined, `${path} has no ts block`);
  return first;
}

test("doc samples type-check", () => {
  const samples = docFiles().flatMap((path) => tsSamples(readFileSync(path, "utf8")));
  assert.ok(samples.length > 0);
  const directory = mkdtempSync(join(PACKAGE_ROOT, ".doc-samples-"));
  try {
    const files = samples.map((source, index) => {
      const file = `sample-${index}.ts`;
      writeFileSync(join(directory, file), source);
      return file;
    });
    writeFileSync(
      join(directory, "tsconfig.json"),
      JSON.stringify({
        extends: "../tsconfig.json",
        compilerOptions: {
          paths: { "hawser-agents": ["../src/index.ts"] },
          noUnusedLocals: false,
          noUnusedParameters: false,
        },
        include: [],
        files,
      }),
    );

    const checked = spawnSync(TSC, ["-p", join(directory, "tsconfig.json"), "--noEmit"], {
      cwd: directory,
      encoding: "utf8",
      timeout: TYPE_CHECK_TIMEOUT_MS,
    });

    assert.equal(checked.status, 0, `${checked.stdout}${checked.stderr}`);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("composition example fits the line limit", () => {
  const source = firstTsBlock(COMPOSITION);

  assert.ok(source.split("\n").filter((line) => line.trim() !== "").length <= EXAMPLE_MAX_LINES);
});

test("composition example runs against the fake provider", async (t) => {
  const source = firstTsBlock(COMPOSITION);
  const provider = await fake(t, {
    replies: [
      openaiReply({ calls: [{ name: "researcher", arguments: { input: QUESTION } }] }),
      openaiReply({ text: FACT }),
      openaiReply({ text: ANSWER }),
    ],
  });
  const directory = mkdtempSync(join(PACKAGE_ROOT, ".doc-example-"));
  try {
    const file = join(directory, "example.ts");
    writeFileSync(file, source.replace('"hawser-agents"', '"../dist/index.js"'));

    const { stdout } = await run(process.execPath, [file], {
      cwd: directory,
      timeout: EXAMPLE_RUN_TIMEOUT_MS,
      env: { ...process.env, OPENAI_API_KEY: "sk-docs-example", OPENAI_BASE_URL: provider.url },
    });

    assert.equal(stdout, `${ANSWER}\n[ 'researcher' ]\n`);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
