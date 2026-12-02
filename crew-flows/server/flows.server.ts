import { existsSync, lstatSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { z } from "zod";
import type { Brief, Flow, FlowList, Stage } from "../shared/flows.shared";
import { git } from "./git.server";
import { readRoleDefaults, type RoleDefaults, stageSetup } from "./role-stages.server";

const REPO_DIR = ".agents/crew-flows";
const MANIFEST = `${REPO_DIR}/crew-flows.json`;
const MAIN = "origin/main";
const SKILL_PREFIX = "skill:";

// The defaults loop.py's load() applies, so a stage shows what the engine will actually run.
export const manifestSchema = z.object({
  name: z.string().default("crew-flows"),
  model: z.string().default("opus"),
  thinking: z.string().default("medium"),
  max_rounds: z.number().default(3),
  stall_seconds: z.number().default(420),
  stages: z.array(z.object({
    id: z.string(),
    brief: z.string().optional(),
    role: z.string().optional(),
    reviews: z.string().optional(),
    persist: z.boolean().optional(),
    always: z.boolean().default(false),
    model: z.string().optional(),
    thinking: z.string().optional(),
    owner_approves: z.boolean().default(false),
    asks: z.string().optional(),
  }).refine((stage) => stage.brief === undefined || stage.role === undefined, {
    message: "a stage names both a role and a brief; a brief replaces the role",
  })).min(1),
  queue: z.object({
    repo: z.string(),
    labels: z.array(z.string()).default([]),
    exclude_labels: z.array(z.string()).default([]),
    order: z.string().optional(),
    max_tickets: z.number().optional(),
  }).optional(),
});

export type Manifest = z.infer<typeof manifestSchema>;
export type ManifestStage = Manifest["stages"][number];

export interface FlowSources {
  roots: string[];
  repoDirs: string[];
  skillDir: string;
}

export function summariseBrief(ref: string, text: string): Brief {
  const plain = (line: string) => line.replace(/[`*]/g, "").trim();
  const outcome = /\*\*Outcome[^*]*:\*\*\s*(.+)/.exec(text)?.[1]
    ?? text.split("\n").find((line) => line.trim() && !line.startsWith("#"))
    ?? "";
  const checks = [...text.matchAll(/^- \*\*(.+?)\*\*/gm)].map((match) => match[1]);
  return { ref, words: text.split(/\s+/).filter(Boolean).length, outcome: plain(outcome), checks };
}

function githubRepo(url: string): string | null {
  return /github\.com[:/]([^/]+\/[^/]+?)(?:\.git)?$/.exec(url.trim())?.[1] ?? null;
}

async function gitRepos(root: string): Promise<string[]> {
  const entries = await readdir(root, { withFileTypes: true });
  return entries.filter((e) => e.isDirectory()).sort((a, b) => a.name.localeCompare(b.name))
    .map((entry) => join(root, entry.name))
    .filter((dir) => existsSync(join(dir, ".git")));
}

interface FlowFiles {
  where: string;
  has(path: string): boolean;
  read(path: string): Promise<string>;
}

// origin/main wins, so a stale checkout does not hide a loop. A repo whose team must not see the
// flow keeps it untracked in the checkout instead, often as a symlink to the owner's own copy.
async function flowFiles(dir: string): Promise<FlowFiles | null> {
  if ((await git(dir, ["for-each-ref", `refs/remotes/${MAIN}`])).trim()) {
    const onMain = new Set((await git(dir, ["ls-tree", "-r", "--name-only", MAIN, "--", REPO_DIR])).split("\n"));
    if (onMain.has(MANIFEST)) {
      return { where: `on ${MAIN}`, has: (path) => onMain.has(path), read: (path) => git(dir, ["show", `${MAIN}:${path}`]) };
    }
  }
  if (!existsSync(join(dir, MANIFEST))) {
    if (lstatSync(join(dir, REPO_DIR), { throwIfNoEntry: false })?.isSymbolicLink()) {
      throw new Error(`${REPO_DIR} links to a folder that does not exist`);
    }
    return null;
  }
  if ((await git(dir, ["ls-files", "--", MANIFEST])).trim()) return null;
  return { where: "in this checkout", has: (path) => existsSync(join(dir, path)), read: (path) => readFile(join(dir, path), "utf8") };
}

async function readFlow(dir: string, skillDir: string, roles: RoleDefaults | null, problems: string[]): Promise<Flow | null> {
  const files = await flowFiles(dir);
  if (!files) return null;
  const manifest = manifestSchema.parse(JSON.parse(await files.read(MANIFEST)));

  const brief = async (ref: string, stageId: string): Promise<Brief | null> => {
    if (ref.startsWith(SKILL_PREFIX)) {
      const path = join(skillDir, ref.slice(SKILL_PREFIX.length));
      if (existsSync(path)) return summariseBrief(ref, await readFile(path, "utf8"));
      problems.push(`${manifest.name} ${stageId}: brief ${path} not found`);
      return null;
    }
    const path = `${REPO_DIR}/${ref}`;
    if (files.has(path)) return summariseBrief(ref, await files.read(path));
    problems.push(`${manifest.name} ${stageId}: brief ${ref} is not ${files.where}`);
    return null;
  };

  const stages: Stage[] = [];
  for (const s of manifest.stages) {
    const setup = stageSetup(s, manifest, roles, skillDir);
    stages.push({
      id: s.id,
      model: setup.model,
      thinking: setup.thinking,
      persist: setup.persist,
      always: s.always,
      reviews: s.reviews ?? null,
      ownerApproves: s.owner_approves,
      asks: s.asks ?? null,
      brief: await brief(setup.briefRef, s.id),
    });
  }
  const queue = manifest.queue;
  return {
    name: manifest.name,
    repoDir: dir,
    remote: githubRepo(await git(dir, ["ls-remote", "--get-url", "origin"])),
    manifestPath: MANIFEST,
    maxRounds: manifest.max_rounds,
    stallSeconds: manifest.stall_seconds,
    queue: queue
      ? { repo: queue.repo, labels: queue.labels, excludeLabels: queue.exclude_labels, order: queue.order ?? null, maxTickets: queue.max_tickets ?? null }
      : null,
    stages,
  };
}

export async function readFlows({ roots, repoDirs, skillDir }: FlowSources): Promise<FlowList> {
  const problems: string[] = [];
  const dirs = [...repoDirs];
  for (const root of roots) {
    if (!existsSync(root)) {
      problems.push(`repo folder ${root} does not exist`);
      continue;
    }
    dirs.push(...await gitRepos(root));
  }
  const roles = await readRoleDefaults(skillDir, problems);
  const flows: Flow[] = [];
  for (const dir of dirs) {
    try {
      const flow = await readFlow(dir, skillDir, roles, problems);
      if (flow) flows.push(flow);
    } catch (error) {
      problems.push(`${dir}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  const craft = join(skillDir, "briefs", "craft.md");
  const craftWords = existsSync(craft) ? summariseBrief("craft.md", await readFile(craft, "utf8")).words : null;
  return { flows, craftWords, problems };
}
