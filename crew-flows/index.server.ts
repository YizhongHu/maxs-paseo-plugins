import type { PluginServerContext } from "@getpaseo/plugin/server";
import { readFlows } from "./server/flows.server";
import { expandHome } from "./server/home-path.server";
import { liveAgentsLabelled, type SaidWhileLoaded } from "./server/live-agents.server";
import { readRuns } from "./server/runs.server";
import { readQuality } from "./server/quality.server";
import { readQualitySnapshot } from "./shared/quality.shared";
import { listFlows } from "./shared/flows.shared";
import { sources } from "./shared/settings.shared";
import { listTeams } from "./shared/teams.shared";

const TEAM_LABELS = ["crew-flows.", "firstmate."];

export default function contribute(server: PluginServerContext) {
  const settings = server.registerSettings(sources);
  const saidWhileLoaded: SaidWhileLoaded = new Map();
  async function readSources() {
    const current = await settings.read();
    if (current.status !== "ready") throw new Error(`Crew & Flows settings are invalid: ${current.error}`);
    const { repoRoots, stateRoot, skillDir, qualityPath } = current.values;
    return { roots: repoRoots.map(expandHome), stateRoot: expandHome(stateRoot), skillDir: expandHome(skillDir), qualityPath };
  }
  server.handle(readQualitySnapshot, async () => readQuality((await readSources()).qualityPath));
  server.handle(listFlows, async (_input, { paseo }) => {
    const { roots, skillDir } = await readSources();
    const projects = roots.length ? [] : (await paseo.projects.list()).projects;
    const repoDirs = projects.filter((project) => project.projectKind === "git").map((project) => project.projectRootPath);
    return readFlows({ roots, repoDirs, skillDir });
  });
  server.handle(listTeams, async (_input, { paseo }) => {
    const [runs, live] = await Promise.all([
      readSources().then(({ stateRoot, skillDir }) => readRuns(stateRoot, skillDir)),
      liveAgentsLabelled(paseo, TEAM_LABELS, saidWhileLoaded),
    ]);
    return { runs: runs.runs, agents: live.agents, problems: [...runs.problems, ...live.problems] };
  });
  return () => {};
}
