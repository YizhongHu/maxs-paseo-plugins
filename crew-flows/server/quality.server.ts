import { readFile } from "node:fs/promises";
import { qualitySnapshot, type QualityRead } from "../shared/quality.shared";
import { expandHome } from "./home-path.server";

export async function readQuality(path: string): Promise<QualityRead> {
  if (!path.trim()) return { status: "unconfigured", snapshot: null, error: null };
  let contents: string;
  try {
    contents = await readFile(expandHome(path), "utf8");
  } catch (error) {
    const missing = error instanceof Error && "code" in error && error.code === "ENOENT";
    return { status: missing ? "missing" : "error", snapshot: null, error: String(error) };
  }
  try {
    return { status: "ready", snapshot: qualitySnapshot.parse(JSON.parse(contents)), error: null };
  } catch (error) {
    return { status: "invalid", snapshot: null, error: error instanceof SyntaxError
      ? "Quality snapshot is not valid JSON"
      : "Quality snapshot does not match schema version 1" };
  }
}
