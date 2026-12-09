#!/usr/bin/env node

import { createCipheriv, createDecipheriv, createHash, hkdfSync, randomBytes } from "node:crypto";
import {
  chmodSync,
  closeSync,
  constants,
  fchmodSync,
  fsyncSync,
  fstatSync,
  linkSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { readMcpReply } from "../shared/target-protocol.shared.mjs";

const contract = JSON.parse(readFileSync(new URL("../shared/target-registry-contract.json", import.meta.url), "utf8"));
const VERSION = contract.protocolVersion;
const OWNER_FILE = 0o600;
const OWNER_DIR = 0o700;
const MAX_TARGETS = contract.maxTargets;
const MAX_DEADLINE = contract.maxDeadlineMs;
const MAX_REQUEST = contract.maxRequestBytes;
const MAX_RESPONSE = contract.maxResponseBytes;
const DEFAULT_DEADLINE = 30_000;
const DEFAULT_RESPONSE = contract.defaultResponseBytes;
const MCP_VERSION = contract.mcpProtocolVersion;
const LOCK_NAME = ".target-config.lock";
const LOCK_MANUAL = "after confirming no CLI is active, remove the lock entry";
const SEAL_PURPOSE = contract.sealPurpose;

class CliError extends Error {}

function fail(message) {
  throw new CliError(message);
}

function ensureDir(dir) {
  try {
    mkdirSync(dir, { recursive: true, mode: OWNER_DIR });
    chmodSync(dir, OWNER_DIR);
  } catch {
    fail("state directory is unavailable");
  }
}

function currentUid() {
  return typeof process.getuid === "function" ? process.getuid() : undefined;
}

function checkOwnerStat(stat, label) {
  if (!stat.isFile() || (stat.mode & 0o777) !== OWNER_FILE || (currentUid() !== undefined && stat.uid !== currentUid())) {
    fail(`${label} must be an owner-only regular file`);
  }
}

function readOwnerJsonSnapshot(file, empty) {
  let fd;
  try {
    fd = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  } catch (error) {
    if (error?.code === "ENOENT") return { value: empty, hash: null };
    fail("local state is unreadable");
  }
  try {
    checkOwnerStat(fstatSync(fd), "local state");
    let bytes;
    try {
      bytes = readFileSync(fd);
    } catch {
      fail("local state is unreadable");
    }
    try {
      return { value: JSON.parse(bytes.toString("utf8")), hash: createHash("sha256").update(bytes).digest("hex") };
    } catch {
      fail("local state is invalid");
    }
  } finally {
    closeSync(fd);
  }
}

function readOwnerJson(file, empty) {
  return readOwnerJsonSnapshot(file, empty).value;
}

function assertWritableTarget(file) {
  try {
    const stat = lstatSync(file);
    if (stat.isSymbolicLink()) fail("refusing to write through a symbolic link");
    checkOwnerStat(stat, "local state");
  } catch (error) {
    if (error instanceof CliError) throw error;
    if (error?.code !== "ENOENT") fail("local state is unavailable");
  }
}

function writeOwnerJson(file, value, expectedHash) {
  ensureDir(dirname(file));
  assertWritableTarget(file);
  const temp = `${file}.${process.pid}.${randomBytes(8).toString("hex")}.tmp`;
  const text = `${JSON.stringify(value, null, 2)}\n`;
  let fd;
  try {
    fd = openSync(temp, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, OWNER_FILE);
    fchmodSync(fd, OWNER_FILE);
    writeFileSync(fd, text, "utf8");
    fsyncSync(fd);
    closeSync(fd);
    fd = undefined;
    // rename replaces a pathname, never follows a symlink. The check makes an existing
    // symlink an explicit error while the lock prevents cooperating writers from racing.
    assertWritableTarget(file);
    if (expectedHash !== undefined && readOwnerJsonSnapshot(file, undefined).hash !== expectedHash) fail("local state changed; retry the command");
    renameSync(temp, file);
    const dirFd = openSync(dirname(file), constants.O_RDONLY);
    try { fsyncSync(dirFd); } finally { closeSync(dirFd); }
  } catch (error) {
    if (fd !== undefined) closeSync(fd);
    try { unlinkSync(temp); } catch {}
    if (error instanceof CliError) throw error;
    fail("local state could not be written");
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function sameInode(left, right) {
  return left.dev === right.dev && left.ino === right.ino;
}

function validateLockStat(stat) {
  if (!stat.isFile() || (stat.mode & 0o777) !== OWNER_FILE || (currentUid() !== undefined && stat.uid !== currentUid())) {
    fail(`state lock is unsafe; ${LOCK_MANUAL}`);
  }
}

function claimLock(lock, expectedStat) {
  const claimed = `${lock}.${process.pid}.${randomBytes(8).toString("hex")}.unlock`;
  try {
    renameSync(lock, claimed);
  } catch (error) {
    if (error?.code === "ENOENT") return false;
    fail(`state lock status is unavailable; retry after confirming no CLI is active`);
  }
  try {
    const claimedStat = lstatSync(claimed);
    if (!sameInode(claimedStat, expectedStat)) {
      try { linkSync(claimed, lock); } catch (restoreError) {
        if (restoreError?.code !== "EEXIST") fail(`state lock status is unavailable; retry after confirming no CLI is active`);
      }
      try { unlinkSync(claimed); } catch {}
      fail(`state lock changed; retry after confirming no CLI is active`);
    }
    unlinkSync(claimed);
    return true;
  } catch (error) {
    try { linkSync(claimed, lock); } catch {}
    try { unlinkSync(claimed); } catch {}
    if (error instanceof CliError) throw error;
    fail(`state lock status is unavailable; retry after confirming no CLI is active`);
  }
}

function releaseLock(lock, ownerStat) {
  try {
    const currentStat = lstatSync(lock);
    if (sameInode(currentStat, ownerStat)) unlinkSync(lock);
  } catch {}
}

async function withLock(stateDir, action) {
  ensureDir(stateDir);
  const lock = join(stateDir, LOCK_NAME);
  const started = Date.now();
  let fd;
  let ownerStat;
  while (true) {
    try {
      fd = openSync(lock, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, OWNER_FILE);
      writeFileSync(fd, `${process.pid}\n`, "utf8");
      fsyncSync(fd);
      ownerStat = fstatSync(fd);
      closeSync(fd);
      fd = undefined;
      break;
    } catch (error) {
      if (fd !== undefined) { try { closeSync(fd); } catch {} fd = undefined; }
      if (error?.code !== "EEXIST") fail("state lock is unavailable; retry after confirming no CLI is active");
      let lockFd;
      try {
        lockFd = openSync(lock, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
        const lockStat = fstatSync(lockFd);
        validateLockStat(lockStat);
        const ownerText = readFileSync(lockFd, "utf8").trim();
        if (/^\d+$/.test(ownerText)) {
          const owner = Number(ownerText);
          if (Number.isSafeInteger(owner) && owner > 0) {
            try { process.kill(owner, 0); } catch (probeError) {
              if (probeError?.code === "ESRCH") {
                let pathStat;
                try { pathStat = lstatSync(lock); } catch (pathError) {
                  if (pathError?.code === "ENOENT") continue;
                  fail(`state lock status is unavailable; retry after confirming no CLI is active`);
                }
                if (!sameInode(pathStat, lockStat)) continue;
                fail("state lock is held by a dead process; run unlock after confirming no CLI is active");
              }
            }
          }
        }
      } catch (lockError) {
        if (lockError instanceof CliError) throw lockError;
        if (lockError?.code !== "ENOENT") fail(`state lock status is unavailable; retry after confirming no CLI is active`);
      } finally {
        if (lockFd !== undefined) closeSync(lockFd);
      }
      if (Date.now() - started > 15_000) fail("state is busy; retry after the other CLI exits");
      await sleep(10);
    }
  }
  try {
    return await action();
  } finally {
    releaseLock(lock, ownerStat);
  }
}

function unlock(stateDir) {
  ensureDir(stateDir);
  const lock = join(stateDir, LOCK_NAME);
  let fd;
  try {
    const pathStat = lstatSync(lock);
    if (pathStat.isSymbolicLink()) return claimLock(lock, pathStat);
    validateLockStat(pathStat);
    fd = openSync(lock, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    const lockStat = fstatSync(fd);
    validateLockStat(lockStat);
    const ownerText = readFileSync(fd, "utf8").trim();
    if (!/^\d+$/.test(ownerText)) return claimLock(lock, lockStat);
    const pid = Number(ownerText);
    if (!Number.isSafeInteger(pid) || pid <= 0) return claimLock(lock, lockStat);
    try { process.kill(pid, 0); fail("state lock is active; wait for the CLI to exit"); } catch (error) {
      if (error instanceof CliError) throw error;
      if (error?.code !== "ESRCH") fail("state lock status is unavailable; retry after confirming no CLI is active");
    }
    return claimLock(lock, lockStat);
  } catch (error) {
    if (error?.code === "ENOENT") return false;
    if (error instanceof CliError) throw error;
    fail(`state lock status is unavailable; retry after confirming no CLI is active`);
  } finally {
    if (fd !== undefined) closeSync(fd);
  }
}

function isObject(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function onlyKeys(value, keys) {
  return isObject(value) && Object.keys(value).every((key) => keys.includes(key));
}

function validName(value) {
  if (typeof value !== "string" || value.length < 1 || value.length > contract.maxNameLength || !new RegExp(contract.namePattern).test(value)) fail("target name is invalid");
  return value;
}

function validReference(value) {
  if (typeof value !== "string" || value.length < 1 || value.length > contract.maxReferenceLength || !new RegExp(contract.referencePattern).test(value)) fail("header reference is invalid");
  return value;
}

function validUrl(value) {
  if (typeof value !== "string") fail("target URL must be loopback HTTP");
  const authority = /^[a-z][a-z\d+.-]*:\/\/([^/?#]*)/i.exec(value)?.[1];
  if (!authority || authority.includes("@")) fail("target URL must be loopback HTTP");
  if (/[\\%\u0000-\u0020]/.test(authority)) fail("target URL must be loopback HTTP");
  const rawHost = authority.startsWith("[") ? authority.slice(0, authority.indexOf("]") + 1).toLowerCase() : authority.split(":", 1)[0].toLowerCase();
  if (!contract.loopbackHosts.includes(rawHost)) fail("target URL must be loopback HTTP");
  let url;
  try { url = new URL(value); } catch { fail("target URL must be loopback HTTP"); }
  const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, "");
  if (!(["http:", "https:"].includes(url.protocol) && !url.username && !url.password && contract.loopbackHosts.map((item) => item.replace(/^\[|\]$/g, "")).includes(host))) {
    fail("target URL must be loopback HTTP");
  }
  return value;
}

function validInteger(value, max, fallback) {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value <= 0 || value > max) fail("target limit is invalid");
  return value;
}

function parseManifest(value) {
  if (value === null) return null;
  if (!onlyKeys(value, ["version", "tools"]) || !/^[0-9a-f]{64}$/.test(value.version) || !Array.isArray(value.tools)) fail("manifest is invalid");
  return { version: value.version, tools: value.tools };
}

function parseRegistration(value) {
  if (!onlyKeys(value, ["name", "url", "deadlineMs", "maxRequestBytes", "maxResponseBytes", "manifest", "enabled", "headerRefs"])) fail("target configuration is invalid");
  const headerRefs = value.headerRefs ?? {};
  if (!isObject(headerRefs) || Object.entries(headerRefs).some(([header, reference]) => typeof header !== "string" || header.length < 1 || header.length > 128 || !validReference(reference))) fail("target configuration is invalid");
  const registration = {
    name: validName(value.name),
    url: validUrl(value.url),
    deadlineMs: validInteger(value.deadlineMs, MAX_DEADLINE, DEFAULT_DEADLINE),
    maxRequestBytes: validInteger(value.maxRequestBytes, MAX_REQUEST, MAX_REQUEST),
    maxResponseBytes: validInteger(value.maxResponseBytes, MAX_RESPONSE, DEFAULT_RESPONSE),
    manifest: parseManifest(value.manifest ?? null),
    enabled: value.enabled ?? false,
    headerRefs: { ...headerRefs },
  };
  if (typeof registration.enabled !== "boolean" || (registration.enabled && registration.manifest === null)) fail("target configuration is invalid");
  return registration;
}

function parseConfig(value) {
  if (!onlyKeys(value, ["version", "targets"]) || value.version !== VERSION || !Array.isArray(value.targets) || value.targets.length > MAX_TARGETS) fail("target configuration is invalid");
  const targets = value.targets.map(parseRegistration);
  if (new Set(targets.map(({ name }) => name)).size !== targets.length) fail("target configuration is invalid");
  return { version: VERSION, targets };
}

function configPath(stateDir) { return join(stateDir, "targets.json"); }
function headerPath(stateDir) { return join(stateDir, "target-headers.json"); }
function statusPath(stateDir) { return join(stateDir, "relay-status.json"); }

function readConfig(stateDir) {
  return readConfigSnapshot(stateDir).config;
}

function readConfigSnapshot(stateDir) {
  const snapshot = readOwnerJsonSnapshot(configPath(stateDir), { version: VERSION, targets: [] });
  return { config: parseConfig(snapshot.value), hash: snapshot.hash };
}

function parseHeaders(value) {
  if (!isObject(value)) fail("header store is invalid");
  const result = Object.create(null);
  for (const [name, target] of Object.entries(value)) {
    if (!isObject(target)) fail("header store is invalid");
    result[name] = Object.create(null);
    for (const sealed of Object.values(target)) {
      if (!onlyKeys(sealed, ["iv", "tag", "data"]) || Object.values(sealed).some((item) => typeof item !== "string" || item.length === 0)) fail("header store is invalid");
    }
    for (const [reference, sealed] of Object.entries(target)) result[name][reference] = sealed;
  }
  return result;
}

function readHeaders(stateDir) {
  return readHeadersSnapshot(stateDir).headers;
}

function readHeadersSnapshot(stateDir) {
  const snapshot = readOwnerJsonSnapshot(headerPath(stateDir), {});
  return { headers: parseHeaders(snapshot.value), hash: snapshot.hash };
}

function readKey(file) {
  if (!file) fail("a key file is required for header changes");
  let value;
  try { value = JSON.parse(readFileSync(file, "utf8")); } catch { fail("daemon key is unavailable"); }
  if (!onlyKeys(value, ["v", "secretKeyB64"]) || value.v !== 2 || typeof value.secretKeyB64 !== "string") fail("daemon key is invalid");
  try {
    const raw = Buffer.from(value.secretKeyB64, "base64");
    if (raw.length === 0) fail("daemon key is invalid");
    return Buffer.from(hkdfSync("sha256", raw, Buffer.alloc(0), SEAL_PURPOSE, 32));
  } catch { fail("daemon key is invalid"); }
}

function openSealed(key, sealed) {
  try {
    const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(sealed.iv, "base64"));
    decipher.setAuthTag(Buffer.from(sealed.tag, "base64"));
    return Buffer.concat([decipher.update(Buffer.from(sealed.data, "base64")), decipher.final()]).toString("utf8");
  } catch {
    fail("required header secret is unavailable");
  }
}

function seal(key, value) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const data = Buffer.concat([cipher.update(value, "utf8"), cipher.final()]);
  return { iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"), data: data.toString("base64") };
}

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (isObject(value)) return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)).map(([key, item]) => [key, canonical(item)]));
  return value;
}

function manifestFor(tools) {
  const version = createHash("sha256").update(JSON.stringify(canonical(tools))).digest("hex");
  return { version, tools };
}

async function discoverTarget(registration, headers, key) {
  const resolved = Object.fromEntries(Object.entries(registration.headerRefs).map(([header, reference]) => {
    const sealed = Object.prototype.hasOwnProperty.call(headers, registration.name) ? headers[registration.name]?.[reference] : undefined;
    if (sealed === undefined) fail("required header secret is unavailable");
    return [header, openSealed(key, sealed)];
  }));
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), registration.deadlineMs);
  let session;
  let negotiatedVersion;
  let id = 0;
  const request = async (method, params, allowEmpty = false) => {
    const requestId = method.startsWith("notifications/") ? undefined : `cli-${++id}`;
    const body = JSON.stringify({ jsonrpc: "2.0", ...(requestId ? { id: requestId } : {}), method, params });
    if (Buffer.byteLength(body) > MAX_REQUEST) fail("target discovery request is too large");
    let response;
    try {
      response = await fetch(registration.url, {
        method: "POST",
        headers: { "content-type": "application/json", accept: "application/json, text/event-stream", ...resolved, ...(session ? { "mcp-session-id": session } : {}), ...(negotiatedVersion ? { "MCP-Protocol-Version": negotiatedVersion } : {}) },
        body,
        redirect: "error",
        signal: controller.signal,
      });
    } catch { fail("target discovery failed"); }
    if (!response.ok && response.status !== 202) fail("target discovery failed");
    const responseSession = response.headers.get("mcp-session-id");
    if (responseSession) session = responseSession;
    let parsed;
    try {
      parsed = await readMcpReply(response, { contentType: response.headers.get("content-type") ?? undefined, expectedId: requestId, method, maxBytes: Math.min(registration.maxResponseBytes, MAX_RESPONSE), signal: controller.signal, deadlineAt: Date.now() + registration.deadlineMs, invalid: () => new CliError("target discovery returned invalid MCP data"), oversize: () => new CliError("target discovery response is too large") });
    } catch (error) {
      if (error instanceof CliError) throw error;
      fail("target discovery failed");
    }
    if (parsed.definiteError) fail("target discovery returned an MCP error");
    return parsed.kind === "empty" ? undefined : parsed.result;
  };
  try {
    const initialized = await request("initialize", { protocolVersion: MCP_VERSION, capabilities: {}, clientInfo: { name: "paseo-cross-daemon", version: "0.11.0" } });
    if (!isObject(initialized) || initialized.protocolVersion !== MCP_VERSION) fail("target discovery returned an unsupported MCP version");
    negotiatedVersion = initialized.protocolVersion;
    await request("notifications/initialized", {}, true);
    const tools = [];
    const cursors = new Set();
    let cursor;
    for (let page = 0; page < 32; page += 1) {
      const result = await request("tools/list", cursor ? { cursor } : {});
      if (!isObject(result) || !Array.isArray(result.tools)) fail("target discovery returned invalid tools");
      tools.push(...result.tools);
      if (!result.nextCursor) break;
      if (typeof result.nextCursor !== "string" || cursors.has(result.nextCursor)) fail("target discovery pagination is invalid");
      cursors.add(result.nextCursor);
      cursor = result.nextCursor;
      if (page === 31) fail("target discovery pagination is too long");
    }
    return manifestFor(tools);
  } finally {
    clearTimeout(timeout);
  }
}

function option(args, name, required = false) {
  const index = args.indexOf(name);
  if (index < 0) {
    if (required) fail(`${name} is required`);
    return undefined;
  }
  const value = args[index + 1];
  if (!value || value.startsWith("--")) fail(`${name} needs a value`);
  return value;
}

function has(args, name) { return args.includes(name); }

function numericOption(args, name) {
  const value = option(args, name);
  if (value === undefined) return undefined;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) fail(`${name} is invalid`);
  return parsed;
}

async function readSecret(args) {
  const fdText = option(args, "--value-fd");
  if (fdText !== undefined) {
    const fd = Number(fdText);
    if (!Number.isSafeInteger(fd) || fd < 0) fail("--value-fd is invalid");
    try { return readFileSync(fd, "utf8").replace(/\r?\n$/, ""); } catch { fail("secret input is unavailable"); }
  }
  if (!has(args, "--value-stdin")) fail("secret input must be stdin or a file descriptor");
  try {
    const chunks = [];
    for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk));
    return Buffer.concat(chunks).toString("utf8").replace(/\r?\n$/, "");
  } catch { fail("secret input is unavailable"); }
}

async function readStdinText() {
  try {
    const chunks = [];
    for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk));
    return Buffer.concat(chunks).toString("utf8");
  } catch { fail("input is unavailable"); }
}

async function readManifest(args) {
  const file = option(args, "--manifest-file", true);
  try {
    const text = file === "-" ? await readStdinText() : readFileSync(file, "utf8");
    return parseManifest(JSON.parse(text));
  } catch (error) {
    if (error instanceof CliError) throw error;
    fail("manifest input is invalid");
  }
}

function findTarget(config, name) {
  const target = config.targets.find((candidate) => candidate.name === validName(name));
  if (!target) fail("target registration is unknown");
  return target;
}

function parseCommon(args) {
  return { stateDir: option(args, "--state-dir", true), keyFile: option(args, "--key-file") };
}

async function main(argv) {
  if (argv.length === 0 || has(argv, "--help")) {
    console.log("usage: paseo-cross-daemon-target <register|discover|approve|enable|disable|remove|status|unlock|header> --state-dir DIR ...");
    return;
  }
  const [command, ...args] = argv;
  const common = parseCommon(args);
  const file = configPath(common.stateDir);
  if (command === "status") {
    const snapshot = readOwnerJsonSnapshot(statusPath(common.stateDir), undefined);
    if (snapshot.value === undefined) fail("no relay status recorded yet");
    if (!isObject(snapshot.value) || !isObject(snapshot.value.local) || typeof snapshot.value.local.probe !== "string" || !isObject(snapshot.value.peers)) {
      fail("relay status is invalid");
    }
    console.log(JSON.stringify(snapshot.value, null, 2));
    const probeOk = snapshot.value.local.probe === "ok";
    const anyPeerFailed = Object.values(snapshot.value.peers).some(
      (peer) => !isObject(peer) || !["pass", "pass-legacy", "unreachable"].includes(peer.result),
    );
    if (!probeOk || anyPeerFailed) process.exitCode = 1;
    return;
  }
  if (command === "unlock") {
    console.log(JSON.stringify({ ok: true, unlocked: unlock(common.stateDir) }));
    return;
  }
  if (command === "register") {
    const name = validName(option(args, "--name", true));
    const url = validUrl(option(args, "--url", true));
    await withLock(common.stateDir, async () => {
      const { config, hash } = readConfigSnapshot(common.stateDir);
      if (config.targets.some((target) => target.name === name)) fail("target registration already exists");
      if (config.targets.length >= MAX_TARGETS) fail("target registration limit reached");
      const next = parseRegistration({ name, url, deadlineMs: numericOption(args, "--deadline-ms"), maxRequestBytes: numericOption(args, "--max-request-bytes"), maxResponseBytes: numericOption(args, "--max-response-bytes"), manifest: null, enabled: false, headerRefs: {} });
      writeOwnerJson(file, { version: VERSION, targets: [...config.targets, next] }, hash);
    });
    console.log(JSON.stringify({ ok: true, name }));
    return;
  }
  if (command === "discover") {
    const name = validName(option(args, "--name", true));
    const result = await withLock(common.stateDir, async () => {
      const { config, hash } = readConfigSnapshot(common.stateDir);
      const target = findTarget(config, name);
      const key = Object.keys(target.headerRefs).length > 0 ? readKey(common.keyFile) : undefined;
      return discoverTarget(target, readHeaders(common.stateDir), key);
    });
    console.log(JSON.stringify(result));
    return;
  }
  if (command === "approve") {
    const name = validName(option(args, "--name", true));
    const shown = await readManifest(args);
    const result = await withLock(common.stateDir, async () => {
      const { config, hash } = readConfigSnapshot(common.stateDir);
      const target = findTarget(config, name);
      const key = Object.keys(target.headerRefs).length > 0 ? readKey(common.keyFile) : undefined;
      const current = await discoverTarget(target, readHeaders(common.stateDir), key);
      if (JSON.stringify(canonical(shown)) !== JSON.stringify(canonical(current))) fail("manifest changed; approval was not applied");
      const next = config.targets.map((candidate) => candidate.name === name ? { ...candidate, manifest: current, enabled: false } : candidate);
      writeOwnerJson(file, { version: VERSION, targets: next }, hash);
      return current.version;
    });
    console.log(JSON.stringify({ ok: true, name, manifest: result }));
    return;
  }
  if (["enable", "disable", "remove"].includes(command)) {
    const name = validName(option(args, "--name", true));
    await withLock(common.stateDir, async () => {
      const { config, hash } = readConfigSnapshot(common.stateDir);
      const target = findTarget(config, name);
      let targets;
      if (command === "remove") targets = config.targets.filter((candidate) => candidate.name !== name);
      else {
        if (command === "enable" && target.manifest === null) fail("target must be approved before it can be enabled");
        targets = config.targets.map((candidate) => candidate.name === name ? { ...candidate, enabled: command === "enable" } : candidate);
      }
      writeOwnerJson(file, { version: VERSION, targets }, hash);
      if (command === "remove") {
        const { headers, hash: headerHash } = readHeadersSnapshot(common.stateDir);
        delete headers[name];
        writeOwnerJson(headerPath(common.stateDir), headers, headerHash);
      }
      void target;
    });
    console.log(JSON.stringify({ ok: true, name, state: command === "remove" ? "removed" : command === "enable" ? "enabled" : "disabled" }));
    return;
  }
  if (command === "header") {
    const subcommand = args[0];
    const name = validName(option(args, "--name", true));
    const reference = validReference(option(args, "--ref", true));
    const key = readKey(common.keyFile);
    if (subcommand === "set") {
      const header = option(args, "--header", true);
      if (!/^[^\r\n]{1,128}$/.test(header)) fail("header name is invalid");
      const secret = await readSecret(args);
      await withLock(common.stateDir, async () => {
        const { config, hash } = readConfigSnapshot(common.stateDir);
        const target = findTarget(config, name);
        const { headers, hash: headerHash } = readHeadersSnapshot(common.stateDir);
        headers[name] = { ...(headers[name] ?? Object.create(null)), [reference]: seal(key, secret) };
        const targets = config.targets.map((candidate) => candidate.name === name ? { ...candidate, headerRefs: { ...candidate.headerRefs, [header]: reference } } : candidate);
        writeOwnerJson(headerPath(common.stateDir), headers, headerHash);
        writeOwnerJson(file, { version: VERSION, targets }, hash);
        void target;
      });
      console.log(JSON.stringify({ ok: true, name, reference }));
      return;
    }
    if (subcommand === "delete") {
      await withLock(common.stateDir, async () => {
        const { config, hash } = readConfigSnapshot(common.stateDir);
        findTarget(config, name);
        const { headers, hash: headerHash } = readHeadersSnapshot(common.stateDir);
        if (headers[name]) {
          delete headers[name][reference];
          if (Object.keys(headers[name]).length === 0) delete headers[name];
        }
        const targets = config.targets.map((candidate) => candidate.name === name
          ? { ...candidate, headerRefs: Object.fromEntries(Object.entries(candidate.headerRefs).filter(([, value]) => value !== reference)) }
          : candidate);
        writeOwnerJson(headerPath(common.stateDir), headers, headerHash);
        writeOwnerJson(file, { version: VERSION, targets }, hash);
      });
      console.log(JSON.stringify({ ok: true, name, reference, deleted: true }));
      return;
    }
    fail("header command is invalid");
  }
  fail("unknown command");
}

try {
  await main(process.argv.slice(2));
} catch (error) {
  console.error(error instanceof CliError ? `error: ${error.message}` : "error: command failed");
  process.exitCode = 1;
}
